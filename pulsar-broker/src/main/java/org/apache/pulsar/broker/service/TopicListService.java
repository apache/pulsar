/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.service;

import com.google.common.annotations.VisibleForTesting;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicListener;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListClose;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterUtil;
import org.apache.pulsar.common.semaphore.AsyncSemaphore;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

@CustomLog
public class TopicListService {
    public static class TopicListWatcher implements TopicListener {
        // upper bound for buffered topic list updates
        private static final int DEFAULT_TOPIC_LIST_UPDATE_MAX_QUEUE_SIZE = 10000;
        /** Topic names which are matching, the topic name contains the partition suffix. **/
        private final Set<String> matchingTopics;
        private final TopicListService topicListService;
        private final long id;
        private final NamespaceName namespace;
        /** The regexp for the topic name(not contains partition suffix). **/
        private final TopicsPattern topicsPattern;
        private final Executor executor;
        private volatile boolean closed = false;
        private boolean sendingInProgress;
        // the number of watch request success responses being sent, topic changes are sent after them
        private int pendingSuccessResponses;
        private final BlockingDeque<Runnable> sendTopicListUpdateTasks;
        @Getter(onMethod_ = @VisibleForTesting)
        private boolean updatingTopics;
        private List<String> matchingTopicsBeforeDisconnected;
        private boolean disconnected;
        // callbacks of requests waiting for the ongoing topic list update, called with a snapshot of the matching
        // topics when the update completes, or with the failure
        private List<BiConsumer<Collection<String>, Throwable>> updateCallbacks = new LinkedList<>();
        private boolean updatingWhileDisconnected;
        // The last change of each matching topic while the initial topics are listed, since the listing can read
        // the namespace before the change. Applied to the listed topics, then null.
        private Map<String, NotificationType> topicChangesWhileListing = new HashMap<>();
        // The session events received while the initial topics are listed, handled once they are listed, since the
        // older initial listing would overwrite the topics of an update that a session event starts. Then null.
        private List<SessionEvent> sessionEventsWhileListing = new ArrayList<>();

        /**
         * Creates a watcher whose matching topics are initialized by {@link #initializeMatchingTopics(List)}. It must
         * be registered as a topic listener before the topics are listed, so that it receives the changes the listing
         * misses.
         */
        public TopicListWatcher(TopicListService topicListService, long id,
                                NamespaceName namespace, TopicsPattern topicsPattern,
                                Executor executor, int topicListUpdateMaxQueueSize) {
            this.topicListService = topicListService;
            this.id = id;
            this.namespace = namespace;
            this.topicsPattern = topicsPattern;
            this.executor = executor;
            this.matchingTopics = new LinkedHashSet<>();
            // start with in progress state since topic list update will be sent first
            this.sendingInProgress = true;
            this.sendTopicListUpdateTasks =
                    new LinkedBlockingDeque<>(topicListUpdateMaxQueueSize);
        }

        /**
         * Initializes the matching topics with the topics listed after the watcher was registered as a topic listener,
         * and with the topic changes it received meanwhile, then handles the session events it received meanwhile.
         */
        synchronized void initializeMatchingTopics(List<String> topics) {
            TopicList.filterTopicsToStream(topics, topicsPattern).forEach(matchingTopics::add);
            topicChangesWhileListing.forEach((topic, notificationType) -> {
                if (notificationType == NotificationType.Created) {
                    matchingTopics.add(topic);
                } else {
                    matchingTopics.remove(topic);
                }
            });
            topicChangesWhileListing = null;
            List<SessionEvent> sessionEvents = sessionEventsWhileListing;
            sessionEventsWhileListing = null;
            sessionEvents.forEach(this::onSessionEvent);
        }

        public synchronized Collection<String> getMatchingTopics() {
            return new ArrayList<>(matchingTopics);
        }

        /***
         * @param topicName topic name which contains partition suffix.
         */
        @Override
        public synchronized void onTopicEvent(String topicName, NotificationType notificationType) {
            if (closed) {
                return;
            }
            String partitionedTopicName = TopicName.get(topicName).getPartitionedTopicName();
            String domainLessTopicName = TopicList.removeTopicDomainScheme(partitionedTopicName);

            if (topicsPattern.matches(domainLessTopicName)) {
                if (topicChangesWhileListing != null) {
                    // the success response of the watch request sends the topics, including this change
                    if (notificationType == NotificationType.Created || notificationType == NotificationType.Deleted) {
                        topicChangesWhileListing.put(topicName, notificationType);
                    }
                    return;
                }
                List<String> newTopics = Collections.emptyList();
                List<String> deletedTopics = Collections.emptyList();
                if (notificationType == NotificationType.Deleted) {
                    if (matchingTopics.remove(topicName)) {
                        deletedTopics = Collections.singletonList(topicName);
                    }
                } else if (notificationType == NotificationType.Created && matchingTopics.add(topicName)) {
                    newTopics = Collections.singletonList(topicName);
                }
                if (!newTopics.isEmpty() || !deletedTopics.isEmpty()) {
                    String hash = TopicList.calculateHash(matchingTopics);
                    sendTopicListUpdate(hash, deletedTopics, newTopics);
                }
            }
        }

        // sends updates one-by-one so that ordering is retained
        private synchronized void sendTopicListUpdate(String hash, List<String> deletedTopics, List<String> newTopics) {
            if (closed) {
                return;
            }
            // Capture this watcher's lifecycle before the task is submitted to the executor.
            Runnable task = () -> topicListService.sendTopicListUpdate(id, hash, deletedTopics, newTopics,
                    () -> closed || !topicListService.isCurrentWatcher(this), this::sendingCompleted);
            if (!sendingInProgress) {
                sendingInProgress = true;
                executor.execute(task);
            } else {
                // if sendTopicListSuccess hasn't completed, add to a queue to be executed after it completes
                if (!sendTopicListUpdateTasks.offer(task)) {
                    if (prepareUpdateTopics(null)) {
                        log.warn()
                                .attr("watcherId", id)
                                .attr("inputPattern", topicsPattern.inputPattern())
                                .log("Update queue was full for watcher. Performing full refresh.");
                        executor.execute(() -> topicListService.updateTopicListWatcher(this));
                    }
                }
            }
        }

        // callback that triggers sending the next possibly buffered update
        @VisibleForTesting
        synchronized void sendingCompleted() {
            if (closed) {
                sendTopicListUpdateTasks.clear();
                return;
            }
            if (updatingTopics) {
                // The update calls this again when it completes. Until then, topic changes are queued, since they
                // would be sent with the hash of the partially rebuilt matching topics.
                return;
            }
            if (pendingSuccessResponses > 0) {
                // the last success response to complete calls this again, topic changes are sent after it
                return;
            }
            // Execute the next task
            Runnable task = sendTopicListUpdateTasks.poll();
            if (task != null) {
                executor.execute(task);
            } else {
                sendingInProgress = false;
            }
        }

        public void close() {
            List<BiConsumer<Collection<String>, Throwable>> pendingCallbacks;
            synchronized (this) {
                closed = true;
                sendTopicListUpdateTasks.clear();
                pendingCallbacks = new ArrayList<>(updateCallbacks);
                updateCallbacks.clear();
            }
            // complete the requests waiting for the topic list update so that they don't wait forever
            if (!pendingCallbacks.isEmpty()) {
                IllegalStateException closedException = newClosedException();
                for (BiConsumer<Collection<String>, Throwable> callback : pendingCallbacks) {
                    runUpdateCallback(callback, null, closedException);
                }
            }
        }

        /**
         * Completes the requests waiting for the ongoing update with the given failure. The update continues.
         */
        /**
         * Called before sending the success response of a watch request. Topic changes are queued until
         * {@link #successResponseSendingCompleted()} has been called for each success response, so that they are
         * sent after it.
         */
        synchronized void successResponseSendingStarted() {
            pendingSuccessResponses++;
            sendingInProgress = true;
        }

        synchronized void successResponseSendingCompleted() {
            if (pendingSuccessResponses > 0) {
                pendingSuccessResponses--;
            }
            sendingCompleted();
        }

        void failUpdateCallbacks(Throwable failure) {
            List<BiConsumer<Collection<String>, Throwable>> pendingCallbacks;
            synchronized (this) {
                pendingCallbacks = new ArrayList<>(updateCallbacks);
                updateCallbacks.clear();
            }
            for (BiConsumer<Collection<String>, Throwable> callback : pendingCallbacks) {
                runUpdateCallback(callback, null, failure);
            }
        }

        /**
         * Calls the callback with a snapshot of the matching topics. While a topic list update is in progress, the
         * matching topics aren't complete, so the callback is called when the update completes.
         */
        void whenMatchingTopicsAvailable(BiConsumer<Collection<String>, Throwable> callback) {
            Collection<String> snapshot;
            synchronized (this) {
                if (!closed && updatingTopics) {
                    updateCallbacks.add(callback);
                    return;
                }
                snapshot = closed ? null : new ArrayList<>(matchingTopics);
            }
            runUpdateCallback(callback, snapshot, snapshot == null ? newClosedException() : null);
        }

        private IllegalStateException newClosedException() {
            return new IllegalStateException("Topic list watcher " + id + " was closed");
        }

        private static void runUpdateCallback(BiConsumer<Collection<String>, Throwable> callback,
                                              Collection<String> matchingTopics, Throwable failure) {
            try {
                callback.accept(matchingTopics, failure);
            } catch (Exception e) {
                log.warn()
                        .attr("callback", callback)
                        .exception(e)
                        .log("Error executing topic list update callback");
            }
        }

        /**
         * Returns true if the topic list update is prepared for execution. It is expected that the caller initiates
         * the update. The callback is registered to be executed after the update, either existing or upcoming is
         * completed.
         * @param afterUpdateCompletionCallback callback to be executed after the update is completed. It's called
         *                                      with a snapshot of the matching topics when the update completes,
         *                                      or with the failure when the update fails or the watcher is closed
         *                                      before the update completes.
         * @return true if an existing update wasn't ongoing and a new update is prepared for execution.
         */
        synchronized boolean prepareUpdateTopics(
                BiConsumer<Collection<String>, Throwable> afterUpdateCompletionCallback) {
            if (closed) {
                if (afterUpdateCompletionCallback != null) {
                    runUpdateCallback(afterUpdateCompletionCallback, null, newClosedException());
                }
                return false;
            }
            if (!updatingTopics) {
                updatingTopics = true;
                sendingInProgress = true;
                sendTopicListUpdateTasks.clear();
                matchingTopics.clear();
                if (afterUpdateCompletionCallback != null) {
                    updateCallbacks.add(afterUpdateCompletionCallback);
                }
                return true;
            } else {
                if (afterUpdateCompletionCallback != null) {
                    updateCallbacks.add(afterUpdateCompletionCallback);
                }
                return false;
            }
        }

        void updateTopics(List<String> topics) {
            List<BiConsumer<Collection<String>, Throwable>> callbacks;
            Collection<String> snapshot;
            synchronized (this) {
                if (closed) {
                    return;
                }
                matchingTopics.clear();
                TopicList.filterTopicsToStream(topics, topicsPattern).forEach(matchingTopics::add);
                updatingTopics = false;
                if (disconnected) {
                    handleNewAndDeletedTopicsWhileDisconnected();
                    matchingTopicsBeforeDisconnected = null;
                    disconnected = false;
                }
                callbacks = new ArrayList<>(updateCallbacks);
                updateCallbacks.clear();
                // the waiting requests respond with the result of this update, also if the matching topics change
                // after the lock has been released, for example when another update starts
                snapshot = callbacks.isEmpty() ? null : new ArrayList<>(matchingTopics);
            }
            // the callbacks run without holding the lock, since a callback can close the watcher, for example when
            // sending the response of a waiting request fails
            for (BiConsumer<Collection<String>, Throwable> callback : callbacks) {
                runUpdateCallback(callback, snapshot, null);
            }
            sendingCompleted();
        }

        private synchronized void handleNewAndDeletedTopicsWhileDisconnected() {
            if (matchingTopicsBeforeDisconnected == null) {
                return;
            }
            List<String> newTopics = new ArrayList<>();
            List<String> deletedTopics = new ArrayList<>();
            Set<String> remainingTopics = new HashSet<>(matchingTopics);
            for (String topic : matchingTopicsBeforeDisconnected) {
                if (!remainingTopics.remove(topic)) {
                    deletedTopics.add(topic);
                }
            }
            newTopics.addAll(remainingTopics);
            if (!newTopics.isEmpty() || !deletedTopics.isEmpty()) {
                String hash = TopicList.calculateHash(matchingTopics);
                sendTopicListUpdate(hash, deletedTopics, newTopics);
            }
        }

        @Override
        public NamespaceName getNamespaceName() {
            return namespace;
        }

        @Override
        public synchronized void onSessionEvent(SessionEvent event) {
            if (sessionEventsWhileListing != null) {
                sessionEventsWhileListing.add(event);
                return;
            }
            switch (event) {
                case SessionReestablished:
                case Reconnected:
                    executor.execute(() -> {
                        synchronized (this) {
                            // ensure that only one update is triggered when connection is being lost and reconnected
                            // before the updating is complete. The updatingWhileDisconnected flag is reseted after
                            // the update completes.
                            if (!updatingWhileDisconnected) {
                                updatingWhileDisconnected = true;
                                CompletableFuture<Void> future = topicListService.updateTopicListWatcher(this);
                                future.whenComplete((__, ___) -> {
                                    synchronized (this) {
                                        updatingWhileDisconnected = false;
                                    }
                                });
                            }
                        }
                    });
                    break;
                case SessionLost:
                case ConnectionLost:
                    if (!disconnected) {
                        disconnected = true;
                        matchingTopicsBeforeDisconnected = new ArrayList<>(matchingTopics);
                        prepareUpdateTopics(null);
                    }
                    break;
            }
        }
    }
    private final NamespaceService namespaceService;
    private final TopicResources topicResources;
    private final PulsarService pulsar;
    private final ServerCnx connection;
    private final boolean enableSubscriptionPatternEvaluation;
    private final int maxSubscriptionPatternLength;
    private final int topicListUpdateMaxQueueSize;
    private final ConcurrentLongHashMap<WatcherFuture> watchers;
    private final TopicsPatternCache topicsPatternCache;
    private final Backoff retryBackoff;
    private volatile boolean inactive = false;

    public TopicListService(PulsarService pulsar, ServerCnx connection,
                            boolean enableSubscriptionPatternEvaluation, int maxSubscriptionPatternLength) {
        this(pulsar, connection, enableSubscriptionPatternEvaluation, maxSubscriptionPatternLength,
                TopicListWatcher.DEFAULT_TOPIC_LIST_UPDATE_MAX_QUEUE_SIZE);
    }

    @VisibleForTesting
    public TopicListService(PulsarService pulsar, ServerCnx connection,
                            boolean enableSubscriptionPatternEvaluation, int maxSubscriptionPatternLength,
                            int topicListUpdateMaxQueueSize) {
        this.namespaceService = pulsar.getNamespaceService();
        this.pulsar = pulsar;
        this.connection = connection;
        this.enableSubscriptionPatternEvaluation = enableSubscriptionPatternEvaluation;
        this.maxSubscriptionPatternLength = maxSubscriptionPatternLength;
        this.topicListUpdateMaxQueueSize = topicListUpdateMaxQueueSize;
        this.watchers = ConcurrentLongHashMap.<WatcherFuture>newBuilder()
                .expectedItems(8)
                .concurrencyLevel(1)
                .build();
        this.topicResources = pulsar.getPulsarResources().getTopicResources();
        this.topicsPatternCache = pulsar.getBrokerService().getTopicsPatternCache();
        this.retryBackoff = Backoff.builder()
                .maxBackoff(Duration.ofSeconds(25))
                .build();
    }

    public void inactivate() {
        inactive = true;
        BrokerService brokerService = pulsar.getBrokerService();
        if (brokerService != null) {
            brokerService.deregisterTopicListService(this);
        }
        for (Long watcherId : new HashSet<>(watchers.keys())) {
            deleteTopicListWatcher(watcherId);
        }
    }

    private record WatcherToClose(long watcherId, WatcherFuture watcherFuture) {
    }

    public void onNamespacePoliciesUpdate(NamespaceName namespace, Policies policies) {
        if (namespace == null || policies == null || watchers.isEmpty()) {
            return;
        }
        boolean effectiveEvaluation = policies.enableBrokerSideSubscriptionPatternEvaluation != null
                ? policies.enableBrokerSideSubscriptionPatternEvaluation
                : enableSubscriptionPatternEvaluation;
        int effectiveMaxLength = policies.subscriptionPatternMaxLength != null
                ? policies.subscriptionPatternMaxLength
                : maxSubscriptionPatternLength;

        List<WatcherToClose> toClose = new ArrayList<>();
        watchers.forEach((watcherId, watcherFuture) -> {
            WatcherFuture.WatcherMetadata metadata = watcherFuture.getMetadata();
            if (metadata != null
                    && namespace.equals(metadata.namespace())
                    && (!effectiveEvaluation || metadata.patternLength() > effectiveMaxLength)) {
                toClose.add(new WatcherToClose(watcherId, watcherFuture));
            }
        });
        for (WatcherToClose entry : toClose) {
            if (watchers.remove(entry.watcherId(), entry.watcherFuture())) {
                closeTopicListWatcher(entry.watcherId(), entry.watcherFuture());
            }
        }
    }

    @VisibleForTesting
    boolean hasActiveWatchers(NamespaceName namespace) {
        boolean[] found = {false};
        watchers.forEach((watcherId, watcherFuture) -> {
            WatcherFuture.WatcherMetadata metadata = watcherFuture.getMetadata();
            if (metadata != null && namespace.equals(metadata.namespace())) {
                found[0] = true;
            }
        });
        return found[0];
    }

    private static final class PolicyNotAllowedException extends IllegalArgumentException {
        PolicyNotAllowedException(String message) {
            super(message);
        }
    }

    static final class WatcherFuture extends CompletableFuture<TopicListWatcher> {
        private enum State {
            AUTHORIZING,
            INITIALIZING,
            FAILED
        }

        record WatcherMetadata(NamespaceName namespace, int patternLength) {
        }

        private final AtomicReference<State> state = new AtomicReference<>(State.AUTHORIZING);
        private volatile WatcherMetadata metadata;

        boolean tryInitialize() {
            return state.compareAndSet(State.AUTHORIZING, State.INITIALIZING);
        }

        boolean failBeforeInitialization() {
            return state.compareAndSet(State.AUTHORIZING, State.FAILED);
        }

        void setMetadata(NamespaceName namespace, int patternLength) {
            this.metadata = new WatcherMetadata(namespace, patternLength);
        }

        WatcherMetadata getMetadata() {
            return metadata;
        }
    }

    record WatchTopicListRequest(long watcherId, WatcherFuture watcherFuture,
                                 boolean created) {
    }

    // Reserve before asynchronous authorization. CLOSE can then invalidate the same future that an authorized
    // request will use, without holding a lock while compiling patterns, listing topics or sending responses.
    WatchTopicListRequest beginWatchTopicListRequest(long watcherId) {
        WatcherFuture future = new WatcherFuture();
        WatcherFuture existing = watchers.putIfAbsent(watcherId, future);
        return new WatchTopicListRequest(watcherId, existing == null ? future : existing, existing == null);
    }

    void failWatchTopicListRequest(WatchTopicListRequest request, Throwable error) {
        if (request != null && request.created() && request.watcherFuture().failBeforeInitialization()) {
            watchers.remove(request.watcherId(), request.watcherFuture());
            request.watcherFuture().completeExceptionally(error);
        }
    }

    /***
     * @param topicsPatternString The regexp for the topic name
     */
    public void handleWatchTopicList(NamespaceName namespaceName, long watcherId, long requestId,
                                     String topicsPatternString,
                                     TopicsPattern.RegexImplementation topicsPatternRegexImplementation,
                                     String topicsHash,
                                     Semaphore lookupSemaphore) {
        handleWatchTopicList(namespaceName, watcherId, requestId, topicsPatternString,
                topicsPatternRegexImplementation, topicsHash, lookupSemaphore, null);
    }

    private CompletableFuture<Optional<Policies>> getNamespacePoliciesAsync(NamespaceName namespaceName) {
        PulsarResources pulsarResources = pulsar.getPulsarResources();
        NamespaceResources namespaceResources =
                pulsarResources != null ? pulsarResources.getNamespaceResources() : null;
        if (namespaceResources == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        CompletableFuture<Optional<Policies>> future = namespaceResources.getPoliciesAsync(namespaceName);
        return future != null ? future : CompletableFuture.completedFuture(Optional.empty());
    }

    void handleWatchTopicList(NamespaceName namespaceName, long watcherId, long requestId,
                             String topicsPatternString,
                             TopicsPattern.RegexImplementation topicsPatternRegexImplementation,
                             String topicsHash, Semaphore lookupSemaphore, WatchTopicListRequest request) {
        // remove the domain scheme from the topic pattern
        final String strippedPattern = TopicList.removeTopicDomainScheme(topicsPatternString);

        getNamespacePoliciesAsync(namespaceName).whenComplete((policiesOpt, ex) -> {
            if (ex != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                log.warn()
                        .attr("connection", connection)
                        .attr("namespace", namespaceName)
                        .exception(cause)
                        .log("Unable to create topic list watcher: Failed to read namespace policies");
                failWatchTopicListRequest(request, cause);
                if (connection.isActive()) {
                    connection.getCommandSender().sendErrorResponse(requestId, ServerError.MetadataError,
                            "Failed to read namespace policies: " + cause.getMessage());
                }
                lookupSemaphore.release();
                return;
            }
            handleWatchTopicListWithPolicies(namespaceName, watcherId, requestId, strippedPattern,
                    topicsPatternRegexImplementation, topicsHash, lookupSemaphore, request, policiesOpt);
        });
    }

    private boolean isSubscriptionPatternEvaluationEnabled(Optional<Policies> policiesOpt) {
        return policiesOpt
                .map(p -> p.enableBrokerSideSubscriptionPatternEvaluation)
                .orElse(enableSubscriptionPatternEvaluation);
    }

    private int getEffectiveSubscriptionPatternMaxLength(Optional<Policies> policiesOpt) {
        return policiesOpt
                .map(p -> p.subscriptionPatternMaxLength)
                .orElse(maxSubscriptionPatternLength);
    }

    private static String subscriptionPatternNotAllowedMessage(boolean effectiveEvaluation, int effectiveMaxLength) {
        String msg = "Unable to create topic list watcher: ";
        if (!effectiveEvaluation) {
            return msg + "Evaluating subscription patterns is disabled.";
        }
        return msg + "Pattern longer than maximum: " + effectiveMaxLength;
    }

    private void handleWatchTopicListWithPolicies(NamespaceName namespaceName, long watcherId, long requestId,
                                                  String topicsPatternString,
                                                  TopicsPattern.RegexImplementation topicsPatternRegexImplementation,
                                                  String topicsHash, Semaphore lookupSemaphore,
                                                  WatchTopicListRequest request, Optional<Policies> policiesOpt) {
        boolean effectiveEvaluation = isSubscriptionPatternEvaluationEnabled(policiesOpt);
        int effectiveMaxLength = getEffectiveSubscriptionPatternMaxLength(policiesOpt);
        if (!effectiveEvaluation || topicsPatternString.length() > effectiveMaxLength) {
            String msg = subscriptionPatternNotAllowedMessage(effectiveEvaluation, effectiveMaxLength);
            log.warn()
                    .attr("connection", connection)
                    .attr("maxSubscriptionPatternLength", effectiveMaxLength)
                    .attr("namespace", namespaceName)
                    .log(msg);
            PolicyNotAllowedException error = new PolicyNotAllowedException(msg);
            if (request != null && request.created() && request.watcherFuture().failBeforeInitialization()) {
                watchers.remove(request.watcherId(), request.watcherFuture());
                request.watcherFuture().completeExceptionally(error);
            } else {
                WatcherFuture existingFuture = request != null ? request.watcherFuture() : watchers.get(watcherId);
                WatcherFuture.WatcherMetadata metadata = existingFuture != null ? existingFuture.getMetadata() : null;
                if (metadata != null
                        && namespaceName.equals(metadata.namespace())
                        && (!effectiveEvaluation || metadata.patternLength() > effectiveMaxLength)
                        && watchers.remove(watcherId, existingFuture)) {
                    closeTopicListWatcher(watcherId, existingFuture);
                }
            }
            if (connection.isActive()) {
                connection.getCommandSender().sendErrorResponse(requestId, ServerError.NotAllowedError, msg);
            }
            lookupSemaphore.release();
            return;
        }

        // Clients reconcile their watchers periodically with watch requests that have the watcher's id and pattern.
        // Such a request reuses the pattern that the watcher was created with instead of compiling it again.
        TopicsPattern topicsPattern = getCreatedWatcherTopicsPattern(
                request != null ? request.watcherFuture() : watchers.get(watcherId), topicsPatternString);
        if (topicsPattern == null) {
            try {
                topicsPattern = topicsPatternCache.get(topicsPatternString, topicsPatternRegexImplementation);
            } catch (Exception e) {
                log.warn()
                        .attr("connection", connection)
                        .attr("topicsPatternString", topicsPatternString)
                        .attr("namespace", namespaceName)
                        .log("Unable to create topic list watcher: Invalid pattern");
                failWatchTopicListRequest(request, e);
                connection.getCommandSender().sendErrorResponse(requestId, ServerError.InvalidTopicName,
                        "Invalid topics pattern: " + e.getMessage());
                lookupSemaphore.release();
                return;
            }
        }

        WatchTopicListRequest admitted = request == null ? beginWatchTopicListRequest(watcherId) : request;
        CompletableFuture<TopicListWatcher> watcherFuture = admitted.watcherFuture();
        if (!connection.isActive() || watchers.get(watcherId) != watcherFuture
                || watcherFuture.isCompletedExceptionally()) {
            IllegalStateException closed =
                    new IllegalStateException("Watcher was closed before authorization completed");
            failWatchTopicListRequest(admitted, closed);
            if (connection.isActive()) {
                connection.getCommandSender().sendErrorResponse(requestId, ServerError.ServiceNotReady,
                        closed.getMessage());
            }
            lookupSemaphore.release();
            return;
        }
        // The first successfully authorized request initializes the reservation. An older request's authorization
        // may never finish, so reserving the id must not make later authorized retries depend on that request.
        boolean initialize = admitted.watcherFuture().tryInitialize();

        if (!initialize) {
            log.debug()
                    .attr("connection", connection)
                    .attr("watcherId", watcherId)
                    .log("Watcher with the same watcherId is already created. Refreshing.");
            // use the existing watcher if it's already created
            CompletableFuture<WatcherTopics> watcherTopicsFuture = watcherFuture.thenCompose(watcher -> {
                CompletableFuture<WatcherTopics> future = new CompletableFuture<>();
                BiConsumer<Collection<String>, Throwable> callback = watcherTopicsCallback(watcher, future);
                // trigger a new update unless an update is already ongoing. Register the callback to complete
                // when the update completes, or when the watcher is closed before that.
                if (watcher.prepareUpdateTopics(callback)) {
                    updateTopicListWatcher(watcher)
                            // complete the request also when the update fails
                            .exceptionally(ex -> {
                                callback.accept(null, ex);
                                return null;
                            });
                }
                return future;
            });
            completeWatchTopicListRequest(namespaceName, watcherId, requestId, topicsHash, lookupSemaphore,
                    watcherFuture, null, watcherTopicsFuture);
            return;
        }

        admitted.watcherFuture().setMetadata(namespaceName, topicsPatternString.length());
        if (!inactive) {
            BrokerService brokerService = pulsar.getBrokerService();
            if (brokerService != null) {
                brokerService.registerTopicListService(this);
                if (inactive) {
                    brokerService.deregisterTopicListService(this);
                }
            }
        }
        // Recheck namespace policies after publishing watcher metadata and registering for update scans so a policy
        // update processed between the initial check and registration cannot slip past both checks.
        TopicsPattern compiledPattern = topicsPattern;
        getNamespacePoliciesAsync(namespaceName).whenComplete((recheckedPoliciesOpt, recheckEx) -> {
            if (recheckEx != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(recheckEx);
                log.warn()
                        .attr("connection", connection)
                        .attr("namespace", namespaceName)
                        .exception(cause)
                        .log("Unable to create topic list watcher: Failed to recheck namespace policies");
                watchers.remove(watcherId, watcherFuture);
                watcherFuture.completeExceptionally(cause);
                if (connection.isActive()) {
                    connection.getCommandSender().sendErrorResponse(requestId, ServerError.MetadataError,
                            "Failed to read namespace policies: " + cause.getMessage());
                }
                lookupSemaphore.release();
                return;
            }
            boolean recheckedEvaluation = isSubscriptionPatternEvaluationEnabled(recheckedPoliciesOpt);
            int recheckedMaxLength = getEffectiveSubscriptionPatternMaxLength(recheckedPoliciesOpt);
            if (!recheckedEvaluation || topicsPatternString.length() > recheckedMaxLength) {
                String msg = subscriptionPatternNotAllowedMessage(recheckedEvaluation, recheckedMaxLength);
                log.warn()
                        .attr("connection", connection)
                        .attr("maxSubscriptionPatternLength", recheckedMaxLength)
                        .attr("namespace", namespaceName)
                        .log(msg);
                watchers.remove(watcherId, watcherFuture);
                watcherFuture.completeExceptionally(new PolicyNotAllowedException(msg));
                if (connection.isActive()) {
                    connection.getCommandSender().sendErrorResponse(requestId, ServerError.NotAllowedError, msg);
                }
                lookupSemaphore.release();
                return;
            }
            if (inactive || !connection.isActive() || watchers.get(watcherId) != watcherFuture
                    || watcherFuture.isCompletedExceptionally()) {
                IllegalStateException closed =
                        new IllegalStateException("Watcher was closed before initialization completed");
                watchers.remove(watcherId, watcherFuture);
                watcherFuture.completeExceptionally(closed);
                if (connection.isActive()) {
                    connection.getCommandSender().sendErrorResponse(requestId, ServerError.ServiceNotReady,
                            closed.getMessage());
                }
                lookupSemaphore.release();
                return;
            }
            initializeTopicsListWatcher(watcherFuture, namespaceName, watcherId, compiledPattern);
            CompletableFuture<WatcherTopics> watcherTopicsFuture = watcherFuture.thenCompose(watcher -> {
                CompletableFuture<WatcherTopics> future = new CompletableFuture<>();
                // waits for an update that started after the watcher was created, for example after a metadata
                // store session event, since the matching topics are incomplete until the update completes
                watcher.whenMatchingTopicsAvailable(watcherTopicsCallback(watcher, future));
                return future;
            });
            completeWatchTopicListRequest(namespaceName, watcherId, requestId, topicsHash, lookupSemaphore,
                    watcherFuture, watcherFuture, watcherTopicsFuture);
        });
    }

    private void completeWatchTopicListRequest(NamespaceName namespaceName, long watcherId, long requestId,
                                               String topicsHash, Semaphore lookupSemaphore,
                                               CompletableFuture<TopicListWatcher> watcherFuture,
                                               CompletableFuture<TopicListWatcher> createdWatcherFuture,
                                               CompletableFuture<WatcherTopics> watcherTopicsFuture) {
        // A failed request removes the watcher it initialized, not one initialized by another authorized request.
        watcherTopicsFuture.thenAccept(watcherTopics -> {
                    TopicListWatcher watcher = watcherTopics.watcher();
                    Collection<String> topicList = watcherTopics.matchingTopics();
                    String hash = TopicList.calculateHash(topicList);
                    if (hash.equals(topicsHash)) {
                        topicList = Collections.emptyList();
                    }
                    log.debug()
                            .attr("connection", connection)
                            .attr("namespace", namespaceName)
                            .attr("requestId", requestId)
                            .log("Received WatchTopicList");
                    watcher.successResponseSendingStarted();
                    sendTopicListSuccessWithPermitAcquiringRetries(watcherId, watcherFuture, requestId, topicList, hash,
                            watcher::successResponseSendingCompleted, failure -> {
                                if (!isCancellation(failure) && watchers.remove(watcherId, watcherFuture)) {
                                    // An old response must not close a newer generation using the same watcher id.
                                    closeTopicListWatcher(watcherId, watcherFuture);
                                }
                                watcher.successResponseSendingCompleted();
                                // the request is waiting for a response unless the connection was closed
                                if (connection.isActive()) {
                                    connection.getCommandSender().sendErrorResponse(requestId,
                                            getWatchTopicListErrorCode(failure), failure.getMessage());
                                }
                            });
                    lookupSemaphore.release();
                })
                .exceptionally(ex -> {
                    if (connection.isActive()) {
                        log.warn()
                                .attr("connection", connection)
                                .attr("namespace", namespaceName)
                                .attr("requestId", requestId)
                                .exceptionMessage(ex)
                                .log("Error WatchTopicList");
                        connection.getCommandSender().sendErrorResponse(requestId,
                                getWatchTopicListErrorCode(ex), ex.getMessage());
                    } else {
                        // the connection was closed, there's no client to respond to
                        log.debug()
                                .attr("connection", connection)
                                .attr("namespace", namespaceName)
                                .attr("requestId", requestId)
                                .exceptionMessage(ex)
                                .log("WatchTopicList was cancelled since the connection was closed");
                    }
                    if (createdWatcherFuture != null && watchers.remove(watcherId, createdWatcherFuture)) {
                        // the request can fail after it created the watcher and registered it as a topic listener,
                        // for example when an update that started after the watcher was created fails
                        createdWatcherFuture.thenAccept(createdWatcher -> {
                            topicResources.deregisterPersistentTopicListener(createdWatcher);
                            createdWatcher.close();
                        });
                    }
                    lookupSemaphore.release();
                    return null;
                });
    }

    /**
     * Returns the pattern of the created watcher when it's the same as the given pattern, otherwise null.
     */
    private static TopicsPattern getCreatedWatcherTopicsPattern(CompletableFuture<TopicListWatcher> watcherFuture,
                                                                String topicsPatternString) {
        if (watcherFuture == null || watcherFuture.state() != Future.State.SUCCESS) {
            return null;
        }
        TopicsPattern topicsPattern = watcherFuture.resultNow().topicsPattern;
        return topicsPattern.inputPattern().equals(topicsPatternString) ? topicsPattern : null;
    }

    /**
     * A watcher and a snapshot of its matching topics.
     */
    private record WatcherTopics(TopicListWatcher watcher, Collection<String> matchingTopics) {
    }

    private static BiConsumer<Collection<String>, Throwable> watcherTopicsCallback(
            TopicListWatcher watcher, CompletableFuture<WatcherTopics> future) {
        return (matchingTopics, failure) -> {
            if (failure == null) {
                future.complete(new WatcherTopics(watcher, matchingTopics));
            } else {
                future.completeExceptionally(failure);
            }
        };
    }

    private void sendTopicListSuccessWithPermitAcquiringRetries(
            long watcherId, CompletableFuture<TopicListWatcher> watcherFuture, long requestId,
            Collection<String> topicList, String hash, Runnable successfulCompletionCallback,
            Consumer<Throwable> failedCompletionCallback) {
        // the success response is the response to the watch request, so a cancelled success response is reported
        // as a failure, so that the request can be completed with an error response
        // A replacement with the same watcher id must not revive an older response or its pending retries.
        BooleanSupplier isCancelled = () -> watchers.get(watcherId) != watcherFuture;
        performOperationWithPermitAcquiringRetries(watcherId, "topic list success", true, isCancelled,
                permitAcquireErrorHandler ->
                () -> connection.getCommandSender()
                        .sendWatchTopicListSuccess(requestId, watcherId, hash, topicList, permitAcquireErrorHandler,
                                isCancelled))
                // handled on the future of the whole operation, which also completes when the watcher was removed
                // before the first attempt and after retries
                .whenComplete((__, t) -> {
                    if (t != null) {
                        Throwable failure = FutureUtil.unwrapCompletionException(t);
                        if (isCancellation(failure)) {
                            log.debug()
                                    .attr("connection", connection)
                                    .attr("watcherId", watcherId)
                                    .log("Topic list success wasn't sent since the watcher was closed");
                        } else {
                            log.warn()
                                    .attr("connection", connection)
                                    .attr("watcherId", watcherId)
                                    .exception(t)
                                    .log("Failed to send topic list success. Watcher is not active.");
                        }
                        failedCompletionCallback.accept(failure);
                    } else {
                        // completed successfully, run the callback
                        successfulCompletionCallback.run();
                    }
                });
    }

    /***
     * @param topicsPattern The regexp for the topic name(not contains partition suffix).
     */
    public void initializeTopicsListWatcher(CompletableFuture<TopicListWatcher> watcherFuture,
            NamespaceName namespace, long watcherId, TopicsPattern topicsPattern) {
        if (watcherFuture.isDone()) {
            return;
        }
        if (!connection.isActive() || watchers.get(watcherId) != watcherFuture) {
            watcherFuture.completeExceptionally(newWatcherClosedException(watcherId));
            return;
        }
        AtomicReference<TopicListWatcher> watcherRef = new AtomicReference<>();
        Runnable beforeListing = () -> {
            // Register the watcher before the listing reads the namespace, so that it receives the topic changes that
            // the listing misses. It applies them to the listed topics.
            TopicListWatcher watcher = new TopicListWatcher(this, watcherId, namespace, topicsPattern,
                    connection.ctx().executor(), topicListUpdateMaxQueueSize);
            watcherRef.set(watcher);
            topicResources.registerPersistentTopicListener(watcher);
        };
        BooleanSupplier cancelled = () -> !connection.isActive() || watcherFuture.isDone()
                || watchers.get(watcherId) != watcherFuture;
        getTopics(namespace, beforeListing, cancelled).whenComplete((topics, exception) -> {
            TopicListWatcher w = watcherRef.get();
            if (exception != null) {
                if (w != null) {
                    w.close();
                    topicResources.deregisterPersistentTopicListener(w);
                }
                Throwable unwrappedException = FutureUtil.unwrapCompletionException(exception);
                if (connection.isActive() && !watcherFuture.isDone() && watchers.get(watcherId) == watcherFuture
                        && (unwrappedException instanceof AsyncSemaphore.PermitAcquireTimeoutException
                        || unwrappedException instanceof AsyncSemaphore.PermitAcquireQueueFullException)) {
                    // retry with backoff if permit acquisition fails due to timeout or queue full
                    long retryAfterMillis = this.retryBackoff.next().toMillis();
                    log.info()
                            .attr("connection", connection)
                            .exceptionMessage(unwrappedException)
                            .attr("watcherId", watcherId)
                            .attr("namespace", namespace)
                            .attr("retryAfterMillis", retryAfterMillis)
                            .log("when initializing topic list watcher for namespace. Retrying");
                    connection.ctx().executor().schedule(
                            () -> initializeTopicsListWatcher(watcherFuture, namespace, watcherId, topicsPattern),
                            retryAfterMillis, TimeUnit.MILLISECONDS);
                } else {
                    if (isCancellation(unwrappedException)) {
                        log.debug()
                                .attr("connection", connection)
                                .attr("watcherId", watcherId)
                                .attr("namespace", namespace)
                                .log("Topic list watcher initialization was cancelled");
                    } else {
                        log.warn()
                                .attr("connection", connection)
                                .attr("watcherId", watcherId)
                                .attr("namespace", namespace)
                                .exception(unwrappedException)
                                .log("Failed to initialize topic list watcher");
                    }
                    watcherFuture.completeExceptionally(unwrappedException);
                }
            } else {
                w.initializeMatchingTopics(topics);
                if (!watcherFuture.complete(w)) {
                    log.warn()
                            .attr("connection", connection)
                            .attr("watcherId", watcherId)
                            .log("Watcher future was already completed. Deregistering");
                    w.close();
                    topicResources.deregisterPersistentTopicListener(w);
                    watchers.remove(watcherId, watcherFuture);
                }
            }
        });
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace, long watcherId) {
        return getTopics(namespace, watcherId, null);
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace, long watcherId,
                                                      Runnable beforeListing) {
        BooleanSupplier isPermitRequestCancelled = () -> !connection.isActive() || !watchers.containsKey(watcherId);
        if (isPermitRequestCancelled.getAsBoolean()) {
            return CompletableFuture.failedFuture(
                    new AsyncSemaphore.PermitAcquireCancelledException("Permit acquisition was cancelled"));
        }
        return getTopics(namespace, beforeListing, isPermitRequestCancelled);
    }

    private CompletableFuture<List<String>> getTopics(NamespaceName namespace,
                                                      Runnable beforeListing,
                                                      BooleanSupplier isPermitRequestCancelled) {
        TopicListSizeResultCache.ResultHolder listSizeHolder = pulsar.getBrokerService().getTopicListSizeResultCache()
                .getTopicListSize(namespace.toString(), CommandGetTopicsOfNamespace.Mode.PERSISTENT);
        AsyncDualMemoryLimiter maxTopicListInFlightLimiter = pulsar.getBrokerService().getMaxTopicListInFlightLimiter();

        return listSizeHolder.getSizeAsync().thenCompose(initialSize -> {
            // use heap size limiter to avoid broker getting overwhelmed by a lot of concurrent topic list requests
            return maxTopicListInFlightLimiter.withAcquiredPermits(initialSize,
                            AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY, isPermitRequestCancelled, initialPermits -> {
                                if (beforeListing != null) {
                                    beforeListing.run();
                                }
                                return namespaceService.getListOfUserTopics(namespace,
                                        CommandGetTopicsOfNamespace.Mode.PERSISTENT).thenComposeAsync(topics -> {
                                    long actualSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
                                    listSizeHolder.updateSize(actualSize);
                                    if (initialSize != actualSize) {
                                        // use updated permits to slow down responses so that backpressure gets applied
                                        return maxTopicListInFlightLimiter.withUpdatedPermits(initialPermits,
                                                actualSize,
                                                isPermitRequestCancelled, updatedPermits -> {
                                                    // reset retry backoff
                                                    retryBackoff.reset();
                                                    // just return the topics which were already retrieved before
                                                    return CompletableFuture.completedFuture(topics);
                                                }, CompletableFuture::failedFuture);
                                    } else {
                                        // reset retry backoff
                                        retryBackoff.reset();
                                        return CompletableFuture.completedFuture(topics);
                                    }
                                }, connection.ctx().executor());
                            }, CompletableFuture::failedFuture)
                    .whenComplete((__, t) -> {
                        if (t != null) {
                            // let concurrent requests waiting for the size estimate proceed
                            listSizeHolder.resetIfInitializing();
                        }
                    })
                    .thenApplyAsync(Function.identity(), connection.ctx().executor());
        });
    }

    CompletableFuture<Void> updateTopicListWatcher(TopicListWatcher watcher) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            internalUpdateTopicListWatcher(watcher, future);
        } catch (Exception e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    void internalUpdateTopicListWatcher(TopicListWatcher watcher, CompletableFuture<Void> future) {
        NamespaceName namespace = watcher.namespace;
        long watcherId = watcher.id;
        getTopics(namespace, watcherId).whenComplete((topics, exception) -> {
            if (exception != null) {
                Throwable unwrappedException = FutureUtil.unwrapCompletionException(exception);
                if (!connection.isActive() || watcher.closed || isCancellation(unwrappedException)) {
                    // the connection or the watcher was closed, closing the watcher completes the requests
                    // waiting for the update
                    log.debug()
                            .attr("connection", connection)
                            .attr("watcherId", watcherId)
                            .attr("namespace", namespace)
                            .log("Topic list watcher update was cancelled");
                    future.completeExceptionally(unwrappedException);
                } else if (unwrappedException instanceof AsyncSemaphore.PermitAcquireLimitExceededException) {
                    // the topic list can't be listed within the topic list memory limit, retrying wouldn't help.
                    // The watcher can't send updates without a successful update, so close it.
                    log.warn()
                            .attr("connection", connection)
                            .attr("watcherId", watcherId)
                            .attr("namespace", namespace)
                            .exceptionMessage(unwrappedException)
                            .log("Closing topic list watcher since the topic list is larger than the topic list "
                                    + "memory limit");
                    // fail the requests waiting for the update with this failure before closing the watcher fails
                    // them with a watcher closed error, so that they get a non-retriable error response
                    watcher.failUpdateCallbacks(unwrappedException);
                    deleteTopicListWatcher(watcherId);
                    future.completeExceptionally(unwrappedException);
                } else {
                    // Retry with backoff. Until the update completes, the watcher queues the topic changes and
                    // doesn't send updates, so giving up would leave the watcher without updates.
                    // Requests waiting for the update get an error response instead of waiting for the retries.
                    watcher.failUpdateCallbacks(unwrappedException);
                    long retryAfterMillis = this.retryBackoff.next().toMillis();
                    log.info()
                            .attr("connection", connection)
                            .exceptionMessage(unwrappedException)
                            .attr("watcherId", watcherId)
                            .attr("namespace", namespace)
                            .attr("retryAfterMillis", retryAfterMillis)
                            .log("Failed to update topic list watcher for namespace. Retrying");
                    connection.ctx().executor()
                            .schedule(() -> internalUpdateTopicListWatcher(watcher, future),
                                    retryAfterMillis, TimeUnit.MILLISECONDS);
                }
            } else {
                watcher.updateTopics(topics);
                future.complete(null);
            }
        });
    }

    public void handleWatchTopicListClose(CommandWatchTopicListClose commandWatchTopicListClose) {
        long requestId = commandWatchTopicListClose.getRequestId();
        long watcherId = commandWatchTopicListClose.getWatcherId();
        deleteTopicListWatcher(watcherId);
        connection.getCommandSender().sendSuccessResponse(requestId);
    }

    public void deleteTopicListWatcher(Long watcherId) {
        closeTopicListWatcher(watcherId, watchers.remove(watcherId));
    }

    private void closeTopicListWatcher(Long watcherId, CompletableFuture<TopicListWatcher> watcherFuture) {
        if (watcherFuture == null) {
            log.info()
                    .attr("watcherId", watcherId)
                    .attr("value", connection.toString())
                    .log("TopicListWatcher was not registered on the connection");
            return;
        }

        if (!watcherFuture.isDone() && watcherFuture
                .completeExceptionally(new IllegalStateException("Closed watcher before creation was complete"))) {
            // We have received a request to close the watcher before it was actually completed, we have marked the
            // watcher future as failed and we can tell the client the close operation was successful. When the actual
            // create operation will complete, the new watcher will be discarded.
            log.info()
                    .attr("value", connection.toString())
                    .attr("watcherId", watcherId)
                    .log("Closed watcher before its creation was completed. watcherId");
            return;
        }

        // deregister topic listener while avoiding race conditions
        watcherFuture.whenComplete((watcher, t) -> {
            if (watcher != null) {
                topicResources.deregisterPersistentTopicListener(watcher);
                watcher.close();
                log.info()
                        .attr("value", connection.toString())
                        .attr("watcherId", watcherId)
                        .log("Closed watcher, watcherId");
            } else if (t != null) {
                log.info()
                        .attr("value", connection.toString())
                        .attr("watcherId", watcherId)
                        .log("Closed watcher that failed to be created. watcherId");
            }
        });
    }

    private boolean isCurrentWatcher(TopicListWatcher watcher) {
        CompletableFuture<TopicListWatcher> watcherFuture = watchers.get(watcher.id);
        return watcherFuture != null && watcherFuture.isDone() && !watcherFuture.isCompletedExceptionally()
                && watcherFuture.getNow(null) == watcher;
    }

    /**
     * @param deletedTopics topic names deleted(contains the partition suffix).
     * @param newTopics topics names added(contains the partition suffix).
     */
    public void sendTopicListUpdate(long watcherId, String topicsHash, List<String> deletedTopics,
                                    List<String> newTopics, Runnable completionCallback) {
        CompletableFuture<TopicListWatcher> watcherFuture = watchers.get(watcherId);
        sendTopicListUpdate(watcherId, topicsHash, deletedTopics, newTopics,
                () -> watcherFuture == null || watchers.get(watcherId) != watcherFuture, completionCallback);
    }

    void sendTopicListUpdate(long watcherId, String topicsHash, List<String> deletedTopics,
                             List<String> newTopics, BooleanSupplier isCancelled, Runnable completionCallback) {
        performOperationWithPermitAcquiringRetries(watcherId, "topic list update", false, isCancelled,
                permitAcquireErrorHandler ->
                () -> connection.getCommandSender()
                        .sendWatchTopicListUpdate(watcherId, newTopics, deletedTopics, topicsHash,
                                permitAcquireErrorHandler, isCancelled))
                // handled on the future of the whole operation, so that the callback runs once also after retries
                .whenComplete((__, t) -> {
                    if (t != null) {
                        log.warn()
                                .attr("connection", connection)
                                .attr("watcherId", watcherId)
                                .exception(t)
                                .log("Failed to send topic list update for watcherId=. Watcher will be in "
                                        + "inconsistent state.");
                    }
                    completionCallback.run();
                });
    }

    // performs an operation with infinite permit acquiring retries.
    // If acquiring permits fails, it will retry after a backoff period.
    // When failOnCancellation is true, an operation that is skipped because the connection was closed or the
    // operation was cancelled completes exceptionally with PermitAcquireCancelledException instead of successfully.
    // The returned future completes when the operation has completed, including the retries.
    private CompletableFuture<Void> performOperationWithPermitAcquiringRetries(long watcherId, String operationName,
                                                            boolean failOnCancellation,
                                                            BooleanSupplier isCancelled,
                                                            Function<Function<Throwable, CompletableFuture<Void>>,
                                                                    Supplier<CompletableFuture<Void>>>
                                                                    asyncOperationFactory) {
        // holds a reference to the operation, this is to resolve a circular dependency between the error handler and
        // the actual operation
        AtomicReference<Supplier<CompletableFuture<Void>>> operationRef = new AtomicReference<>();
        // create the error handler for the operation
        Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler =
                createPermitAcquireErrorHandler(watcherId, operationName, failOnCancellation, isCancelled,
                        () -> operationRef.get().get());
        // create the async operation using the factory function. Pass the error handler to the factory function.
        Supplier<CompletableFuture<Void>> asyncOperation = asyncOperationFactory.apply(permitAcquireErrorHandler);
        // set the operation to run into the operation reference
        operationRef.set(() -> {
            if (!connection.isActive() || isCancelled.getAsBoolean()) {
                // do nothing if the connection has already been closed or the operation was cancelled
                return failOnCancellation ? CompletableFuture.failedFuture(newWatcherClosedException(watcherId))
                        : CompletableFuture.completedFuture(null);
            }
            return asyncOperation.get().thenRun(() -> retryBackoff.reset());
        });
        // run the operation
        return operationRef.get().get();
    }

    // retries acquiring permits until the connection is closed or the operation is cancelled
    private Function<Throwable, CompletableFuture<Void>> createPermitAcquireErrorHandler(long watcherId,
                                                                                         String operationName,
                                                                                         boolean failOnCancellation,
                                                                                         BooleanSupplier isCancelled,
                                                                                         Supplier<CompletableFuture
                                                                                                 <Void>> operationRef) {
        ScheduledExecutorService scheduledExecutor = connection.ctx().channel().eventLoop();
        AtomicInteger retryCount = new AtomicInteger(0);
        return t -> {
            Throwable unwrappedException = FutureUtil.unwrapCompletionException(t);
            if (isCancellation(unwrappedException)
                    || !connection.isActive()
                    || isCancelled.getAsBoolean()) {
                // stop retrying
                return failOnCancellation ? CompletableFuture.failedFuture(newWatcherClosedException(watcherId))
                        : CompletableFuture.completedFuture(null);
            }
            if (unwrappedException instanceof AsyncSemaphore.PermitAcquireLimitExceededException) {
                // the command is larger than the direct memory limit, retrying wouldn't help
                return CompletableFuture.failedFuture(unwrappedException);
            }
            long retryDelay = retryBackoff.next().toMillis();
            retryCount.incrementAndGet();
            log.info()
                    .attr("connection", connection)
                    .attr("operationName", operationName)
                    .attr("get", retryCount.get())
                    .attr("retryDelay", retryDelay)
                    .exceptionMessage(t)
                    .log("Cannot acquire direct memory tokens for sending. Retry in ms.");
            CompletableFuture<Void> future = new CompletableFuture<>();
            scheduledExecutor.schedule(() -> FutureUtil.completeAfter(future, operationRef.get()), retryDelay,
                    TimeUnit.MILLISECONDS);
            return future;
        };
    }

    /**
     * Maps a failure of a watch request to the error response. A topic list or a response that is larger than the
     * topic list memory limit gets a non-retriable error, since a retry fails the same way until the topic list is
     * measured again.
     */
    private static ServerError getWatchTopicListErrorCode(Throwable failure) {
        if (AsyncDualMemoryLimiterUtil.isPermitAcquireLimitExceeded(failure)
                || FutureUtil.unwrapCompletionException(failure) instanceof PolicyNotAllowedException) {
            return ServerError.NotAllowedError;
        }
        return BrokerServiceException.getClientErrorCode(new BrokerServiceException.ServerMetadataException(failure));
    }

    private static AsyncSemaphore.PermitAcquireCancelledException newWatcherClosedException(long watcherId) {
        return new AsyncSemaphore.PermitAcquireCancelledException("Topic list watcher " + watcherId
                + " was closed");
    }

    private static boolean isCancellation(Throwable unwrappedException) {
        return unwrappedException instanceof AsyncSemaphore.PermitAcquireCancelledException
                || unwrappedException instanceof AsyncSemaphore.PermitAcquireAlreadyClosedException;
    }

    @VisibleForTesting
    CompletableFuture<TopicListWatcher> getWatcherFuture(long watcherId) {
        return watchers.get(watcherId);
    }
}
