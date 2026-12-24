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

import static java.util.Objects.requireNonNull;
import static org.apache.pulsar.broker.service.TopicPoliciesService.getEventKey;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import io.opentelemetry.api.metrics.LongCounter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.commons.lang3.concurrent.ConcurrentInitializer;
import org.apache.commons.lang3.concurrent.LazyInitializer;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceBundleOwnershipListener;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.TopicMessageImpl;
import org.apache.pulsar.common.events.ActionType;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.events.PulsarEvent;
import org.apache.pulsar.common.events.TopicPoliciesEvent;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Cached topic policies service will cache the system topic reader and the topic policies
 *
 * While reader cache for the namespace was removed, the topic policies will remove automatically.
 */
@CustomLog
public class SystemTopicBasedTopicPoliciesService implements TopicPoliciesService {

    public static final String TOPIC_POLICIES_CACHE_INIT_TIMEOUT_METRIC_NAME =
            "pulsar.broker.topic.policies.cache.init.timeout.count";

    private final PulsarService pulsarService;
    private final HashSet<String> localCluster;
    private final String clusterName;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final LongCounter policyCacheInitTimeoutCounter;

    private final ConcurrentInitializer<NamespaceEventsSystemTopicFactory>
            namespaceEventsSystemTopicFactoryLazyInitializer = new LazyInitializer<>() {
        @Override
        protected NamespaceEventsSystemTopicFactory initialize() {
            try {
                return new NamespaceEventsSystemTopicFactory(pulsarService.getClient());
            } catch (PulsarServerException e) {
                log.error().exception(e).log("Create namespace event system topic factory error.");
                throw new RuntimeException(e);
            }
        }
    };

    @VisibleForTesting
    final Map<TopicName, TopicPolicies> policiesCache = new ConcurrentHashMap<>();

    final Map<TopicName, TopicPolicies> globalPoliciesCache = new ConcurrentHashMap<>();

    // The bundles and not only their number: a bundle can be reported as loaded or unloaded more than once in a row,
    // for example as loaded again when its transfer is aborted and this broker keeps it.
    private final Map<NamespaceName, Set<NamespaceBundle>> ownedBundlesPerNamespace = new ConcurrentHashMap<>();

    private final Map<NamespaceName, CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>>
            readerCaches = new ConcurrentHashMap<>();

    final Map<NamespaceName, CompletableFuture<Void>> policyCacheInitMap = new ConcurrentHashMap<>();

    @VisibleForTesting
    final Map<TopicName, List<TopicPolicyListener>> listeners = new ConcurrentHashMap<>();

    private final Map<NamespaceName, TopicPolicyMessageHandlerTracker> topicPolicyMessageHandlerTrackers =
            new ConcurrentHashMap<>();

    // Namespaces whose next policy cache initialization re-notifies the topic-policy listeners even when
    // topicPolicyListenerReplayEnabled is off, because the initialization before it was dropped together with its
    // reader (dropInitializationIfCurrent). The value holds the topics that had cached policies before, so the
    // listeners of those that have none now are told.
    private final Map<NamespaceName, TopicsWithPoliciesBeforeReplacement> listenerReplayPending =
            new ConcurrentHashMap<>();

    private final AsyncLoadingCache<NamespaceName, SystemTopicClient.Writer<PulsarEvent>> writerCaches;

    // Sequencer for policy updates per topic and per policy type (global/local)
    // Key: Pair<TopicName, Boolean (isGlobal)>, Value: CompletableFuture<Void> representing the last update in sequence
    private final ConcurrentHashMap<Pair<TopicName, Boolean>, CompletableFuture<Void>> topicPolicyUpdateSequencer =
            new ConcurrentHashMap<>();

    public SystemTopicBasedTopicPoliciesService(PulsarService pulsarService) {
        this.pulsarService = pulsarService;
        this.clusterName = pulsarService.getConfiguration().getClusterName();
        this.localCluster = Sets.newHashSet(clusterName);
        this.policyCacheInitTimeoutCounter = pulsarService.getOpenTelemetry().getMeter()
                .counterBuilder(TOPIC_POLICIES_CACHE_INIT_TIMEOUT_METRIC_NAME)
                .setDescription("The number of times initializing a namespace's topic policies cache timed out "
                        + "because the __change_events system-topic reader was stuck. Each occurrence closes the "
                        + "stuck reader and clears the cached state so topic loading can be retried.")
                .setUnit("{timeout}")
                .build();
        this.writerCaches = Caffeine.newBuilder()
                .expireAfterAccess(5, TimeUnit.MINUTES)
                .removalListener((namespaceName, writer, cause) -> {
                    try {
                        ((SystemTopicClient.Writer) writer).close();
                    } catch (Exception e) {
                        log.error().attr("namespace", namespaceName).exception(e).log("Close writer error.");
                    }
                })
                .recordStats()
                .executor(pulsarService.getExecutor())
                .buildAsync((namespaceName, executor) -> {
                    if (closed.get()) {
                        return CompletableFuture.failedFuture(
                                new BrokerServiceException(getClass().getName() + " is closed."));
                    }
                    SystemTopicClient<PulsarEvent> systemTopicClient = getNamespaceEventsSystemTopicFactory()
                            .createTopicPoliciesSystemTopicClient(namespaceName);
                    return systemTopicClient.newWriterAsync();
                });

        CacheMetricsCollector.CAFFEINE.addCache("system-topic-policies-writer-cache", writerCaches);
    }

    @Override
    public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName) {
        return deleteTopicPoliciesAsync(topicName, false);
    }

    /**
     * @param keepGlobalPolicies only be used when a topic was deleted because users removes current
     *    cluster from the policy "replicatedClusters".
     *    See also https://github.com/apache/pulsar/blob/master/pip/pip-422.md
     */
    @Override
    public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName,
                                                            boolean keepGlobalPolicies) {
        if (NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject()) || isSelf(topicName)) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName changeEvents = NamespaceEventsSystemTopicFactory.getEventsTopicName(topicName.getNamespaceObject());
        CompletableFuture<Boolean> changeEventTopicExists = pulsarService.getPulsarResources().getTopicResources()
                .persistentTopicExists(changeEvents).thenCompose(nonPartitionedExists -> {
            if (!nonPartitionedExists) {
                // To check whether partitioned __change_events exists.
                // Instead of checking partitioned metadata, we check the first partition, because there is a case
                // does not work if we choose checking partitioned metadata.
                // The case's details:
                // 1. Start 2 clusters: c1 and c2.
                // 2. Enable replication between c1 and c2 with a global ZK.
                // 3. The partitioned metadata was shared using by c1 and c2.
                // 4. Pulsar only delete partitions when the topic is deleting from c1, because c2 is still using
                //    partitioned metadata.
                return pulsarService.getPulsarResources().getTopicResources()
                        .persistentTopicExists(changeEvents.getPartition(0));
            }
            return CompletableFuture.completedFuture(true);
        });
        return changeEventTopicExists.thenCompose(exists -> {
            // If the system topic named "__change_events" has been deleted, it means all the data in the topic have
            // been deleted, so we do not need to delete the message that we want to delete again.
            if (!exists) {
                log.info()
                        .attr("changeEvents", changeEvents)
                        .log("Skip delete topic-level policies because has been removed before");
                return CompletableFuture.completedFuture(null);
            }
            // delete local policy
            return updateTopicPoliciesAsync(topicName, null, false, ActionType.DELETE, true).thenCompose(__ -> {
                if (keepGlobalPolicies) {
                    // skip deleting global policy due to PIP-422
                    return CompletableFuture.completedFuture(null);
                }
                // delete global policy
                return updateTopicPoliciesAsync(topicName, null, true, ActionType.DELETE, true);
            });
        });
    }

    @Override
    public CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName,
                                                            boolean isGlobalPolicy,
                                                            boolean skipUpdateWhenTopicPolicyDoesntExist,
                                                            Consumer<TopicPolicies> policyUpdater) {
        if (NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            return CompletableFuture.failedFuture(new BrokerServiceException.NotAllowedException(
                    "Not allowed to update topic policy for the heartbeat topic"));
        }
        return updateTopicPoliciesAsync(topicName, policyUpdater, isGlobalPolicy, ActionType.UPDATE,
                skipUpdateWhenTopicPolicyDoesntExist);
    }

    private CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName,
                                                             Consumer<TopicPolicies> policyUpdater,
                                                             boolean isGlobalPolicy,
                                                             ActionType actionType,
                                                             boolean skipUpdateWhenTopicPolicyDoesntExist) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(new BrokerServiceException(getClass().getName() + " is closed."));
        }
        TopicName partitionedTopicName = TopicName.get(topicName.getPartitionedTopicName());
        Pair<TopicName, Boolean> sequencerKey = Pair.of(partitionedTopicName, isGlobalPolicy);

        CompletableFuture<Void> operationFuture = new CompletableFuture<>();

        // Chain the operation on the sequencer for the specific topic and policy type
        topicPolicyUpdateSequencer.compute(sequencerKey, (key, existingFuture) -> {
            CompletableFuture<Void> chain = (existingFuture == null || existingFuture.isDone())
                    ? CompletableFuture.completedFuture(null)
                    : existingFuture;

            return chain.thenCompose(v ->
                    pulsarService.getPulsarResources().getNamespaceResources()
                            .getPoliciesAsync(topicName.getNamespaceObject())
                            .thenCompose(namespacePolicies -> {
                                if (namespacePolicies.isPresent() && namespacePolicies.get().deleted) {
                                    log.debug()
                                            .attr("topic", topicName)
                                            .log("skip sending topic policy event since the namespace is deleted");
                                    return CompletableFuture.completedFuture(null);
                                }
                                return getTopicPoliciesAsync(partitionedTopicName,
                                        isGlobalPolicy ? GetType.GLOBAL_ONLY : GetType.LOCAL_ONLY)
                                        .thenCompose(currentPolicies -> {
                                            if (currentPolicies.isEmpty() && skipUpdateWhenTopicPolicyDoesntExist) {
                                                log.debug()
                                                        .attr("topic", topicName)
                                                        .log("No existing policies, skipping sending event as "
                                                                + "requested");
                                                return CompletableFuture.completedFuture(null);
                                            }
                                            TopicPolicies policiesToUpdate;
                                            if (actionType == ActionType.DELETE) {
                                                policiesToUpdate = null; // For delete, policies object is null
                                            } else {
                                                policiesToUpdate = currentPolicies.isEmpty()
                                                        ? createTopicPolicies(isGlobalPolicy)
                                                        : currentPolicies.get().clone();
                                                policyUpdater.accept(policiesToUpdate);
                                            }
                                            return sendTopicPolicyEventInternal(topicName, actionType, policiesToUpdate,
                                                    isGlobalPolicy);
                                        })
                                        .thenCompose(messageId -> {
                                            if (messageId == null) {
                                                return CompletableFuture.completedFuture(null);
                                            } else {
                                                // asynchronously wait until the message ID is read by the reader
                                                return untilMessageIdHasBeenRead(topicName.getNamespaceObject(),
                                                        messageId);
                                            }
                                        });
                            }));
        }).whenComplete((res, ex) -> {
            // remove the current future from the sequencer map, if it is done
            // this would remove the future from the sequencer map when the last operation completes in the chained
            // future
            topicPolicyUpdateSequencer.compute(sequencerKey, (key, chainedFuture) -> {
                if (chainedFuture != null && chainedFuture.isDone()) {
                    // Remove the completed future from the sequencer map
                    return null;
                }
                return chainedFuture;
            });
            if (ex != null) {
                operationFuture.completeExceptionally(FutureUtil.unwrapCompletionException(ex));
            } else {
                operationFuture.complete(res);
            }
        });
        return operationFuture;
    }

    /**
     * Asynchronously waits until the message ID has been read by the reader.
     * This ensures that the write operation has been fully processed and the changes are effective.
     * @param namespaceObject the namespace object for which the message ID is being tracked
     * @param messageId the message ID to wait for being handled
     * @return a CompletableFuture that completes when the message ID has been read by the reader, or fails with a
     *         {@link TimeoutException} when the reader does not read it within
     *         {@code topicPoliciesCacheInitTimeoutSeconds}
     */
    private CompletableFuture<Void> untilMessageIdHasBeenRead(NamespaceName namespaceObject, MessageId messageId) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        // The initialization whose reader has to read the event back, and its tracker, taken in one compute() step on
        // the namespace. A tracker is created (getMessageHandlerTracker) and removed inside such a step only, and
        // removed only in the step that drops the initialization it belongs to (dropInitializationIfCurrent,
        // cleanPoliciesCacheInitMap). So the pair read here is consistent: the wait is registered with the tracker
        // of the initialization it blames on a timeout, and a reader replacement cannot register it with the new
        // reader's tracker while the old reader's initialization gets the blame. It is the initialization current
        // now, not the one the update read its policies from, because a reader that replaces a stalled one records
        // the events of its first pass over the topic in the tracker, so the wait completes when the replacement
        // has applied the event (see initPolicesCache).
        MutableObject<CompletableFuture<Void>> initFuture = new MutableObject<>();
        MutableObject<TopicPolicyMessageHandlerTracker> tracker = new MutableObject<>();
        policyCacheInitMap.compute(namespaceObject, (__, currentInitFuture) -> {
            initFuture.setValue(currentInitFuture);
            tracker.setValue(getMessageHandlerTracker(namespaceObject));
            return currentInitFuture;
        });
        // Read before the wait is registered, so a wait that is visible in the tracker already has its timeout: a
        // change of the setting made once the wait is counted (pendingReadBackWaits) cannot apply to it.
        long timeoutSeconds = pulsarService.getConfiguration().getTopicPoliciesCacheInitTimeoutSeconds();
        // Outside compute(): a wait for an event that was already read back completes here, and its callbacks run.
        tracker.getValue().addPendingFuture((MessageIdAdv) messageId, future);
        scheduleReadBackTimeout(namespaceObject, messageId, future, initFuture.getValue(), timeoutSeconds);
        return future;
    }

    /**
     * Bound the wait for the namespace's {@code __change_events} reader to read {@code messageId} back. A reader can
     * stay connected and stop delivering (for example when its subscription on the owner broker is bound to a closed
     * cursor), and then nothing short of a namespace unload completes {@code readBackFuture}: every later update of
     * the same topic queues behind it in {@link #topicPolicyUpdateSequencer}, and a topic deletion waiting for it
     * leaves the topic fenced (issue #27366). Failing the wait releases them. The timeout also shows that the reader
     * is stalled, so the reader that belongs to {@code initFuture} is closed: the next initialization then reads the
     * topic with a fresh reader, instead of every later update in the namespace timing out as well.
     *
     * @param initFuture the initialization whose reader was expected to read the event back and whose tracker holds
     *                   the wait, or {@code null} when the namespace had none; only that initialization's reader is
     *                   closed
     * @param timeoutSeconds {@code topicPoliciesCacheInitTimeoutSeconds} as it was before the wait was registered;
     *                       {@code 0} or less means no timeout
     */
    private void scheduleReadBackTimeout(@NonNull NamespaceName namespace, @NonNull MessageId messageId,
                                         @NonNull CompletableFuture<Void> readBackFuture,
                                         @Nullable CompletableFuture<Void> initFuture, long timeoutSeconds) {
        if (timeoutSeconds <= 0 || readBackFuture.isDone()) {
            return;
        }
        final ScheduledFuture<?> timeoutTask = pulsarService.getExecutor().schedule(() -> {
            TimeoutException timeoutException = new TimeoutException(String.format(
                    "Timed out after %d seconds waiting for the __change_events reader of namespace %s to read back "
                            + "the topic policy event %s", timeoutSeconds, namespace, messageId));
            // Fail the wait before the cleanup below: closing the message-handler tracker completes the waits that are
            // still pending normally, and this one must report the timeout.
            if (readBackFuture.completeExceptionally(timeoutException)) {
                log.error()
                        .attr("namespace", namespace)
                        .attr("messageId", messageId)
                        .attr("timeoutSeconds", timeoutSeconds)
                        .log("Timed out waiting for the __change_events reader to read back a topic policy event; "
                                + "replacing the stalled reader so the namespace's topic policies can be updated "
                                + "again");
                if (initFuture != null) {
                    try {
                        replaceStalledReader(namespace, initFuture);
                    } catch (Throwable cleanupEx) {
                        log.error()
                                .attr("namespace", namespace)
                                .exception(cleanupEx)
                                .log("Failed to replace the stalled __change_events reader after a read-back timeout");
                    }
                }
            }
        }, timeoutSeconds, TimeUnit.SECONDS);
        // Skip the timeout once the wait is over, whether the event was read back or not.
        readBackFuture.whenComplete((__, ex) -> timeoutTask.cancel(false));
    }

    /**
     * Close the reader of {@code initFuture}'s initialization, which stopped delivering, drop the policies it had
     * cached (see {@link #dropInitializationIfCurrent}), and read the namespace's {@code __change_events} again with
     * a fresh reader if this broker still serves topics of the namespace.
     */
    private void replaceStalledReader(@NonNull NamespaceName namespace, @NonNull CompletableFuture<Void> initFuture) {
        TopicsWithPoliciesBeforeReplacement replayRequest = dropInitializationIfCurrent(namespace, initFuture);
        if (replayRequest != null) {
            settleListenerReplayAfterDrop(namespace, replayRequest, true);
        }
    }

    /**
     * Decides what becomes of the listener replay that {@link #dropInitializationIfCurrent} has requested. A broker
     * that owns no bundle of the namespace has no topic of it loaded, so there the request is removed. The check
     * runs on the namespace's ordered executor, like the bundle loads and unloads in
     * {@link #addOwnedNamespaceBundleAsync}: the drop runs on another thread, where a bundle whose load is still
     * queued here would not count yet, although its topics can be loaded already.
     *
     * @param replayRequest the request that the drop recorded; a request that a later drop has recorded or merged
     *                      is left to the check that follows that drop
     * @param readAgain whether to start the next initialization when the broker owns a bundle of the namespace;
     *                  otherwise the next topic policy access of the namespace starts it
     */
    private void settleListenerReplayAfterDrop(@NonNull NamespaceName namespace,
                                               @NonNull TopicsWithPoliciesBeforeReplacement replayRequest,
                                               boolean readAgain) {
        pulsarService.getOrderedExecutor().executeOrdered(namespace, () -> {
            if (!ownsBundleOf(namespace)) {
                listenerReplayPending.computeIfPresent(namespace,
                        (__, pending) -> pending == replayRequest ? null : pending);
                return;
            }
            if (readAgain) {
                prepareInitPoliciesCacheAsync(namespace).exceptionally(t -> {
                    log.warn()
                            .attr("namespace", namespace)
                            .exceptionMessage(t)
                            .log("Failed to initialize the policies cache again after replacing the stalled "
                                    + "__change_events reader; the next topic policy access retries it");
                    return null;
                });
            }
        });
    }

    /** Whether this broker owns a bundle of {@code namespace}, which is when it can have topics of it loaded. */
    private boolean ownsBundleOf(@NonNull NamespaceName namespace) {
        return ownedBundlesPerNamespace.containsKey(namespace);
    }

    private record TopicsWithPoliciesBeforeReplacement(Set<TopicName> localTopics, Set<TopicName> globalTopics) {

        TopicsWithPoliciesBeforeReplacement {
            localTopics = Set.copyOf(localTopics);
            globalTopics = Set.copyOf(globalTopics);
        }

        /** For a reader that is replaced again before the initialization that follows the first replacement ends. */
        TopicsWithPoliciesBeforeReplacement mergedWith(TopicsWithPoliciesBeforeReplacement other) {
            Set<TopicName> mergedLocalTopics = new HashSet<>(localTopics);
            mergedLocalTopics.addAll(other.localTopics);
            Set<TopicName> mergedGlobalTopics = new HashSet<>(globalTopics);
            mergedGlobalTopics.addAll(other.globalTopics);
            return new TopicsWithPoliciesBeforeReplacement(mergedLocalTopics, mergedGlobalTopics);
        }
    }

    private TopicsWithPoliciesBeforeReplacement removeCachedPolicies(@NonNull NamespaceName namespace) {
        return new TopicsWithPoliciesBeforeReplacement(removeNamespaceTopics(policiesCache, namespace),
                removeNamespaceTopics(globalPoliciesCache, namespace));
    }

    private static Set<TopicName> removeNamespaceTopics(Map<TopicName, TopicPolicies> cache, NamespaceName namespace) {
        Set<TopicName> removedTopics = new HashSet<>();
        for (Iterator<TopicName> topics = cache.keySet().iterator(); topics.hasNext();) {
            TopicName topicName = topics.next();
            if (Objects.equals(topicName.getNamespaceObject(), namespace)) {
                removedTopics.add(topicName);
                topics.remove();
            }
        }
        return removedTopics;
    }

    private TopicPolicyMessageHandlerTracker getMessageHandlerTracker(NamespaceName namespaceObject) {
        return topicPolicyMessageHandlerTrackers.computeIfAbsent(namespaceObject,
                ns -> new TopicPolicyMessageHandlerTracker());
    }

    private record PendingMessageFuture(MessageId messageId, CompletableFuture<Void> future)
            implements Comparable<PendingMessageFuture> {
        @Override
        public int compareTo(PendingMessageFuture o) {
            return messageId.compareTo(o.messageId);
        }
    }

    /**
     * This tracks the last handled message IDs for each partition of the topic policies topic and
     * pending futures for topic policy messages. Each namespace has its own tracker instance since
     * this is tracking the per-namespace __change_events topic.
     * The purpose for this tracker is to ensure that write operations on topic policies don't complete before the topic
     * policies message has been read by the reader and effective.
     */
    private static class TopicPolicyMessageHandlerTracker implements AutoCloseable {
        private final List<MessageIdAdv> lastHandledMessageIds = new ArrayList<>();
        private final List<PriorityQueue<PendingMessageFuture>> pendingFutures = new ArrayList<>();
        private boolean closed = false;

        /**
         * Called after a message ID has been handled by the reader.
         * This will update the last handled message ID for the partition and complete any pending futures that are
         * registered to the handled message ID or before it.
         * @param messageId the message ID that has been handled
         */
        public synchronized void handleMessageId(MessageIdAdv messageId) {
            if (closed) {
                return;
            }
            int partitionIndex = messageId.getPartitionIndex();
            if (partitionIndex < 0) {
                partitionIndex = 0;
            }
            while (lastHandledMessageIds.size() <= partitionIndex) {
                lastHandledMessageIds.add(null);
            }
            lastHandledMessageIds.set(partitionIndex, messageId);
            if (pendingFutures.size() > partitionIndex) {
                PriorityQueue<PendingMessageFuture> pq = pendingFutures.get(partitionIndex);
                while (!pq.isEmpty() && pq.peek().messageId.compareTo(messageId) <= 0) {
                    PendingMessageFuture pendingFuture = pq.poll();
                    completeFuture(pendingFuture.messageId(), pendingFuture.future());
                }
            }
        }

        /**
         * Adds a pending future for a message ID. If the message ID is already handled, the future will be completed
         * immediately.
         * @param messageId the message ID to add the future for
         * @param future the future to complete when the message ID is handled
         */
        public synchronized void addPendingFuture(MessageIdAdv messageId, CompletableFuture<Void> future) {
            if (closed) {
                completeFuture(messageId, future);
                return;
            }
            int partitionIndex = messageId.getPartitionIndex();
            if (partitionIndex < 0) {
                partitionIndex = 0;
            }
            while (pendingFutures.size() <= partitionIndex) {
                pendingFutures.add(new PriorityQueue<>());
            }
            MessageIdAdv lastHandledMessageId =
                    lastHandledMessageIds.size() > partitionIndex ? lastHandledMessageIds.get(partitionIndex) : null;
            if (lastHandledMessageId != null && lastHandledMessageId.compareTo(messageId) >= 0) {
                // If the messageId is already handled, complete the future immediately
                completeFuture(messageId, future);
                return;
            }
            pendingFutures.get(partitionIndex).add(new PendingMessageFuture(messageId, future));
        }

        /** How many read-back waits are registered and not yet completed. */
        synchronized int pendingCount() {
            int count = 0;
            for (PriorityQueue<PendingMessageFuture> pq : pendingFutures) {
                count += pq.size();
            }
            return count;
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                for (PriorityQueue<PendingMessageFuture> pq : pendingFutures) {
                    while (!pq.isEmpty()) {
                        PendingMessageFuture pendingFuture = pq.poll();
                        completeFuture(pendingFuture.messageId(), pendingFuture.future());
                    }
                }
                pendingFutures.clear();
                lastHandledMessageIds.clear();
            }
        }

        private void completeFuture(MessageId messageId, CompletableFuture<Void> future) {
            try {
                future.complete(null);
            } catch (Exception ex) {
                log.error()
                        .attr("messageId", messageId)
                        .exception(ex)
                        .log("Failed to complete pending future for message id.");
            }
        }
    }


    private static TopicPolicies createTopicPolicies(boolean isGlobalPolicy) {
        TopicPolicies topicPolicies = new TopicPolicies();
        topicPolicies.setIsGlobal(isGlobalPolicy);
        return topicPolicies;
    }

    private CompletableFuture<MessageId> sendTopicPolicyEventInternal(TopicName topicName, ActionType actionType,
                                                                      @Nullable TopicPolicies policies,
                                                                      boolean isGlobalPolicy) {
        return writerCaches.get(topicName.getNamespaceObject())
                .thenCompose(writer -> {
                    PulsarEvent event = getPulsarEvent(topicName, actionType, policies, isGlobalPolicy);
                    String eventKey = getEventKey(event, isGlobalPolicy);

                    if (actionType == ActionType.DELETE) {
                        var future = writer.deleteAsync(eventKey, event);
                        future.exceptionally(ex -> {
                            log.error()
                                    .attr("policyType", isGlobalPolicy ? "global" : "local")
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to delete topic policy");
                            return null;
                        });
                        return future;
                    } else {
                        return writer.writeAsync(eventKey, event);
                    }
                }).exceptionally(t -> {
                    // The cached writer will be closed when an exception happens
                    // This is potentially not a great idea since we should be able to rely on the Pulsar client's
                    // behavior for restoring a Producer after a failure.
                    cleanWriterCache(topicName.getNamespaceObject());
                    throw FutureUtil.wrapToCompletionException(t);
                });
    }

    private PulsarEvent getPulsarEvent(TopicName topicName, ActionType actionType, @Nullable TopicPolicies policies,
                                       boolean isGlobalPolicy) {
        PulsarEvent.PulsarEventBuilder builder = PulsarEvent.builder();
        if (!isGlobalPolicy) {
            // we don't need to replicate local policies to remote cluster, so set `replicateTo` to localCluster.
            builder.replicateTo(localCluster);
        }
        return builder
                .actionType(actionType)
                .eventType(EventType.TOPIC_POLICY)
                .topicPoliciesEvent(
                        TopicPoliciesEvent.builder()
                                .domain(topicName.getDomain().toString())
                                .tenant(topicName.getTenant())
                                .namespace(topicName.getNamespaceObject().getLocalName())
                                .topic(TopicName.get(topicName.getPartitionedTopicName()).getLocalName())
                                .policies(policies)
                                .build())
                .build();
    }

    private void notifyListener(String key, @Nullable PulsarEvent value) {
        // delete policies
        if (value == null) {
            TopicName topicName = TopicName.get(TopicPoliciesService.unwrapEventKey(key).getPartitionedTopicName());
            notifyListenersForTopic(topicName, null);
            return;
        }

        if (!EventType.TOPIC_POLICY.equals(value.getEventType())) {
            return;
        }
        TopicPoliciesEvent event = value.getTopicPoliciesEvent();
        TopicName topicName = TopicName.get(event.getDomain(), event.getTenant(),
                event.getNamespace(), event.getTopic());
        notifyListenersForTopic(topicName, event.getPolicies());
    }

    /**
     * Notifies the topic-policy listeners registered for {@code topicName} of a policy update.
     *
     * <p>The {@link TopicPolicyListener#onUpdate} calls are dispatched to the per-topic ordered executor
     * rather than run inline. The reader callbacks that drive notifications (the {@link #initPolicesCache}
     * replay loop and {@link #readMorePoliciesAsync}) run on the broker executor, which is shared with other
     * broker tasks. A listener (e.g.
     * {@code PersistentTopic.onUpdate} -> {@code applyUpdatedTopicPolicies}) can perform non-trivial and
     * even blocking work, so running it inline serializes and can stall topic-policy loading for every
     * namespace (issue #26037). Keying {@code executeOrdered} by {@code topicName} preserves per-topic
     * notification ordering.
     */
    private void notifyListenersForTopic(TopicName topicName, @Nullable TopicPolicies policies) {
        // The per-topic value is a CopyOnWriteArrayList, so iterating it later on the executor thread stays
        // safe even if a listener is registered/unregistered between dispatch and execution.
        List<TopicPolicyListener> topicListeners = listeners.get(topicName);
        if (topicListeners == null || topicListeners.isEmpty()) {
            return;
        }
        pulsarService.getBrokerService().getTopicPoliciesNotifyThread(topicName).execute(() -> {
            internalNotifyTopicListeners(topicName, policies, topicListeners);
        });
    }

    // this method should only be called from the topic ordered executor thread
    // use notifyListenersForTopic/notifyListenersForTopicAsync instead
    private static void internalNotifyTopicListeners(TopicName topicName, @Nullable TopicPolicies policies,
                                  List<TopicPolicyListener> topicListeners) {
        for (TopicPolicyListener listener : topicListeners) {
            try {
                listener.onUpdate(policies);
            } catch (Throwable error) {
                log.error().attr("topic", topicName).attr("listener", listener).exception(error)
                        .log("Error in notifying listener on topic policy update.");
            }
        }
    }

    private CompletableFuture<Void> notifyListenersForTopicAsync(TopicName topicName,
                                                                 @Nullable TopicPolicies policies) {
        // The per-topic value is a CopyOnWriteArrayList, so iterating it later on the executor thread stays
        // safe even if a listener is registered/unregistered between dispatch and execution.
        List<TopicPolicyListener> topicListeners = listeners.get(topicName);
        if (topicListeners == null || topicListeners.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        ExecutorService pinnedTopicOrderedExecutor =
                pulsarService.getBrokerService().getTopicPoliciesNotifyThread(topicName);
        return CompletableFuture.runAsync(() -> {
            internalNotifyTopicListeners(topicName, policies, topicListeners);
        }, pinnedTopicOrderedExecutor);
    }

    @Override
    public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
        requireNonNull(topicName);
        final var namespace = topicName.getNamespaceObject();
        if (NamespaceService.isHeartbeatNamespace(namespace) || isSelf(topicName)) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new ServiceUnitNotReadyException(getClass().getName() + " is closed."));
        }
        // When the extensible load manager initializes its channel topic, it will trigger the topic policies
        // initialization by calling this method. At the moment, the load manager does not start so the lookup
        // for "__change_events" will fail. In this case, just return an empty policies to avoid deadlock.
        final var loadManager = pulsarService.getLoadManager().get();
        if (loadManager == null || !loadManager.started()) {
            if (closed.get()) {
                return CompletableFuture.failedFuture(
                        new ServiceUnitNotReadyException(getClass().getName() + " is closed."));
            }
            return CompletableFuture.completedFuture(Optional.empty());
        }
        final CompletableFuture<Boolean> preparedFuture = prepareInitPoliciesCacheAsync(topicName.getNamespaceObject());
        // switch thread to avoid potential metadata thread cost and recursive deadlock. Use the broker executor, not
        // the common pool, which can have a single worker that blocking tasks of other components would hold up.
        return preparedFuture.thenComposeAsync(inserted -> {
            if (closed.get()) {
                return CompletableFuture.failedFuture(
                        new ServiceUnitNotReadyException(getClass().getName() + " is closed."));
            }
            // initialized : policies
            final Mutable<Pair<Boolean, Optional<TopicPolicies>>> policiesFutureHolder = new MutableObject<>();
            // NOTICE: avoid using any callback with lock scope to avoid deadlock
            policyCacheInitMap.compute(namespace, (___, existingFuture) -> {
                // A namespace-bundle bounce landing inside the thread hop above drops the cached policies together
                // with the future tracking their load, then starts a new load under a new future: the presence of a
                // future is not enough, since reading the caches mid-load reports "no policies" for a topic that has
                // some. Read them only from a load that finished successfully; a missing, still running or failed
                // future takes the retry below, which awaits a load again before reading. (!inserted -- namespace
                // being deleted -- keeps answering from whatever the caches still hold.)
                if (!inserted || (existingFuture != null && existingFuture.isDone()
                        && !existingFuture.isCompletedExceptionally())) {
                    final var partitionedTopicName = TopicName.get(topicName.getPartitionedTopicName());
                    final var policies = Optional.ofNullable(switch (type) {
                        case GLOBAL_ONLY -> globalPoliciesCache.get(partitionedTopicName);
                        case LOCAL_ONLY -> policiesCache.get(partitionedTopicName);
                    });
                    policiesFutureHolder.setValue(Pair.of(true, policies));
                } else {
                    policiesFutureHolder.setValue(Pair.of(false, null));
                }
                return existingFuture;
            });
            if (closed.get()) {
                return CompletableFuture.failedFuture(
                        new ServiceUnitNotReadyException(getClass().getName() + " is closed."));
            }
            final var p = policiesFutureHolder.get();
            if (!p.getLeft()) {
                log.info()
                        .attr("namespace", namespace)
                        .log("Policy cache init future is missing, failed or not yet complete, "
                                + "retry getTopicPolicies again");
                return getTopicPoliciesAsync(topicName, type);
            }
            return CompletableFuture.completedFuture(p.getRight());
        }, pulsarService.getExecutor());
    }

    public void addOwnedNamespaceBundleAsync(NamespaceBundle namespaceBundle) {
        NamespaceName namespace = namespaceBundle.getNamespaceObject();
        if (NamespaceService.isHeartbeatNamespace(namespace)) {
            return;
        }
        Set<NamespaceBundle> ownedBundles =
                ownedBundlesPerNamespace.computeIfAbsent(namespace, k -> ConcurrentHashMap.newKeySet());
        boolean isFirstBundle = ownedBundles.isEmpty();
        ownedBundles.add(namespaceBundle);
        if (isFirstBundle) {
            // initialize policies cache asynchronously on the first bundle load
            prepareInitPoliciesCacheAsync(namespace).exceptionally(t -> {
                log.warn()
                        .attr("namespace", namespace)
                        .exceptionMessage(t)
                        .log("Failed to prepare policies cache for namespace due to previously logged error");
                return null;
            });
        }
    }

    @VisibleForTesting
    @NonNull CompletableFuture<Boolean> prepareInitPoliciesCacheAsync(@NonNull NamespaceName namespace) {
        if (namespace == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected NamespaceName should not be null"));
        }
        if (closed.get()) {
            return CompletableFuture.completedFuture(false);
        }
        return pulsarService.getPulsarResources().getNamespaceResources().getPoliciesAsync(namespace)
                .thenCompose(namespacePolicies -> {
                    if (namespacePolicies.isEmpty() || namespacePolicies.get().deleted) {
                        log.info()
                                .attr("namespace", namespace)
                                .log("skip prepare init policies cache since the namespace is deleted");
                        return CompletableFuture.completedFuture(false);
                    }

                    CompletableFuture<Void> initNamespacePolicyFuture = new CompletableFuture<>();
                    MutableObject<CompletableFuture<Void>> existingInit = new MutableObject<>();
                    MutableObject<CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>> readerSlot =
                            new MutableObject<>();
                    AtomicBoolean readerSlotCreated = new AtomicBoolean();
                    policyCacheInitMap.compute(namespace, (__, currentInitFuture) -> {
                        if (currentInitFuture != null) {
                            existingInit.setValue(currentInitFuture);
                            return currentInitFuture;
                        }
                        // The initialization and its reader slot are installed in one step, and a namespace unload or
                        // a reader replacement removes both in one step (cleanPoliciesCacheInitMap,
                        // dropInitializationIfCurrent). So an initialization that is dropped before its reader
                        // exists has already published the slot that the unload removes and closes, and the reader
                        // created afterwards is closed on arrival instead of staying cached, one event in, for the
                        // next initialization to inherit. The reader itself is created after the step: that sets
                        // up a client consumer, and may create the client.
                        readerSlot.setValue(readerCaches.computeIfAbsent(namespace, ___ -> {
                            readerSlotCreated.set(true);
                            return new CompletableFuture<>();
                        }));
                        return initNamespacePolicyFuture;
                    });
                    if (existingInit.getValue() == null) {
                        // Topic loading waits on this future, so a system-topic reader that gets stuck (e.g. after
                        // __change_events is unloaded and the reconnected reader stops making progress) would pin the
                        // policy cache for the whole namespace until the broker restarts (issue #25294). Bound the
                        // initialization so it fails fast and cleans up, letting topic loading retry with a fresh
                        // reader.
                        scheduleInitPolicesCacheTimeout(namespace, initNamespacePolicyFuture);
                        final CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerCompletableFuture =
                                readerSlot.getValue();
                        if (readerSlotCreated.get()) {
                            try {
                                FutureUtil.completeAfter(readerCompletableFuture, createSystemTopicClient(namespace));
                            } catch (Throwable t) {
                                readerCompletableFuture.completeExceptionally(t);
                            }
                        }
                        readerCompletableFuture
                                .thenCompose(reader -> {
                                    final CompletableFuture<Void> stageFuture = new CompletableFuture<>();
                                    initPolicesCache(reader, stageFuture, initNamespacePolicyFuture);
                                    return stageFuture
                                            // Read policies in background
                                            .thenAccept(__ -> readMorePoliciesAsync(reader, initNamespacePolicyFuture));
                                }).thenApply(__ -> {
                                    initNamespacePolicyFuture.complete(null);
                                    return null;
                                }).exceptionally(ex -> {
                                    try {
                                        // Identity-guarded cleanup: a concurrent timeout cleanup or a namespace unload
                                        // may already have dropped this future and let a retry install a fresh
                                        // future/reader, so clean up by namespace key here would clobber that newer
                                        // attempt. Tear down state only while this future still owns the namespace.
                                        if (readerCompletableFuture.isCompletedExceptionally()) {
                                            log.error()
                                                    .attr("namespace", namespace)
                                                    .exception(ex)
                                                    .log("Failed to create reader on __change_events topic");
                                        }
                                        // The reader of a failed first pass is closed, whatever the failure. A
                                        // reader kept for the retry would continue from its position, so the
                                        // policies it had read would have to stay cached; a reader that reconnects
                                        // into a newer compaction of the topic never sees the deletion of one of
                                        // them. A kept reader would also stay subscribed, with nothing reading
                                        // from it, on a broker that owns no bundle of the namespace (issue #27366).
                                        initNamespacePolicyFuture.completeExceptionally(ex);
                                        cleanupFailedPolicyCacheInit(namespace, initNamespacePolicyFuture);
                                    } catch (Throwable cleanupEx) {
                                        // Adding this catch to avoid break callback chain
                                        log.error()
                                                .attr("namespace", namespace)
                                                .exception(cleanupEx)
                                                .log("Failed to cleanup reader on __change_events topic");
                                    }
                                    return null;
                                });

                        return initNamespacePolicyFuture.thenApply(__ -> true);
                    } else {
                        return existingInit.getValue().thenApply(__ -> true);
                    }
                });
    }

    protected CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> createSystemTopicClient(
            NamespaceName namespace) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new BrokerServiceException(getClass().getName() + " is closed."));
        }
        try {
            createSystemTopicFactoryIfNeeded();
        } catch (PulsarServerException ex) {
            return FutureUtil.failedFuture(ex);
        }
        final SystemTopicClient<PulsarEvent> systemTopicClient = getNamespaceEventsSystemTopicFactory()
                .createTopicPoliciesSystemTopicClient(namespace);
        return systemTopicClient.newReaderAsync();
    }

    void removeOwnedNamespaceBundleAsync(NamespaceBundle namespaceBundle) {
        NamespaceName namespace = namespaceBundle.getNamespaceObject();
        if (NamespaceService.isHeartbeatNamespace(namespace)) {
            return;
        }
        Set<NamespaceBundle> ownedBundles = ownedBundlesPerNamespace.get(namespace);
        if (ownedBundles != null) {
            ownedBundles.remove(namespaceBundle);
        }
        if (ownedBundles == null || ownedBundles.isEmpty()) {
            cleanPoliciesCacheInitMap(namespace);
            cleanWriterCache(namespace);
            cleanOwnedBundles(namespace);
        }
    }

    @Override
    public void start(PulsarService pulsarService) {

        pulsarService.getNamespaceService().addNamespaceBundleOwnershipListener(
                new NamespaceBundleOwnershipListener() {

                    @Override
                    public void onLoad(NamespaceBundle bundle) {
                        pulsarService.getOrderedExecutor().executeOrdered(bundle.getNamespaceObject(),
                                () -> addOwnedNamespaceBundleAsync(bundle));
                    }

                    @Override
                    public void unLoad(NamespaceBundle bundle) {
                        pulsarService.getOrderedExecutor().executeOrdered(bundle.getNamespaceObject(),
                                () -> removeOwnedNamespaceBundleAsync(bundle));
                    }

                    @Override
                    public boolean test(NamespaceBundle namespaceBundle) {
                        return true;
                    }
                });
    }

    /**
     * Bound the topic-policies cache initialization for {@code namespace} so a stuck {@code __change_events} reader
     * cannot pin the cache (and therefore topic loading) for the whole namespace indefinitely (issue #25294). If the
     * timeout wins the race to complete {@code initNamespacePolicyFuture}, the cached state is cleared and the stuck
     * reader is closed so a subsequent load retries from scratch rather than waiting until the broker restarts.
     */
    private void scheduleInitPolicesCacheTimeout(@NonNull NamespaceName namespace,
                                                 @NonNull CompletableFuture<Void> initNamespacePolicyFuture) {
        long timeoutSeconds = pulsarService.getConfiguration().getTopicPoliciesCacheInitTimeoutSeconds();
        if (timeoutSeconds <= 0) {
            return;
        }
        final ScheduledFuture<?> timeoutTask = pulsarService.getExecutor().schedule(() -> {
            TimeoutException timeoutException = new TimeoutException(String.format(
                    "Timed out after %d seconds initializing the topic policies cache for namespace %s; the "
                            + "__change_events reader did not reach the end of the topic", timeoutSeconds, namespace));
            if (initNamespacePolicyFuture.completeExceptionally(timeoutException)) {
                policyCacheInitTimeoutCounter.add(1);
                log.error()
                        .attr("namespace", namespace)
                        .attr("timeoutSeconds", timeoutSeconds)
                        .log("Timed out initializing the topic policies cache; closing the stuck __change_events "
                                + "reader so the namespace can be loaded again");
                try {
                    cleanupFailedPolicyCacheInit(namespace, initNamespacePolicyFuture);
                } catch (Throwable cleanupEx) {
                    log.error()
                            .attr("namespace", namespace)
                            .exception(cleanupEx)
                            .log("Failed to clean up the topic policies cache after init timeout");
                }
            }
        }, timeoutSeconds, TimeUnit.SECONDS);
        // Cancel the timeout once initialization finishes (successfully or not) so we don't leak scheduled tasks.
        initNamespacePolicyFuture.whenComplete((__, ex) -> timeoutTask.cancel(false));
    }

    /**
     * Identity-guarded cleanup for an initialization that failed (it timed out, the {@code __change_events} reader
     * could not be created, or reading the topic threw), or whose background reader was later closed (an
     * {@code AlreadyClosedException} surfaced in {@link #readMorePoliciesAsync} after a namespace unload closed the
     * reader). Unlike {@link #cleanPoliciesCacheInitMap}, which
     * removes/closes by namespace key unconditionally, this only tears down state that still belongs to
     * {@code initFuture}. By the time the failure is observed, a concurrent retry — or a namespace-bundle unload that
     * left the init future orphaned — may already own the namespace with a fresh future and reader; removing by key
     * would drop that newer future and close its reader, pinning the namespace again. Guarding on identity ensures a
     * late failure never clobbers a newer initialization.
     *
     * <p>The reader and the message-handler tracker that belong to the initialization are closed, and the policies
     * that reader had cached are dropped (see {@link #dropInitializationIfCurrent}). Nothing starts the next
     * initialization here; the next topic policy access of the namespace does.
     */
    @VisibleForTesting
    void cleanupFailedPolicyCacheInit(@NonNull NamespaceName namespace, @NonNull CompletableFuture<Void> initFuture) {
        TopicsWithPoliciesBeforeReplacement replayRequest = dropInitializationIfCurrent(namespace, initFuture);
        if (replayRequest != null) {
            settleListenerReplayAfterDrop(namespace, replayRequest, false);
        }
    }

    /**
     * Drops {@code initFuture} from {@link #policyCacheInitMap} while it is still the namespace's current
     * initialization, and with it the reader and the message-handler tracker that belong to it, and the policies
     * that reader had cached. The map removals happen in one {@code compute} step on the namespace, so the next
     * initialization, which is installed through this map, can neither be handed this reader nor record its first
     * pass in this tracker, which is about to be closed (see {@link #untilMessageIdHasBeenRead} for what that
     * pairing guarantees). Failing the initialization and closing the reader and the tracker complete futures, so
     * they come after the step.
     *
     * <p>The cached policies cannot outlive the reader that read them. The next reader reads the compacted topic
     * from the start and applies only the events it finds, so a policy that is deleted while the namespace has no
     * reader, and whose tombstone compaction has dropped since, would stay cached: policy reads would return it, and
     * the next update of the topic would write it back.
     *
     * <p>The topics loaded here get none of the events written until the next reader has caught up, and a new
     * initialization only fills the caches. So that initialization also re-notifies the topic-policy listeners of
     * the namespace, whatever {@code topicPolicyListenerReplayEnabled} says: without it a loaded topic would keep
     * enforcing the policies it had when the reader was closed until its next policy update or reload. Listeners of
     * a topic whose policies are gone get the {@code null} update that a delivered deletion gives them. The replay
     * is requested here whether or not this broker owns a bundle of the namespace; the caller has that decided on
     * the namespace's ordered executor ({@link #settleListenerReplayAfterDrop}).
     *
     * @return the listener replay request as it stands after this drop, or {@code null} when {@code initFuture} was
     *         not the current initialization and nothing was touched
     */
    @Nullable
    private TopicsWithPoliciesBeforeReplacement dropInitializationIfCurrent(
            @NonNull NamespaceName namespace, @NonNull CompletableFuture<Void> initFuture) {
        // Capture the reader before dropping the init future so we only close the reader that belongs to this
        // initialization, never one a concurrent retry creates immediately afterwards.
        CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerFuture = readerCaches.get(namespace);

        MutableObject<TopicsWithPoliciesBeforeReplacement> replayRequest = new MutableObject<>();
        AtomicBoolean readerRemoved = new AtomicBoolean();
        MutableObject<TopicPolicyMessageHandlerTracker> removedTracker = new MutableObject<>();
        policyCacheInitMap.compute(namespace, (__, currentInitFuture) -> {
            // Identity guard: only proceed while this initialization still owns the namespace's init future.
            if (currentInitFuture != initFuture) {
                // Superseded by a retry or an unload; that owner is responsible for its own reader/state.
                return currentInitFuture;
            }
            readerRemoved.set(readerFuture != null && readerCaches.remove(namespace, readerFuture));
            // Whatever tracker is installed is this initialization's: a tracker is created and removed inside
            // compute() on this key only, so no other initialization can have installed one meanwhile.
            removedTracker.setValue(topicPolicyMessageHandlerTrackers.remove(namespace));
            // The cached policies go in the same step as the initialization they belong to. A policy read takes its
            // answer inside compute() on this key, from a completed initialization only, and the next
            // initialization is installed through this map as well, so no read sees the namespace's cache while it
            // is empty or half rebuilt. A late delivery of this reader cannot put a policy back after this step
            // (applyEventIfCurrent). The replay is requested here too, so that the next initialization cannot reach
            // the end of the topic without it.
            replayRequest.setValue(listenerReplayPending.merge(namespace, removeCachedPolicies(namespace),
                    TopicsWithPoliciesBeforeReplacement::mergedWith));
            return null;
        });
        if (replayRequest.getValue() == null) {
            return null;
        }

        // Complete the dropped future (a no-op if the caller already completed it) outside any map remapping function,
        // so awaiting topic loads fail fast and retry instead of hanging until the broker restarts (issue #25294).
        failPendingPolicyCacheInit(namespace, initFuture);
        if (readerRemoved.get()) {
            closeReader(namespace, readerFuture);
        }
        if (removedTracker.getValue() != null) {
            removedTracker.getValue().close();
        }
        return replayRequest.getValue();
    }

    private void closeReader(@NonNull NamespaceName namespace,
                             @NonNull CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerFuture) {
        if (!readerFuture.isCompletedExceptionally()) {
            readerFuture.thenCompose(SystemTopicClient.Reader::closeAsync)
                    .exceptionally(ex -> {
                        log.warn().attr("namespace", namespace).exception(ex).log("Close change_event reader fail.");
                        return null;
                    });
        }
    }

    /**
     * The first pass of {@code reader} over the namespace's {@code __change_events}, from the start of the compacted
     * topic to its end: fills the policy caches and completes {@code stageFuture} when the end is reached, or fails
     * it when the pass cannot get there.
     *
     * @param initFuture the initialization this pass belongs to; the pass writes to the caches only while it is the
     *                   namespace's current one, and ends when it has been superseded
     */
    private void initPolicesCache(SystemTopicClient.Reader<PulsarEvent> reader, CompletableFuture<Void> stageFuture,
                                  CompletableFuture<Void> initFuture) {
        NamespaceName namespaceObject = reader.getSystemTopic().getTopicName().getNamespaceObject();
        if (closed.get()) {
            stageFuture.completeExceptionally(new BrokerServiceException(getClass().getName() + " is closed."));
            cleanPoliciesCacheInitMap(namespaceObject);
            return;
        }
        reader.hasMoreEventsAsync().whenComplete((hasMore, ex) -> {
            if (ex != null) {
                log.error()
                        .attr("topic", reader.getSystemTopic().getTopicName())
                        .exception(ex)
                        .log("Failed to check the move events for the system topic");
                stageFuture.completeExceptionally(ex);
                return;
            }
            if (hasMore) {
                // Not on the thread that completed the read: that can be the IO thread of the internal client's
                // connection to this broker, and msg.getValue() can block on a schema fetch over that same
                // connection, whose reply that thread then can't read. The broker executor owns no channels.
                acceptOnExecutor(reader.readNextAsync(), msg -> {
                    TopicPolicyMessageHandlerTracker tracker;
                    try {
                        PulsarEvent value = msg.getValue();
                        boolean ofNamespace = isEventForTopicOfNamespace(namespaceObject, msg.getKey(), value);
                        tracker = applyEventIfCurrent(namespaceObject, initFuture, msg.getKey(), value, ofNamespace);
                        if (tracker != null) {
                            if (ofNamespace) {
                                writeTombstoneForLegacyDeleteEvent(value);
                            }
                            // Recorded as read, like a live delivery in readMorePoliciesAsync. An update that wrote
                            // its event while the reader was being replaced finds it here: its wait for the
                            // read-back, registered after this pass has applied the event, completes at once instead
                            // of timing out on a delivery that never comes, since the event is behind this reader.
                            tracker.handleMessageId((MessageIdAdv) msg.getMessageId());
                        }
                    } finally {
                        msg.release();
                    }
                    if (tracker == null) {
                        log.debug()
                                .attr("namespaceObject", namespaceObject)
                                .log("Stop the first pass over the system topic: its initialization was superseded.");
                        stageFuture.completeExceptionally(supersededWhileReading(reader));
                        return;
                    }
                    log.debug()
                            .attr("namespaceObject", namespaceObject)
                            .log("Loop next event reading for system topic.");
                    initPolicesCache(reader, stageFuture, initFuture);
                }).exceptionally(e -> {
                    log.error()
                            .attr("topic", reader.getSystemTopic().getTopicName())
                            .exception(e)
                            .log("Failed to read event from the system topic.");
                    stageFuture.completeExceptionally(e);
                    return null;
                });
            } else {
                log.debug()
                        .attr("topic", reader.getSystemTopic().getTopicName())
                        .log("Reach the end of the system topic.");

                // Optionally re-notify the topic-policy listeners for this namespace with the cached policies.
                // Topics load their own policies on load (AbstractTopic#initTopicPolicy), so this replay is only
                // needed for custom plugins that register TopicPolicyListeners and rely on the broadcast; it is
                // off by default (topicPolicyListenerReplayEnabled). A reader that replaces one that was closed
                // with its initialization replays regardless: the topics that are already loaded missed the events
                // that no reader delivered.
                //
                // The notifications are queued here, each on the executor of its topic, and the pass ends without
                // waiting for the listeners. The caches are complete, so the policy reads and topic loads that wait
                // for the initialization get their answer, and a slow listener cannot run the initialization into
                // its timeout, which would drop it and request the replay again. The events that the reader
                // delivers from here on are queued behind (readMorePoliciesAsync starts when this pass has ended),
                // so each listener still gets the replay before them.
                //
                // Only the first pass of the namespace's current initialization takes the request, in a compute()
                // step like the one that records it (dropInitializationIfCurrent). A pass can get here after its
                // initialization was dropped: the answer to a check for more events that the reader sent before it
                // was closed still arrives. That pass would find the request of its own drop and the cache cleared
                // with it, and tell the listeners of every topic that its policies are gone.
                //
                // What the listeners are told is read from the caches in that step too. The initialization can be
                // dropped right after it, by its timeout for one, and the caches cleared with it: read then, they
                // would make every topic of the request look as if its policies were gone.
                boolean replayEnabled = pulsarService.getConfiguration().isTopicPolicyListenerReplayEnabled();
                AtomicBoolean superseded = new AtomicBoolean();
                MutableObject<ListenerReplay> listenerReplay = new MutableObject<>();
                policyCacheInitMap.compute(namespaceObject, (__, currentInitFuture) -> {
                    if (currentInitFuture == initFuture) {
                        TopicsWithPoliciesBeforeReplacement beforeReplacement =
                                listenerReplayPending.remove(namespaceObject);
                        if (beforeReplacement != null || replayEnabled) {
                            listenerReplay.setValue(listenerReplayOf(namespaceObject, beforeReplacement));
                        }
                    } else {
                        superseded.set(true);
                    }
                    return currentInitFuture;
                });
                if (superseded.get()) {
                    stageFuture.completeExceptionally(supersededWhileReading(reader));
                    return;
                }
                if (listenerReplay.getValue() != null) {
                    queueListenerReplay(listenerReplay.getValue());
                }
                stageFuture.complete(null);
            }
        });
    }

    private static BrokerServiceException supersededWhileReading(SystemTopicClient.Reader<PulsarEvent> reader) {
        TopicName systemTopic = reader.getSystemTopic().getTopicName();
        return new BrokerServiceException("Topic policies cache initialization for namespace "
                + systemTopic.getNamespaceObject() + " was superseded while reading " + systemTopic);
    }

    /**
     * Re-notifies the registered topic-policy listeners for every topic in {@code namespace} with the currently
     * cached policies (both local and global). Topics apply their own policies on load, so this is only needed for
     * custom plugins that register {@link TopicPolicyListener}s and rely on the broadcast when a namespace's policy
     * cache finishes loading (see {@code topicPolicyListenerReplayEnabled}).
     *
     * @return a future that completes when the listeners have handled the notifications, which are queued before
     *         this method returns
     */
    @VisibleForTesting
    CompletableFuture<Void> replayTopicPolicyListeners(NamespaceName namespace) {
        return notifyOfCachedPolicies(cachedPoliciesOf(namespace));
    }

    /**
     * What the first pass of an initialization re-notifies the listeners of, as the caches had it while that
     * initialization was current.
     *
     * @param topicsWithoutPolicies the topics that had policies before the reader was replaced and have none now;
     *                              a topic that lost its local and its global policies is in it twice
     * @param cachedPolicies        the cached policies of the namespace, local and global
     */
    record ListenerReplay(List<TopicName> topicsWithoutPolicies,
                          List<Map.Entry<TopicName, TopicPolicies>> cachedPolicies) {
    }

    /**
     * @param beforeReplacement the topics that had policies before a reader was closed with its initialization and
     *                          replaced, or {@code null} for the replay of {@code topicPolicyListenerReplayEnabled}
     */
    private ListenerReplay listenerReplayOf(NamespaceName namespace,
                                            @Nullable TopicsWithPoliciesBeforeReplacement beforeReplacement) {
        List<TopicName> topicsWithoutPolicies = new ArrayList<>();
        if (beforeReplacement != null) {
            addTopicsWithoutPolicies(beforeReplacement.localTopics(), policiesCache, topicsWithoutPolicies);
            addTopicsWithoutPolicies(beforeReplacement.globalTopics(), globalPoliciesCache, topicsWithoutPolicies);
        }
        return new ListenerReplay(topicsWithoutPolicies, cachedPoliciesOf(namespace));
    }

    private static void addTopicsWithoutPolicies(Set<TopicName> topicsBeforeReplacement,
                                                 Map<TopicName, TopicPolicies> cache,
                                                 List<TopicName> topicsWithoutPolicies) {
        for (TopicName topicName : topicsBeforeReplacement) {
            if (!cache.containsKey(topicName)) {
                topicsWithoutPolicies.add(topicName);
            }
        }
    }

    private List<Map.Entry<TopicName, TopicPolicies>> cachedPoliciesOf(NamespaceName namespace) {
        List<Map.Entry<TopicName, TopicPolicies>> cachedPolicies = new ArrayList<>();
        addNamespacePolicies(policiesCache, namespace, cachedPolicies);
        addNamespacePolicies(globalPoliciesCache, namespace, cachedPolicies);
        return cachedPolicies;
    }

    private static void addNamespacePolicies(Map<TopicName, TopicPolicies> cache, NamespaceName namespace,
                                             List<Map.Entry<TopicName, TopicPolicies>> cachedPolicies) {
        for (Map.Entry<TopicName, TopicPolicies> entry : cache.entrySet()) {
            if (Objects.equals(entry.getKey().getNamespaceObject(), namespace)) {
                cachedPolicies.add(Map.entry(entry.getKey(), entry.getValue()));
            }
        }
    }

    /**
     * Queues the notifications of {@code replay}, each on the executor of its topic, and returns without waiting
     * for the listeners. The listeners of a topic whose policies are gone get the {@code null} update that a
     * delivered deletion gives them; then every topic gets its cached policies.
     */
    @VisibleForTesting
    void queueListenerReplay(ListenerReplay replay) {
        for (TopicName topicName : replay.topicsWithoutPolicies()) {
            notifyListenersForTopic(topicName, null);
        }
        notifyOfCachedPolicies(replay.cachedPolicies());
    }

    private CompletableFuture<Void> notifyOfCachedPolicies(List<Map.Entry<TopicName, TopicPolicies>> cachedPolicies) {
        List<CompletableFuture<Void>> notifyFutures = new ArrayList<>();
        for (Map.Entry<TopicName, TopicPolicies> entry : cachedPolicies) {
            notifyFutures.add(notifyListenersForTopicAsync(entry.getKey(), entry.getValue()));
        }
        return FutureUtil.waitForAll(notifyFutures);
    }

    // Full teardown of a namespace's topic-policies state: removes and closes the reader, the message-handler
    // tracker, the cached policies and the init future. Used when the whole namespace is unloaded.
    @VisibleForTesting
    void cleanPoliciesCacheInitMap(@NonNull NamespaceName namespace) {
        MutableObject<CompletableFuture<Void>> removedInitFuture = new MutableObject<>();
        MutableObject<CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>> removedReader = new MutableObject<>();
        MutableObject<TopicPolicyMessageHandlerTracker> removedTracker = new MutableObject<>();
        policyCacheInitMap.compute(namespace, (k, v) -> {
            removedInitFuture.setValue(v);
            // The reader and the tracker go in the same step as the initialization, like the cached policies. An
            // initialization installs its reader slot in one step too (prepareInitPoliciesCacheAsync), so this
            // either finds that slot and closes it, or runs first and leaves the initialization dropped before it
            // could publish one. A delivery of the reader that is still current up to this step must not record
            // into a tracker that outlives it, and a delivery after it is dropped (applyEventIfCurrent). See
            // untilMessageIdHasBeenRead for what the pairing guarantees.
            removedReader.setValue(readerCaches.remove(namespace));
            removedTracker.setValue(topicPolicyMessageHandlerTrackers.remove(namespace));
            // In this step too, so that a drop that requests the replay (dropInitializationIfCurrent) either comes
            // first and has its request removed here, or finds its initialization gone and requests nothing.
            listenerReplayPending.remove(namespace);
            policiesCache.entrySet().removeIf(entry -> Objects.equals(entry.getKey().getNamespaceObject(), namespace));
            globalPoliciesCache.entrySet()
                    .removeIf(entry -> Objects.equals(entry.getKey().getNamespaceObject(), namespace));
            return null;
        });
        // Complete the removed init future and close the tracker outside the compute() remapping function: both
        // can run the awaiting callbacks synchronously, and doing that while holding the ConcurrentHashMap bin lock
        // risks a recursive map update / deadlock (see #24977).
        if (removedTracker.getValue() != null) {
            removedTracker.getValue().close();
        }
        failPendingPolicyCacheInit(namespace, removedInitFuture.get());
        CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerFuture = removedReader.getValue();
        if (readerFuture != null && !readerFuture.isCompletedExceptionally()) {
            readerFuture
                    .thenCompose(SystemTopicClient.Reader::closeAsync)
                    .exceptionally(ex -> {
                        log.warn().attr("namespace", namespace).exception(ex).log("Close change_event reader fail.");
                        return null;
                    });
        }
    }

    /**
     * Complete an init future that is being dropped from {@link #policyCacheInitMap} but never completed, so the
     * topic loads awaiting it fail fast and retry instead of hanging until the broker restarts (issue #25294).
     * No-op if the future was already completed by its own initialization chain.
     */
    private void failPendingPolicyCacheInit(@NonNull NamespaceName namespace,
                                            @Nullable CompletableFuture<Void> initFuture) {
        if (initFuture != null && !initFuture.isDone()) {
            initFuture.completeExceptionally(new BrokerServiceException(
                    "Topic policies cache initialization for namespace " + namespace
                            + " was aborted because the cached state was cleared"));
        }
    }

    private void cleanWriterCache(@NonNull NamespaceName namespace) {
        writerCaches.synchronous().invalidate(namespace);
    }

    private void cleanOwnedBundles(@NonNull NamespaceName namespace) {
        ownedBundlesPerNamespace.remove(namespace);
    }

    /**
     * This is an async method for the background reader to continue syncing new messages.
     *
     * Note: You should not do any blocking call here. because it will affect
     * #{@link SystemTopicBasedTopicPoliciesService#getTopicPoliciesAsync} method to block loading topic.
     */
    private void readMorePoliciesAsync(SystemTopicClient.Reader<PulsarEvent> reader,
                                       CompletableFuture<Void> initFuture) {
        NamespaceName namespaceObject = reader.getSystemTopic().getTopicName().getNamespaceObject();
        if (closed.get()) {
            cleanupFailedPolicyCacheInit(namespaceObject, initFuture);
            return;
        }
        // Not on the thread that completed the read, for the reason given in initPolicesCache: msg.getValue() can
        // block on a schema fetch over the IO thread's own connection.
        acceptOnExecutor(reader.readNextAsync(),
                msg -> {
                    try {
                        PulsarEvent value = msg.getValue();
                        boolean ofNamespace = isEventForTopicOfNamespace(namespaceObject, msg.getKey(), value);
                        TopicPolicyMessageHandlerTracker tracker =
                                applyEventIfCurrent(namespaceObject, initFuture, msg.getKey(), value, ofNamespace);
                        if (tracker == null) {
                            // A reader that was replaced or unloaded can still complete a receive it had handed out
                            // before it was closed. The namespace's state belongs to a newer initialization now (or
                            // to none), so this delivery changes nothing; the loop ends with AlreadyClosedException.
                            log.debug()
                                    .attr("topic", reader.getSystemTopic().getTopicName())
                                    .attr("messageId", msg.getMessageId())
                                    .log("Dropped an event delivered by a superseded system topic reader.");
                            return;
                        }
                        if (ofNamespace) {
                            writeTombstoneForLegacyDeleteEvent(value);
                        }
                        try {
                            tracker.handleMessageId((MessageIdAdv) msg.getMessageId());
                        } finally {
                            // The listeners still get this event's policies when a replacement lands between the
                            // write above and here. The replay the replacement triggers
                            // (queueListenerReplay) goes to the same per-topic executor and, dispatched
                            // after this in practice, brings them up to date.
                            if (ofNamespace) {
                                notifyListener(msg.getKey(), value);
                            }
                        }
                    } finally {
                        msg.release();
                    }
                })
                .whenComplete((__, ex) -> {
                    if (ex == null) {
                        readMorePoliciesAsync(reader, initFuture);
                    } else {
                        if (isAlreadyClosedException(ex)) {
                            log.info()
                                    .attr("topic", reader.getSystemTopic().getTopicName())
                                    .log("Closing the topic policies reader for");
                            // Tear down by init-future identity, not by namespace key: this reader may have been
                            // closed by a namespace unload while a concurrent reload already installed a fresh
                            // reader and init future for the same namespace (the close only surfaces here, on the
                            // client executor, afterwards). A namespace-keyed cleanup would clobber that newer
                            // generation and abort its init with "...aborted because the cached state was cleared",
                            // failing the reloading topic. cleanupFailedPolicyCacheInit only tears down state that
                            // still belongs to this initialization, so a superseded reader's late close is a no-op.
                            cleanupFailedPolicyCacheInit(namespaceObject, initFuture);
                        } else {
                            log.warn().exception(ex).log("Read more topic polices exception, read again.");
                            readMorePoliciesAsync(reader, initFuture);
                        }
                    }
                });
    }

    /**
     * Runs {@code action} on the broker executor once the read completes. The action releases the message; when the
     * executor rejects it (shutdown) the action never runs, so the message is released here and the future fails.
     */
    private CompletableFuture<Void> acceptOnExecutor(CompletableFuture<Message<PulsarEvent>> read,
                                                     Consumer<Message<PulsarEvent>> action) {
        return read.thenCompose(msg -> {
            try {
                return CompletableFuture.runAsync(() -> action.accept(msg), pulsarService.getExecutor());
            } catch (RejectedExecutionException e) {
                msg.release();
                throw e;
            }
        });
    }

    private boolean isAlreadyClosedException(Throwable ex) {
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        return cause instanceof PulsarClientException.AlreadyClosedException;
    }

    /**
     * Applies an event, already decoded into its {@code key} and {@code value}, to the policy caches, unless the
     * initialization that delivered it has been dropped together with its reader
     * ({@link #dropInitializationIfCurrent}) or by a namespace unload ({@link #cleanPoliciesCacheInitMap}). Both
     * clear the namespace's cached policies inside {@code policyCacheInitMap.compute} on the namespace, and so does
     * this check-and-write: it either lands before the clearing step, and is cleared with the rest, or finds the
     * initialization superseded and writes nothing. A reader that is closed can still complete a receive it had
     * already handed out, and a plain check before an unguarded write would let that delivery put a policy back
     * into the cleared cache; the reader that replaced it reads the compacted topic, which no longer holds the
     * tombstone of a policy deleted and compacted since, so nothing would remove it again.
     *
     * <p>Nothing inside {@code compute} completes a future or writes to the system topic, since either could re-enter
     * this map on the same key (see #24977): the tracker update, the listener notification and the tombstone of a
     * legacy delete event stay with the caller, and the event is decoded before, since decoding can wait for a schema
     * fetch. The tracker is looked up inside, so that it is the one of the initialization found current.
     *
     * @param ofNamespace whether the event is for a topic of {@code namespace} (see
     *                    {@link #isEventForTopicOfNamespace}); an event that is not leaves the caches unchanged, but
     *                    its delivery is still recorded in the tracker
     * @return the tracker that the delivery is to be recorded in, the one of {@code initFuture}'s initialization, or
     *         {@code null} when the delivery was dropped because the initialization is not the namespace's current one
     */
    @Nullable
    private TopicPolicyMessageHandlerTracker applyEventIfCurrent(@NonNull NamespaceName namespace,
                                                                 @NonNull CompletableFuture<Void> initFuture,
                                                                 String key, @Nullable PulsarEvent value,
                                                                 boolean ofNamespace) {
        MutableObject<TopicPolicyMessageHandlerTracker> tracker = new MutableObject<>();
        policyCacheInitMap.compute(namespace, (__, currentInitFuture) -> {
            if (currentInitFuture == initFuture) {
                if (ofNamespace) {
                    refreshTopicPoliciesCache(key, value);
                }
                tracker.setValue(getMessageHandlerTracker(namespace));
            }
            return currentInitFuture;
        });
        return tracker.getValue();
    }

    /**
     * Whether an event read from the {@code __change_events} topic of {@code namespace} is for a topic of that
     * namespace. The policies of a topic are written only to the {@code __change_events} topic of the topic's own
     * namespace, so an event for a topic of another namespace, or one whose topic name cannot be parsed, is not
     * applied: it changes neither the caches nor the listeners, and no tombstone is written for it. The topic is taken
     * from the message key for a tombstone and from the event otherwise, as {@link #refreshTopicPoliciesCache} does.
     */
    private boolean isEventForTopicOfNamespace(@NonNull NamespaceName namespace, String key,
                                               @Nullable PulsarEvent value) {
        if (value != null && !EventType.TOPIC_POLICY.equals(value.getEventType())) {
            // No topic policy is applied from other event types.
            return true;
        }
        TopicName topicName;
        try {
            if (value == null) {
                topicName = TopicPoliciesService.unwrapEventKey(key);
            } else {
                TopicPoliciesEvent event = value.getTopicPoliciesEvent();
                topicName = TopicName.get(event.getDomain(), event.getTenant(), event.getNamespace(),
                        event.getTopic());
            }
        } catch (RuntimeException e) {
            log.warn()
                    .attr("namespace", namespace)
                    .attr("key", key)
                    .exceptionMessage(e)
                    .log("Ignoring a topic policy event whose topic name is not valid");
            return false;
        }
        if (namespace.equals(topicName.getNamespaceObject())) {
            return true;
        }
        log.warn()
                .attr("namespace", namespace)
                .attr("topic", topicName)
                .log("Ignoring a topic policy event for a topic of another namespace");
        return false;
    }

    private void refreshTopicPoliciesCache(String key, @Nullable PulsarEvent value) {
        // delete policies
        if (value == null) {
            boolean isGlobalPolicy = key.startsWith(GLOBAL_POLICIES_MSG_KEY_PREFIX);
            TopicName topicName = TopicName.get(TopicPoliciesService.unwrapEventKey(key).getPartitionedTopicName());
            if (isGlobalPolicy) {
                globalPoliciesCache.remove(topicName);
            } else {
                policiesCache.remove(topicName);
            }
            return;
        }
        if (EventType.TOPIC_POLICY.equals(value.getEventType())) {
            TopicPoliciesEvent event = value.getTopicPoliciesEvent();
            TopicName topicName =
                    TopicName.get(event.getDomain(), event.getTenant(), event.getNamespace(), event.getTopic());
            switch (value.getActionType()) {
                case INSERT:
                    TopicPolicies old = event.getPolicies().isGlobalPolicies()
                            ? globalPoliciesCache.putIfAbsent(topicName, event.getPolicies())
                            : policiesCache.putIfAbsent(topicName, event.getPolicies());
                    if (old != null) {
                        log.warn()
                                .attr("topic", topicName)
                                .log("Policy insert failed, the topic: policy already exist");
                    }
                    break;
                case UPDATE:
                    if (event.getPolicies().isGlobalPolicies()) {
                        globalPoliciesCache.put(topicName, event.getPolicies());
                    } else {
                        policiesCache.put(topicName, event.getPolicies());
                    }
                    break;
                case DELETE:
                    // Since PR #11928, this branch is no longer needed.
                    // However, due to compatibility, it is temporarily retained here
                    // and can be deleted in the future. The tombstone that replaces the event is written by
                    // writeTombstoneForLegacyDeleteEvent, outside the lock this method runs under.
                    policiesCache.remove(topicName);
                    break;
                case NONE:
                    break;
                default:
                    log.warn().attr("actionType", value.getActionType()).log("Unknown event action type");
                    break;
            }
        }
    }

    /**
     * A DELETE event that still carries policies was written before PR #11928; compaction does not drop it, so a
     * tombstone is written for its key. Kept apart from {@link #refreshTopicPoliciesCache}, which runs inside
     * {@code policyCacheInitMap.compute} (see {@link #applyEventIfCurrent}) and must not write to the system topic.
     */
    private void writeTombstoneForLegacyDeleteEvent(@Nullable PulsarEvent value) {
        if (value == null || !EventType.TOPIC_POLICY.equals(value.getEventType())
                || value.getActionType() != ActionType.DELETE) {
            return;
        }
        TopicPoliciesEvent event = value.getTopicPoliciesEvent();
        TopicName topicName =
                TopicName.get(event.getDomain(), event.getTenant(), event.getNamespace(), event.getTopic());
        sendTopicPolicyEventInternal(topicName, ActionType.DELETE, null, event.getPolicies().isGlobalPolicies())
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to send delete topic policy event for");
                    }
                });
    }

    private boolean hasReplicateTo(Message<?> message) {
        if (message instanceof MessageImpl) {
            return ((MessageImpl<?>) message).hasReplicateTo()
                    ? (((MessageImpl<?>) message).getReplicateTo().size() == 1
                    ? !((MessageImpl<?>) message).getReplicateTo().contains(clusterName) : true)
                    : false;
        }
        if (message instanceof TopicMessageImpl) {
            return hasReplicateTo(((TopicMessageImpl<?>) message).getMessage());
        }
        return false;
    }

    private void createSystemTopicFactoryIfNeeded() throws PulsarServerException {
        try {
            getNamespaceEventsSystemTopicFactory();
        } catch (Exception e) {
            throw new PulsarServerException(e);
        }
    }

    @VisibleForTesting
    NamespaceEventsSystemTopicFactory getNamespaceEventsSystemTopicFactory() {
        try {
            return namespaceEventsSystemTopicFactoryLazyInitializer.get();
        } catch (Exception e) {
            log.error().exception(e).log("Create namespace event system topic factory error.");
            throw new RuntimeException(e);
        }
    }


    @VisibleForTesting
    public Map<NamespaceName, CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>> getReaderCaches() {
        return readerCaches;
    }

    @VisibleForTesting
    long getPoliciesCacheSize() {
        return policiesCache.size();
    }

    @VisibleForTesting
    boolean checkReaderIsCached(NamespaceName namespaceName) {
        return readerCaches.get(namespaceName) != null;
    }

    @VisibleForTesting
    public CompletableFuture<Void> getPoliciesCacheInit(NamespaceName namespaceName) {
        return policyCacheInitMap.get(namespaceName);
    }

    /**
     * The topic policy updates of {@code namespace} that are waiting for the reader to read their event back. A wait
     * counted here has taken its timeout already, so changing {@code topicPoliciesCacheInitTimeoutSeconds} afterwards
     * does not change how long it waits.
     */
    @VisibleForTesting
    int pendingReadBackWaits(NamespaceName namespace) {
        TopicPolicyMessageHandlerTracker tracker = topicPolicyMessageHandlerTrackers.get(namespace);
        return tracker == null ? 0 : tracker.pendingCount();
    }

    @Deprecated
    @Override
    public boolean registerListener(TopicName topicName, TopicPolicyListener listener) {
        listeners.compute(topicName, (k, topicListeners) -> {
            if (topicListeners == null) {
                topicListeners = new CopyOnWriteArrayList<>();
            }
            topicListeners.add(listener);
            return topicListeners;
        });
        return true;
    }

    @Override
    public void unregisterListener(TopicName topicName, TopicPolicyListener listener) {
        listeners.compute(topicName, (k, topicListeners) -> {
            if (topicListeners != null){
                topicListeners.remove(listener);
                if (topicListeners.isEmpty()) {
                    topicListeners = null;
                }
            }
            return topicListeners;
        });
    }

    @VisibleForTesting
    protected Map<TopicName, TopicPolicies> getPoliciesCache() {
        return policiesCache;
    }

    @VisibleForTesting
    protected Map<TopicName, List<TopicPolicyListener>> getListeners() {
        return listeners;
    }

    @VisibleForTesting
    protected AsyncLoadingCache<NamespaceName, SystemTopicClient.Writer<PulsarEvent>> getWriterCaches() {
        return writerCaches;
    }
    @Override
    public void close() throws Exception {
        if (closed.compareAndSet(false, true)) {
            writerCaches.synchronous().invalidateAll();
            readerCaches.values().forEach(future -> {
                try {
                    final var reader = future.getNow(null);
                    if (reader != null) {
                        reader.close();
                        log.info("Closed the reader for topic policies");
                    } else {
                        // Avoid blocking the thread that the reader is created
                        future.thenAccept(SystemTopicClient.Reader::closeAsync).whenComplete((__, e) -> {
                            if (e == null) {
                                log.info("Closed the reader for topic policies");
                            } else {
                                log.error().exception(e).log("Failed to close the reader for topic policies");
                            }
                        });
                    }
                } catch (Throwable ignored) {
                }
            });
            readerCaches.clear();
            // Release any topic loads still waiting on an in-progress policy cache initialization so they fail
            // fast instead of hanging until the awaited future is completed indirectly (issue #25294).
            policyCacheInitMap.forEach(this::failPendingPolicyCacheInit);
            policyCacheInitMap.clear();
        }
    }

    private static boolean isSelf(TopicName topicName) {
        final var localName = topicName.getLocalName();
        if (!topicName.isPartitioned()) {
            return localName.equals(SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME);
        }
        final var index = localName.lastIndexOf(TopicName.PARTITIONED_TOPIC_SUFFIX);
        return localName.substring(0, index).equals(SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME);
    }

    @VisibleForTesting
    public int getTopicPolicyUpdateSequencerSize() {
        return topicPolicyUpdateSequencer.size();
    }
}
