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
import io.github.merlimat.slog.Logger;
import io.opentelemetry.api.common.Attributes;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBusyException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.StringInterner;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;

public abstract class AbstractReplicator implements Replicator {

    private static final Logger LOG = Logger.get(AbstractReplicator.class);
    protected final Logger log;

    protected final BrokerService brokerService;
    protected final String localTopicName;
    protected final String localCluster;
    protected final String remoteTopicName;
    protected final String remoteCluster;
    protected final PulsarClientImpl replicationClient;
    protected final PulsarClientImpl client;
    protected final PulsarAdmin replicationAdmin;
    protected final PulsarAdmin admin;
    protected String replicatorId;
    @Getter
    protected final Topic localTopic;
    @VisibleForTesting
    @Getter
    protected volatile ProducerImpl producer;
    public static final String REPL_PRODUCER_NAME_DELIMITER = "-->";

    protected final int producerQueueSize;
    protected final ProducerBuilder<byte[]> producerBuilder;

    protected final Backoff backOff = Backoff.create();

    protected final String replicatorPrefix;

    protected static final AtomicReferenceFieldUpdater<AbstractReplicator, State> STATE_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(AbstractReplicator.class, State.class, "state");
    @VisibleForTesting
    protected volatile State state = State.Disconnected;

    private volatile Attributes attributes = null;
    private static final AtomicReferenceFieldUpdater<AbstractReplicator, Attributes> ATTRIBUTES_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(AbstractReplicator.class, Attributes.class, "attributes");

    protected volatile long latestPublishTime = System.currentTimeMillis();

    // The estimated time when the producer connection is successful, "0" means it will be connected immediately.
    protected volatile long estimatedTimeStampProducerConnected = 0;

    public enum State {
        /**
         * This enum has two mean meanings：
         *   Init: replicator is just created, has not been started now.
         *   Disconnected: the producer was closed after {@link PersistentTopic#checkGC} called {@link #disconnect}.
         */
        // The internal producer is disconnected.
        Disconnected,
        // Trying to create a new internal producer.
        Starting,
        // The internal producer has started, and tries copy data.
        Started,
        /**
         * The producer is closing after {@link PersistentTopic#checkGC} called {@link #disconnect}.
         */
        // The internal producer is trying to disconnect.
        Disconnecting,
        // The replicator is in terminating.
        Terminating,
        // The replicator is never used again. Pulsar will create a new Replicator when enable replication again.
        Terminated;
    }

    @SuppressWarnings("deprecation")
    public AbstractReplicator(String localCluster, Topic localTopic, String remoteCluster, String remoteTopicName,
                              String replicatorPrefix, BrokerService brokerService, PulsarClientImpl replicationClient,
                              PulsarAdmin replicationAdmin)
            throws PulsarServerException {
        this.brokerService = brokerService;
        this.localTopic = localTopic;
        this.localTopicName = localTopic.getName();
        this.replicatorPrefix = replicatorPrefix;
        this.localCluster = StringInterner.intern(localCluster);
        this.remoteTopicName = remoteTopicName;
        this.remoteCluster = StringInterner.intern(remoteCluster);
        this.replicationClient = replicationClient;
        this.replicationAdmin = replicationAdmin;
        this.client = (PulsarClientImpl) brokerService.pulsar().getClient();
        this.admin = brokerService.pulsar().getAdminClient();
        this.producer = null;
        this.producerQueueSize = brokerService.pulsar().getConfiguration().getReplicationProducerQueueSize();
        this.replicatorId = String.format("%s | %s",
                Objects.equals(localTopicName, remoteTopicName) ? localTopicName :
                        localTopicName + "-->" + remoteTopicName,
                Objects.equals(localCluster, remoteCluster) ? localCluster : localCluster + "-->" + remoteCluster
        );
        var logBuilder = LOG.with()
                .attr("topic", localTopicName)
                .attr("state", () -> state);
        if (!Objects.equals(localTopicName, remoteTopicName)) {
            logBuilder.attr("remoteTopic", remoteTopicName);
        }
        if (!Objects.equals(localCluster, remoteCluster)) {
            logBuilder.attr("localCluster", localCluster);
            logBuilder.attr("remoteCluster", remoteCluster);
        } else {
            logBuilder.attr("cluster", localCluster);
        }
        this.log = logBuilder.build();
        this.producerBuilder = replicationClient.newProducer(Schema.AUTO_PRODUCE_BYTES()) //
                .topic(remoteTopicName)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .enableBatching(false)
                .sendTimeout(0, TimeUnit.SECONDS) //
                .maxPendingMessages(producerQueueSize) //
                .producerName(getProducerName());
        STATE_UPDATER.set(this, State.Disconnected);
    }

    protected abstract String getProducerName();

    protected abstract void setProducerAndTriggerReadEntries(org.apache.pulsar.client.api.Producer<byte[]> producer);

    protected abstract Position getReplicatorReadPosition();

    public abstract long getNumberOfEntriesInBacklog();

    protected abstract void disableReplicatorRead();

    @Override
    public boolean isConnected() {
        var producer = this.producer;
        return producer != null && producer.isConnected();
    }

    public long getReplicationDelayMs() {
        var producer = this.producer;
        return producer == null ? 0 : producer.getDelayInMillis();
    }

    public String getRemoteCluster() {
        return remoteCluster;
    }

    protected CompletableFuture<Void> prepareCreateProducer() {
        return CompletableFuture.completedFuture(null);
    }

    protected void producerStartFailed(Throwable error, boolean preparingTopic) {
        // Subclasses may retain startup diagnostics across attempts.
    }

    protected void startProducer() {
        // Guarantee only one task call "producerBuilder.createAsync()".
        Pair<Boolean, State> setStartingRes = compareSetAndGetState(State.Disconnected, State.Starting);
        if (!setStartingRes.getLeft()) {
            if (setStartingRes.getRight() == State.Starting) {
                log.info("Skip the producer creation since other thread is starting");
            } else if (setStartingRes.getRight() == State.Started) {
                // Since the method "startProducer" will be called even if it is started, only print debug-level log.
                log.debug("Replicator was already running");
            } else if (setStartingRes.getRight() == State.Disconnecting) {
                log.debug("Rep.producer is closing, delay to retry (wait the producer close success)");
                delayStartProducerAfterDisconnected();
            } else {
                /** {@link State.Terminating}, {@link State.Terminated}. **/
                log.info("Skip the producer creation since the replicator is terminating");
            }
            return;
        }

        log.info("Starting replicator");

        // Force only replicate messages to a non-partitioned topic, to avoid auto-create a partitioned topic on
        // the remote cluster.
        // Capture synchronous preparation errors in the same retry path as asynchronous failures.
        var preparation = FutureUtil.supplySafely(this::prepareCreateProducer);
        preparation.thenCompose(ignore -> {
            ProducerBuilderImpl builderImpl = (ProducerBuilderImpl) producerBuilder;
            builderImpl.getConf().setNonPartitionedTopicExpected(true);
            builderImpl.getConf().setReplProducer(true);
            return producerBuilder.createAsync().thenAccept(producer -> {
                estimatedTimeStampProducerConnected = 0;
                setProducerAndTriggerReadEntries(producer);
            });
        }).exceptionally(ex -> {
            producerStartFailed(ex, preparation.isCompletedExceptionally());
            Pair<Boolean, State> setDisconnectedRes = compareSetAndGetState(State.Starting, State.Disconnected);
            if (setDisconnectedRes.getLeft()) {
                long waitTimeMs = backOff.next().toMillis();
                estimatedTimeStampProducerConnected = System.currentTimeMillis() + waitTimeMs;
                log.warn()
                        .exceptionMessage(ex)
                        .attr("waitTimeSec", waitTimeMs / 1000.0)
                        .log("Failed to create remote producer, retrying");
                // BackOff before retrying
                scheduleCheckTopicActiveAndStartProducer(waitTimeMs);
            } else {
                if (setDisconnectedRes.getRight() == State.Terminating
                        || setDisconnectedRes.getRight() == State.Terminated) {
                    log.info("Skip to create producer, because it has been terminated");
                } else {
                    /** {@link  State.Disconnected}, {@link  State.Starting}, {@link  State.Started} **/
                    // Since only one task can call "producerBuilder.createAsync()", this scenario is not expected.
                    // So print a warn log.
                    log.warn("Other thread will try to create the producer again, skipping current task");
                }
            }
            return null;
        });

    }

    /***
     * The producer is disconnecting, delay to start the producer.
     * If we start a producer immediately, we will get a conflict producer(same name producer) registered error.
     */
    protected void delayStartProducerAfterDisconnected() {
        long waitTimeMs = backOff.next().toMillis();
        log.debug()
                .attr("waitTimeSec", waitTimeMs / 1000.0)
                .log("Waiting for producer to close before attempting to reconnect");
        scheduleCheckTopicActiveAndStartProducer(waitTimeMs);
    }

    protected Replicator getCurrentReplicator() {
        return localTopic.getReplicators().get(remoteCluster);
    }

    protected void scheduleCheckTopicActiveAndStartProducer(final long waitTimeMs) {
        brokerService.executor().schedule(() -> {
            if (state == State.Terminating || state == State.Terminated) {
                log.info("Skip scheduled to start the producer since the replicator is terminating");
                return;
            }
            CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(localTopicName);
            if (topicFuture == null) {
                // Topic closed.
                log.info("Skip scheduled to start the producer since the topic was closed, triggering terminate");
                terminate();
                return;
            }
            topicFuture.thenAccept(optional -> {
                if (optional.isEmpty()) {
                    // Topic closed.
                    log.info("Skip scheduled to start the producer since the topic was closed, triggering terminate");
                    terminate();
                    return;
                }
                if (optional.get() != localTopic) {
                    // Topic closed and created a new one, current replicator is outdated.
                    log.info("Skip scheduled to start the producer since the topic was closed, triggering terminate");
                    terminate();
                    return;
                }
                if (getCurrentReplicator() != this) {
                    // Current replicator has been closed, and created a new one.
                    log.info("Skip scheduled to start the producer since a new replicator replaced the current one, "
                            + "triggering terminate");
                    terminate();
                    return;
                }
                startProducer();
            }).exceptionally(ex -> {
                log.error()
                        .exception(ex)
                        .log("Stop retry to create producer due to unknown error, triggering terminate");
                terminate();
                return null;
            });
        }, waitTimeMs, TimeUnit.MILLISECONDS);
    }

    protected CompletableFuture<Boolean> isLocalTopicActive() {
        CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(localTopicName);
        if (topicFuture == null){
            return CompletableFuture.completedFuture(false);
        }
        return topicFuture.thenApplyAsync(optional -> {
            if (optional.isEmpty()) {
                return false;
            }
            return optional.get() == localTopic;
        }, brokerService.executor());
    }

    /**
     * This method only be used by {@link PersistentTopic#checkGC} now.
     */
    protected CompletableFuture<Void> disconnect() {
        if (hasBacklog()) {
            CompletableFuture<Void> disconnectFuture = new CompletableFuture<>();
            disconnectFuture.completeExceptionally(new TopicBusyException("Cannot close a replicator with backlog"));
            log.debug("Replicator disconnect failed since topic has backlog");
            return disconnectFuture;
        }
        log.info()
                .attr("readPosition", getReplicatorReadPosition())
                .log("Disconnect replicator at position without backlog");
        return beforeDisconnect()
            .thenCompose(__ -> closeProducerAsync(true))
            .thenApply(__ -> {
                afterDisconnected();
                return null;
            });
    }

    /**
     * This method and {@link #afterDisconnected()} are used to solve the following race condition:
     * - Thread 1: calling disconnect.
     *             passed the check: no backlog.
     * - Thread 2: published a message, then the cursor.pendingRead completes.
     * - Thread 1: continue to disconnect.
     * - Thread 2: read entries from the cursor, and try to send messages, but the messages will be discarded because
     *             the producer is closed.
     * Issue: the pending reading's read position is not correct.
     */
    protected CompletableFuture<Void> beforeDisconnect() {
        return CompletableFuture.completedFuture(null);
    }

    protected void afterDisconnected() {}

    /**
     * This method only be used by {@link PersistentTopic#checkGC} now.
     */
    protected CompletableFuture<Void> closeProducerAsync(boolean closeTheStartingProducer) {
        return closeProducerAsync(closeTheStartingProducer, false);
    }

    /**
     * Close the current producer because it can no longer be used and start a new one after the backoff delay.
     */
    protected void restartProducer() {
        closeProducerAsync(true, true);
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Void> closeProducerAsync(boolean closeTheStartingProducer, boolean restartAfterClosed) {
        Pair<Boolean, State> setDisconnectingRes = compareSetAndGetState(State.Started, State.Disconnecting);
        if (!setDisconnectingRes.getLeft()) {
            if (setDisconnectingRes.getRight() == State.Starting) {
                if (closeTheStartingProducer) {
                    /**
                     * Delay retry(wait for the start producer task is finish).
                     * Note: If the producer always start fail, the start producer task will always retry until the
                     *   state changed to {@link State.Terminated}.
                     *   Nit: The better solution is creating a {@link CompletableFuture} to trace the in-progress
                     *     creation and call "inProgressCreationFuture.thenApply(closeProducer())".
                     */
                    long waitTimeMs = backOff.next().toMillis();
                    brokerService.executor().schedule(() -> closeProducerAsync(true, restartAfterClosed),
                            waitTimeMs, TimeUnit.MILLISECONDS);
                } else {
                    log.info("Skip current producer closing since the previous producer has been closed "
                            + "and a new one is starting");
                }
            } else if (setDisconnectingRes.getRight() == State.Disconnected
                    || setDisconnectingRes.getRight() == State.Disconnecting) {
                log.info("Skip current producer closing since other thread did closing");
            } else if (setDisconnectingRes.getRight() == State.Terminating
                    || setDisconnectingRes.getRight() == State.Terminated) {
                log.info("Skip current producer closing since other thread is doing termination");
            }
            log.info("Skip current termination since other thread is doing close producer or termination");
            return CompletableFuture.completedFuture(null);
        }

        // Close producer and update state.
        return doCloseProducerAsync(producer, () -> {
            long waitTimeMs = 0;
            if (restartAfterClosed) {
                waitTimeMs = backOff.next().toMillis();
                estimatedTimeStampProducerConnected = System.currentTimeMillis() + waitTimeMs;
            }
            Pair<Boolean, State> setDisconnectedRes = compareSetAndGetState(State.Disconnecting, State.Disconnected);
            if (setDisconnectedRes.getLeft()) {
                this.producer = null;
                if (restartAfterClosed) {
                    log.debug()
                            .attr("waitTimeSec", waitTimeMs / 1000.0)
                            .log("Restarting replication producer after the previous producer was closed");
                    scheduleCheckTopicActiveAndStartProducer(waitTimeMs);
                }
                return;
            }
            if (setDisconnectedRes.getRight() == State.Terminating
                    || setDisconnectedRes.getRight() == State.Terminated) {
                log.info("Skip setting state to terminated because it was already terminated");
            } else {
                // Since only one task can call "doCloseProducerAsync(producer, action)", this scenario is not expected.
                // So print a warn log.
                log.warn("Other task has changed the state to terminated, skipping current task");
            }
        });
    }

    protected CompletableFuture<Void> doCloseProducerAsync(Producer<byte[]> producer, Runnable actionAfterClosed) {
        CompletableFuture<Void> future =
                producer == null ? CompletableFuture.completedFuture(null) : producer.closeAsync();
        return future.thenRun(() -> {
            actionAfterClosed.run();
        }).exceptionally(ex -> {
            long waitTimeMs = backOff.next().toMillis();
            log.warn()
                    .exceptionMessage(ex)
                    .attr("waitTimeSec", waitTimeMs / 1000.0)
                    .log("Exception occurred while trying to close the producer, retrying");
            // BackOff before retrying
            brokerService.executor().schedule(() -> doCloseProducerAsync(producer, actionAfterClosed),
                    waitTimeMs, TimeUnit.MILLISECONDS);
            return null;
        });
    }

    protected abstract void beforeTerminate();

    @SuppressWarnings("unchecked")
    public CompletableFuture<Void> terminate() {
        if (!tryChangeStatusToTerminating()) {
            log.info("Skip current termination since other thread is doing termination");
            return CompletableFuture.completedFuture(null);
        }
        beforeTerminate();
        return doCloseProducerAsync(producer, () -> {
            STATE_UPDATER.set(this, State.Terminated);
            this.producer = null;
            // set the cursor as inactive.
            disableReplicatorRead();
            // release resources.
            doReleaseResources();
        });
    }

    protected void doReleaseResources() {}

    protected boolean tryChangeStatusToTerminating() {
        if (STATE_UPDATER.compareAndSet(this, State.Starting, State.Terminating)){
            return true;
        }
        if (STATE_UPDATER.compareAndSet(this, State.Started, State.Terminating)){
            return true;
        }
        if (STATE_UPDATER.compareAndSet(this, State.Disconnecting, State.Terminating)){
            return true;
        }
        if (STATE_UPDATER.compareAndSet(this, State.Disconnected, State.Terminating)) {
            return true;
        }
        return false;
    }

    public CompletableFuture<Void> remove() {
        // No-op
        return CompletableFuture.completedFuture(null);
    }

    protected boolean isWritable() {
        ProducerImpl producer = this.producer;
        return producer != null && producer.isWritable();
    }

    /**
     * Extract the remote cluster name from a replicator cursor/subscription name, which is the inverse of
     * {@link #getReplicatorName(String, String)}: the name is {@code <replicatorPrefix>.<remoteCluster>}.
     *
     * <p>The known prefix is stripped instead of splitting the name on {@code '.'} and taking the last
     * segment: cluster names are allowed to contain dots (see
     * {@link org.apache.pulsar.common.naming.NamedEntity#NAMED_ENTITY_PATTERN}), and splitting returns only
     * the part after the last dot for those — so a cluster named {@code us-east.prod} resolved to
     * {@code prod}.
     *
     * <p>This is also the authoritative test of whether a name belongs to a replicator: an empty result
     * means the name is an ordinary subscription, so callers need no separate prefix check. The prefix must
     * be followed by the {@code '.'} separator, so a subscription such as {@code pulsar.replication-state}
     * is not mistaken for a replicator of the {@code pulsar.repl} prefix.
     *
     * @param replicatorPrefix      the configured replicator prefix (e.g. {@code pulsar.repl})
     * @param replicatorCursorName  the replicator cursor / subscription name
     * @return the remote cluster name, or empty when the name does not carry the prefix and separator
     */
    public static Optional<String> getRemoteCluster(String replicatorPrefix, String replicatorCursorName) {
        String prefix = replicatorPrefix + ".";
        return replicatorCursorName.startsWith(prefix)
                ? Optional.of(replicatorCursorName.substring(prefix.length()))
                : Optional.empty();
    }

    public static String getReplicatorName(String replicatorPrefix, String cluster) {
        return StringInterner.intern(replicatorPrefix + "." + cluster);
    }

    /**
     * Returns whether a subscription/cursor name is a replicator cursor for the given prefix.
     * <p>
     * A replicator cursor is the configured prefix followed by a separator: {@code '.'} for a regular
     * replicator ({@code <prefix>.<remoteCluster>}, see {@link #getReplicatorName(String, String)}) or
     * {@code '-'} for a shadow replicator (see
     * {@code ShadowReplicator#getShadowReplicatorName(String, String)}). Without the separator an ordinary
     * subscription such as {@code pulsar.replication-state} is not a replicator cursor and must not be reserved.
     */
    public static boolean isReplicatorCursor(String replicatorPrefix, String name) {
        return name.startsWith(replicatorPrefix + ".") || name.startsWith(replicatorPrefix + "-");
    }

    /**
     * Replication can't be started on root-partitioned-topic to avoid producer startup conflict.
     *
     * <pre>
     * eg:
     * if topic : persistent://prop/ns/my-topic is a partitioned topic with 2 partitions then
     * broker explicitly creates replicator producer for: "my-topic-partition-1" and "my-topic-partition-2".
     *
     * However, if broker tries to start producer with root topic "my-topic" then client-lib internally
     * creates individual producers for "my-topic-partition-1" and "my-topic-partition-2" which creates
     * conflict with existing
     * replicator producers.
     * </pre>
     *
     * Therefore, replicator can't be started on root-partition topic which can internally create multiple partitioned
     * producers.
     *
     * @param topic
     * @param brokerService
     */
    public static CompletableFuture<Void> validatePartitionedTopicAsync(String topic, BrokerService brokerService) {
        TopicName topicName = TopicName.get(topic);
        return brokerService.pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
            .partitionedTopicExistsAsync(topicName).thenCompose(isPartitionedTopic -> {
                if (isPartitionedTopic) {
                    String s = topicName
                            + " is a partitioned-topic and replication can't be started for partitioned-producer ";
                    LOG.error(s);
                    return FutureUtil.failedFuture(new NamingException(s));
                }
                return CompletableFuture.completedFuture(null);
            });
    }
    public State getState() {
        return state;
    }

    protected ImmutablePair<Boolean, State> compareSetAndGetState(State expect, State update) {
        State original1 = state;
        if (STATE_UPDATER.compareAndSet(this, expect, update)) {
            return ImmutablePair.of(true, expect);
        }
        State original2 = state;
        // Maybe the value changed more than once even if "original1 == original2", but the probability is very small,
        // so let's ignore this case for prevent using a lock.
        if (original1 == original2) {
            return ImmutablePair.of(false, original1);
        }
        return compareSetAndGetState(expect, update);
    }

    public boolean isTerminated() {
        return state == State.Terminating || state == State.Terminated;
    }

    public Attributes getAttributes() {
        if (attributes != null) {
            return attributes;
        }
        return ATTRIBUTES_UPDATER.updateAndGet(this, old -> {
            if (old != null) {
                return old;
            }
            var topicName = TopicName.get(getLocalTopic().getName());
            var builder = Attributes.builder()
                    .put(OpenTelemetryAttributes.PULSAR_DOMAIN, topicName.getDomain().toString())
                    .put(OpenTelemetryAttributes.PULSAR_TENANT, topicName.getTenant())
                    .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, topicName.getNamespace())
                    .put(OpenTelemetryAttributes.PULSAR_TOPIC, topicName.getPartitionedTopicName());
            if (topicName.isPartitioned()) {
                builder.put(OpenTelemetryAttributes.PULSAR_PARTITION_INDEX, topicName.getPartitionIndex());
            }
            builder.put(OpenTelemetryAttributes.PULSAR_REPLICATION_REMOTE_CLUSTER_NAME, getRemoteCluster());
            return builder.build();
        });
    }
}
