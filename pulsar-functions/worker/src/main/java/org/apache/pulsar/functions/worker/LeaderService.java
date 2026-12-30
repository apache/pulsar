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
package org.apache.pulsar.functions.worker;

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.common.util.PulsarExecutors;

@CustomLog
public class LeaderService implements AutoCloseable, ConsumerEventListener {
    private static final long serialVersionUID = 1L;

    private final String consumerName;
    private final FunctionAssignmentTailer functionAssignmentTailer;
    private final ErrorNotifier errorNotifier;
    private final SchedulerManager schedulerManager;
    private final FunctionRuntimeManager functionRuntimeManager;
    private final FunctionMetaDataManager functionMetaDataManager;
    private final MembershipManager membershipManager;
    private ConsumerImpl<byte[]> consumer;
    private final WorkerConfig workerConfig;
    private final PulsarClient pulsarClient;
    private volatile boolean isLeader = false;
    // The consumer event listener callbacks (becameActive/becameInactive) run the blocking
    // leader-election routines on this dedicated single-threaded executor so that the Pulsar client's
    // shared consumer-listener thread is not blocked. The single thread also preserves event ordering.
    private final ExecutorService executor =
            PulsarExecutors.newSingleThreadExecutor(new DefaultThreadFactory("function-worker-leader"), false);

    static final String COORDINATION_TOPIC_SUBSCRIPTION = "participants";

    static final String WORKER_IDENTIFIER = "id";
    static final String WORKER_HTTP_PORT = "workerPort";
    static final String WORKER_HTTPS_PORT = "workerPortTls";

    public LeaderService(WorkerService workerService,
                         PulsarClient pulsarClient,
                         FunctionAssignmentTailer functionAssignmentTailer,
                         SchedulerManager schedulerManager,
                         FunctionRuntimeManager functionRuntimeManager,
                         FunctionMetaDataManager functionMetaDataManager,
                         MembershipManager membershipManager,
                         ErrorNotifier errorNotifier) {
        this.workerConfig = workerService.getWorkerConfig();
        this.pulsarClient = pulsarClient;
        this.functionAssignmentTailer = functionAssignmentTailer;
        this.schedulerManager = schedulerManager;
        this.functionRuntimeManager = functionRuntimeManager;
        this.functionMetaDataManager = functionMetaDataManager;
        this.membershipManager = membershipManager;
        this.errorNotifier = errorNotifier;
        consumerName = String.format(
                "%s:%s:%d",
                workerConfig.getWorkerId(),
                workerConfig.getWorkerHostname(),
                workerConfig.getTlsEnabled() ? workerConfig.getWorkerPortTls() : workerConfig.getWorkerPort()
        );

    }

    public void start() throws PulsarClientException {
        start(false);
    }

    void start(boolean runAsStandalone) throws PulsarClientException {
        // the leaders service is using a `coordination` topic for leader election.
        // we don't produce any messages into this topic, we only use the `failover` subscription
        // to elect an active consumer as the leader worker. The leader worker will be responsible
        // for scheduling snapshots for FMT and doing task assignment.
        ConsumerBuilder<byte[]> builder = pulsarClient.newConsumer()
                .topic(workerConfig.getClusterCoordinationTopic())
                .subscriptionName(COORDINATION_TOPIC_SUBSCRIPTION)
                .subscriptionType(SubscriptionType.Failover)
                .consumerEventListener(this)
                .property(WORKER_IDENTIFIER, consumerName)
                .consumerName(consumerName);
        // Keep the three-part id for older workers and advertise the other listener separately.
        if (workerConfig.getWorkerPort() != null && workerConfig.getWorkerPortTls() != null) {
            if (workerConfig.getTlsEnabled()) {
                builder.property(WORKER_HTTP_PORT, workerConfig.getWorkerPort().toString());
            } else if (!runAsStandalone) {
                // Only the broker binds the configured HTTPS port independently of tlsEnabled.
                builder.property(WORKER_HTTPS_PORT, workerConfig.getWorkerPortTls().toString());
            }
        }
        consumer = (ConsumerImpl<byte[]>) builder.subscribe();
    }

    @Override
    public void becameActive(Consumer<?> consumer, int partitionId) {
        // Run the (blocking) become-leader routine on a dedicated executor so the consumer
        // event-listener thread, which is shared with the Pulsar client, is not blocked.
        executor.execute(() -> becameActiveInternal(consumer, partitionId));
    }

    private void becameActiveInternal(Consumer<?> consumer, int partitionId) {
        synchronized (this) {
            if (isLeader) {
                return;
            }
            log.info().attr("worker", consumerName).log("Worker became the leader.");
            try {

                // Wait for worker to be initialized.
                // We need to do this because LeaderService is started
                // before FunctionMetadataManager and FunctionRuntimeManager is done initializing
                functionMetaDataManager.getIsInitialized().get();
                functionRuntimeManager.getIsInitialized().get();

                // attempt to acquire exclusive publishers to both the metadata topic and assignments topic
                // we should keep trying to acquire exclusive producers as long as we are still the leader
                Supplier<Boolean> checkIsStillLeader = WorkerUtils.getIsStillLeaderSupplier(membershipManager,
                        workerConfig.getWorkerId());
                Producer<byte[]> scheduleManagerExclusiveProducer = null;
                Producer<byte[]> functionMetaDataManagerExclusiveProducer = null;
                try {
                    scheduleManagerExclusiveProducer = schedulerManager.acquireExclusiveWrite(checkIsStillLeader);
                    functionMetaDataManagerExclusiveProducer = functionMetaDataManager
                            .acquireExclusiveWrite(checkIsStillLeader);
                } catch (WorkerUtils.NotLeaderAnymore e) {
                    log.info().attr("worker", consumer)
                            .log("Worker is not leader anymore. Exiting becoming leader routine.");
                    if (scheduleManagerExclusiveProducer != null) {
                        scheduleManagerExclusiveProducer.close();
                    }
                    if (functionMetaDataManagerExclusiveProducer != null) {
                        functionMetaDataManagerExclusiveProducer.close();
                    }
                    return;
                }

                // make sure scheduler is initialized because this worker
                // is the leader and may need to start computing and writing assignments
                // also creates exclusive producer for assignment topic
                schedulerManager.initialize(scheduleManagerExclusiveProducer);

                // trigger read to the end of the topic and exit
                // Since the leader can just update its in memory assignments cache directly
                functionAssignmentTailer.triggerReadToTheEndAndExit().get();
                functionAssignmentTailer.close();

                // need to move function meta data manager into leader mode
                functionMetaDataManager.acquireLeadership(functionMetaDataManagerExclusiveProducer);

                isLeader = true;
            } catch (Throwable th) {
                log.error().exception(th)
                        .log("Encountered error when initializing to become leader");
                errorNotifier.triggerError(th);
            }
        }

        // Once we become leader we need to schedule
        schedulerManager.schedule();
    }

    @Override
    public void becameInactive(Consumer<?> consumer, int partitionId) {
        executor.execute(() -> becameInactiveInternal(consumer, partitionId));
    }

    private synchronized void becameInactiveInternal(Consumer<?> consumer, int partitionId) {
        if (isLeader) {
            log.info().attr("worker", consumerName).log("Worker lost the leadership.");
            isLeader = false;
            // when a worker has lost leadership it needs to start reading from the assignment topic again
            try {
                // stop scheduler manager since we are not the leader anymore
                // will block if a schedule invocation is in process
                schedulerManager.close();

                // starting reading from assignment topic from the last published message of the scheduler
                if (schedulerManager.getLastMessageProduced() == null) {
                    functionAssignmentTailer.start();
                } else {
                    functionAssignmentTailer.startFromMessage(schedulerManager.getLastMessageProduced());
                }
                functionMetaDataManager.giveupLeadership();
            } catch (Throwable th) {
                log.error().exception(th)
                        .log("Encountered error in routine when worker lost leadership");
                errorNotifier.triggerError(th);
            }
        }
    }

    public boolean isLeader() {
        return isLeader;
    }

    @VisibleForTesting
    void joinPendingEventTasks() throws InterruptedException, ExecutionException {
        executor.submit(() -> { }).get();
    }

    @Override
    public void close() throws PulsarClientException {
        if (consumer != null) {
            consumer.close();
        }
        executor.shutdown();
    }
}
