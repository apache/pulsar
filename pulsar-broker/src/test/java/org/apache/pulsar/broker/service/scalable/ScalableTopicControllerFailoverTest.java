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
package org.apache.pulsar.broker.service.scalable;

import static org.apache.pulsar.broker.service.scalable.PrometheusSamples.getSampleValue;
import static org.apache.pulsar.broker.service.scalable.TransportCnxMocks.openCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata.PendingLayoutTransition;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.ZooDefs;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Controller-lock failover between brokers: the {@link ScalableTopicController} must follow its leader
 * election when the election changes state by itself, after the initial election. Runs on a real
 * ZooKeeper server so that every broker has its own metadata session, as the controller lock is an
 * ephemeral node owned by the leader's session.
 */
public class ScalableTopicControllerFailoverTest {

    private static final int SEGMENTS = 2;

    private TestZKServer zks;
    private TopicName topic;
    private Broker broker1;
    private Broker broker2;

    @BeforeClass(alwaysRun = true)
    public void startZooKeeper() throws Exception {
        zks = new TestZKServer();
    }

    @AfterClass(alwaysRun = true)
    public void stopZooKeeper() throws Exception {
        if (zks != null) {
            zks.close();
        }
    }

    @BeforeMethod(alwaysRun = true)
    public void setUp() throws Exception {
        topic = TopicName.get("topic://tenant/ns/topic-" + UUID.randomUUID().toString().substring(0, 8));
        broker1 = new Broker("broker-1");
        broker2 = new Broker("broker-2");
        broker1.resources.createScalableTopicAsync(topic,
                ScalableTopicController.createInitialMetadata(SEGMENTS, 4, Map.of())).get();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (broker1 != null) {
            broker1.close();
        }
        if (broker2 != null) {
            broker2.close();
        }
    }

    @Test
    public void testFollowerRefusesARegistrationAsNotTheLeader() throws Exception {
        broker1.newController().initialize().get();
        ScalableTopicController follower = broker2.newController();
        follower.initialize().get();

        assertThatThrownBy(() -> follower.registerConsumer("sub", "consumer-1", 1L, ScalableConsumerType.STREAM,
                mock(TransportCnx.class))).isInstanceOf(NotControllerLeaderException.class);
    }

    /**
     * The leader goes away, as when its broker shuts down or crashes, and the controller lock is released:
     * the election of the follower takes the lock over by itself. The follower must then serve as the
     * leader, from the layout and the consumer sessions the previous leader left behind.
     */
    @Test
    public void testFollowerServesAsLeaderAfterTakingTheLockOver() throws Exception {
        ScalableTopicController leader = broker1.newController();
        leader.initialize().get();
        leader.registerConsumer("sub", "consumer-1", 1L, ScalableConsumerType.STREAM,
                openCnx()).get();
        ScalableTopicController follower = broker2.newController();
        follower.initialize().get();
        assertThat(follower.isLeader()).as("broker 2, following broker 1").isFalse();
        assertThat(leader.consumerStats()).isEqualTo(new SubscriptionCoordinator.ConsumerStats(1, 0, 0, 0));
        assertThat(follower.consumerStats()).isEqualTo(SubscriptionCoordinator.ConsumerStats.EMPTY);
        // The layout changes after the follower loaded it.
        leader.splitSegment(1).get();

        leader.close().get();

        Awaitility.await().untilAsserted(() -> assertThat(follower.isLeader())
                .as("broker 2, whose election took the controller lock over").isTrue());
        assertThat(leader.consumerStats()).isEqualTo(SubscriptionCoordinator.ConsumerStats.EMPTY);
        assertThat(follower.consumerStats()).isEqualTo(new SubscriptionCoordinator.ConsumerStats(0, 0, 1, 0));
        assertThat(follower.getLayout().get().getAllSegments())
                .as("segments of the layout the new leader serves")
                .hasSize(SEGMENTS + 2);
        // consumer-1 is restored from its persisted session: it keeps one of the two segments it can be
        // assigned until the sealed segment drains, and consumer-2 gets the other one.
        ConsumerAssignment assignment = follower.registerConsumer("sub", "consumer-2", 2L,
                ScalableConsumerType.STREAM, openCnx()).get();
        assertThat(assignment.assignedSegments())
                .as("segments assigned to consumer-2 next to the restored consumer-1")
                .hasSize(1);
    }

    /**
     * The leader loses the controller lock to another broker without releasing it, as when its metadata
     * session expires and the other broker takes the lock over before it reconnects: its election then
     * follows the new leader, and it must stop serving as the leader.
     */
    @Test
    public void testLeaderStopsServingWhenAnotherBrokerTakesTheLockOver() throws Exception {
        ScalableTopicController first = broker1.newController();
        first.initialize().get();
        ScalableTopicController second = broker2.newController();
        second.initialize().get();
        assertThat(first.isLeader()).as("broker 1, elected first").isTrue();

        broker2.takeOverControllerLock();

        Awaitility.await().untilAsserted(() -> {
            assertThat(second.isLeader()).as("broker 2, now holding the controller lock").isTrue();
            assertThat(first.isLeader()).as("broker 1, which lost the controller lock").isFalse();
        });
        assertThatThrownBy(() -> first.registerConsumer("sub", "consumer-1", 1L,
                ScalableConsumerType.STREAM, openCnx()))
                .hasMessageContaining("not the leader");
    }

    @DataProvider
    public Object[][] takeoverInterruptions() {
        return new Object[][]{
                {"close", false}, {"close", true},
                {"leadership_loss", false}, {"leadership_loss", true},
                {"superseded", false}, {"superseded", true}
        };
    }

    @Test(dataProvider = "takeoverInterruptions", timeOut = 30_000)
    public void testInterruptedTakeoverIsNotFailure(String interruption, boolean restoreFails) throws Exception {
        ScalableTopicResources heldResources = spy(broker1.resources);
        CompletableFuture<List<String>> restore = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        AtomicInteger restores = new AtomicInteger();
        doAnswer(invocation -> {
            if (restores.getAndIncrement() == 0) {
                entered.complete(null);
                return restore;
            }
            return CompletableFuture.completedFuture(List.of());
        }).when(heldResources).listSubscriptionsAsync(topic);
        ScalableTopicController first = new ScalableTopicController(topic, heldResources,
                broker1.brokerService, broker1.coordinationService);
        broker1.controllers.add(first);
        PrometheusRegistry registry = new PrometheusRegistry();
        var reader = InMemoryMetricReader.create();
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build();
             var metrics = new ScalableTopicControllerMetrics(sdk.get("interrupted-takeover"), "test-cluster",
                     first::metricCounts, registry)) {
            first.setMetrics(metrics);
            CompletableFuture<Void> initialization = first.initialize();
            entered.get(5, TimeUnit.SECONDS);
            assertThat(first.isLeader()).as("the old attempt has not started serving").isFalse();
            if ("close".equals(interruption)) {
                first.close().get(5, TimeUnit.SECONDS);
            } else {
                ScalableTopicController second = broker2.newController();
                second.initialize().get(5, TimeUnit.SECONDS);
                broker2.takeOverControllerLock();
                Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> second.isLeader()
                        && first.getLeaderState() == LeaderElectionState.Following);
                if ("superseded".equals(interruption)) {
                    broker1.takeOverControllerLock();
                    Awaitility.await().atMost(Duration.ofSeconds(5))
                            .until(() -> first.isLeader() && !second.isLeader());
                    // The controller is the leader before it records the takeover: wait for the takeover
                    // itself, which completes after that.
                    first.takeOverInProgress().get(5, TimeUnit.SECONDS);
                }
            }
            if (restoreFails) {
                restore.completeExceptionally(new IllegalStateException("obsolete restoration failed"));
            } else {
                restore.complete(List.of());
            }
            // An obsolete initialization may finish normally or exceptionally; neither is a takeover failure.
            initialization.handle((__, ex) -> null).get(5, TimeUnit.SECONDS);
            assertThat(getSampleValue(registry,
                    "pulsar_scalable_topic_controller_takeover_duration_seconds_count",
                    new String[]{"cluster", "operation_status"}, new String[]{"test-cluster", "failure"})).isNull();
            Collection<MetricData> collected = reader.collectAllMetrics();
            if ("superseded".equals(interruption)) {
                assertThat(scalableMetric(collected, "controller.takeover.duration").getHistogramData().getPoints())
                        .singleElement().satisfies(point -> {
                            assertThat(point.getCount()).isEqualTo(1);
                            assertThat(point.getAttributes()).isEqualTo(Attributes.builder()
                                    .put("pulsar.scalable_topic.operation.status", "success").build());
                        });
                assertThat(getSampleValue(registry,
                        "pulsar_scalable_topic_controller_takeover_duration_seconds_count",
                        new String[]{"cluster", "operation_status"}, new String[]{"test-cluster", "success"}))
                        .isEqualTo(1);
            } else {
                assertThat(collected).noneSatisfy(metric -> assertThat(metric.getName())
                        .isEqualTo("pulsar.broker.scalable_topic.controller.takeover.duration"));
                assertThat(getSampleValue(registry,
                        "pulsar_scalable_topic_controller_takeover_duration_seconds_count",
                        new String[]{"cluster", "operation_status"}, new String[]{"test-cluster", "success"}))
                        .isNull();
            }
        } finally {
            restore.completeExceptionally(new IllegalStateException("release held restoration during cleanup"));
        }
    }

    @DataProvider
    public Object[][] layoutOperationOutcomes() {
        return new Object[][]{
                {"split", false}, {"split", true},
                {"merge", false}, {"merge", true},
                {"rebucket", false}, {"rebucket", true}
        };
    }

    @Test(dataProvider = "layoutOperationOutcomes", timeOut = 30_000)
    public void testLayoutOutcomeRetainedAfterLeadershipLoss(String operation, boolean succeeds) throws Exception {
        ScalableTopicResources heldResources = spy(broker1.resources);
        CompletableFuture<Void> updateRequested = new CompletableFuture<>();
        CompletableFuture<Void> resumeCommit = new CompletableFuture<>();
        doAnswer(invocation -> {
            PendingLayoutTransition plan = invocation.getArgument(1);
            long sealedAtMs = invocation.getArgument(2);
            BooleanSupplier currentTerm = invocation.getArgument(3);
            // A successful write is already durable before leadership is lost; only its
            // acknowledgement is delayed. An uncommitted old term must never write later.
            CompletableFuture<Void> commit = succeeds
                    ? broker1.resources.commitLayoutTransitionAsync(topic, plan, sealedAtMs, currentTerm)
                    : CompletableFuture.completedFuture(null);
            return commit.thenCompose(__ -> {
                updateRequested.complete(null);
                return resumeCommit;
            });
        }).when(heldResources).commitLayoutTransitionAsync(eq(topic), any(), anyLong(), any());

        ScalableTopicController first = new ScalableTopicController(topic, heldResources,
                broker1.brokerService, broker1.coordinationService);
        broker1.controllers.add(first);
        ScalableTopicController second = broker2.newController();
        PrometheusRegistry registry = new PrometheusRegistry();
        var reader = InMemoryMetricReader.create();
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build();
             var metrics = new ScalableTopicControllerMetrics(sdk.get("deposed-controller"), "test-cluster",
                     first::metricCounts, registry)) {
            first.setMetrics(metrics);
            first.initialize().get(5, TimeUnit.SECONDS);
            second.initialize().get(5, TimeUnit.SECONDS);
            CompletableFuture<SegmentLayout> pending = startLayoutOperation(first, operation);
            updateRequested.get(5, TimeUnit.SECONDS);
            assertThat(pending).as("the layout commit is still pending after sealing").isNotDone();

            broker2.takeOverControllerLock();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> second.isLeader() && !first.isLeader());
            ScalableTopicControllerMetrics.Counts newLeaderCounts = second.metricCounts();
            assertThat(newLeaderCounts.controllers()).isEqualTo(1);
            assertThat(first.metricCounts()).isEqualTo(new ScalableTopicControllerMetrics.Counts(0, 0, 0));

            if (succeeds) {
                resumeCommit.complete(null);
                pending.get(5, TimeUnit.SECONDS);
            } else {
                IllegalStateException failure = new IllegalStateException("layout commit failed after leadership loss");
                resumeCommit.completeExceptionally(failure);
                assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS)).hasCause(failure);
            }
            // Requests rejected before starting as leader must not add another outcome.
            assertThatThrownBy(() -> startLayoutOperation(first, operation).get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(IllegalStateException.class);

            String status = succeeds ? "success" : "partial";
            assertThat(getSampleValue(registry, "pulsar_scalable_topic_layout_operation_total",
                    new String[]{"cluster", "operation", "operation_trigger", "operation_status"},
                    new String[]{"test-cluster", operation, "manual", status})).isEqualTo(1);
            Collection<MetricData> collected = reader.collectAllMetrics();
            assertThat(scalableMetric(collected, "layout.operation.count").getLongSumData().getPoints())
                    .singleElement().satisfies(point -> {
                        assertThat(point.getValue()).isEqualTo(1);
                        assertThat(point.getAttributes()).isEqualTo(Attributes.builder()
                                .put("pulsar.scalable_topic.operation", operation)
                                .put("pulsar.scalable_topic.operation.trigger", "manual")
                                .put("pulsar.scalable_topic.operation.status", status).build());
                    });
            assertThat(scalableMetric(collected, "layout.operation.duration").getHistogramData().getPoints())
                    .singleElement().satisfies(point -> {
                        assertThat(point.getCount()).isEqualTo(1);
                        assertThat(point.getAttributes()).isEqualTo(Attributes.builder()
                                .put("pulsar.scalable_topic.operation", operation)
                                .put("pulsar.scalable_topic.operation.status", status).build());
                        assertThat(getSampleValue(registry,
                                "pulsar_scalable_topic_layout_operation_duration_seconds_count",
                                new String[]{"cluster", "operation", "operation_status"},
                                new String[]{"test-cluster", operation, status})).isEqualTo(point.getCount());
                    });
            if (succeeds) {
                assertThat(scalableMetric(collected, "layout.seal.duration").getHistogramData().getPoints())
                        .singleElement().satisfies(point -> {
                            assertThat(point.getCount()).isEqualTo(1);
                            assertThat(point.getAttributes()).isEqualTo(Attributes.builder()
                                    .put("pulsar.scalable_topic.operation", operation).build());
                            assertThat(getSampleValue(registry,
                                    "pulsar_scalable_topic_layout_seal_duration_seconds_count",
                                    new String[]{"cluster", "operation"}, new String[]{"test-cluster", operation}))
                                    .isEqualTo(1);
                        });
            } else {
                assertThat(collected).noneSatisfy(metric -> assertThat(metric.getName())
                        .isEqualTo("pulsar.broker.scalable_topic.layout.seal.duration"));
                assertThat(getSampleValue(registry, "pulsar_scalable_topic_layout_seal_duration_seconds_count",
                        new String[]{"cluster", "operation"}, new String[]{"test-cluster", operation})).isNull();
            }
            assertThat(getSampleValue(registry, "pulsar_scalable_topic_controller_count",
                    new String[]{"cluster"}, new String[]{"test-cluster"})).isZero();
            assertThat(scalableMetric(collected, "controller.count").getLongSumData().getPoints())
                    .singleElement().satisfies(point -> assertThat(point.getValue()).isZero());
            assertThat(first.metricCounts()).isEqualTo(new ScalableTopicControllerMetrics.Counts(0, 0, 0));
            assertThat(second.metricCounts()).isEqualTo(newLeaderCounts);
        } finally {
            resumeCommit.completeExceptionally(new IllegalStateException("release held update during cleanup"));
        }
    }

    private static CompletableFuture<SegmentLayout> startLayoutOperation(ScalableTopicController controller,
                                                                       String operation) {
        return switch (operation) {
            case "split" -> controller.splitSegment(0);
            case "merge" -> controller.mergeSegments(0, 1);
            case "rebucket" -> controller.rebucketSegment(0, 4);
            default -> throw new IllegalArgumentException(operation);
        };
    }

    private static MetricData scalableMetric(Collection<MetricData> metrics, String name) {
        return metrics.stream().filter(metric -> metric.getName().equals("pulsar.broker.scalable_topic." + name))
                .findFirst().orElseThrow();
    }

    /**
     * A leader deposed by its election closes the election, as a follower does once elected: the
     * election would otherwise take the lock back by itself once the new leader releases it, and for
     * a topic being deleted, re-create the lock under the record the delete is about to remove.
     */
    @Test
    public void testDeposedLeaderLeavesTheLockOfATopicBeingDeleted() throws Exception {
        ScalableTopicController first = broker1.newController();
        first.initialize().get();
        ScalableTopicController second = broker2.newController();
        second.initialize().get();
        broker2.takeOverControllerLock();
        Awaitility.await().until(() -> second.isLeader()
                && first.getLeaderBrokerId().get().equals(Optional.of(broker2.brokerId)));

        String lockPath = broker1.resources.controllerLockPath(topic);
        List<NotificationType> lockEvents = new CopyOnWriteArrayList<>();
        broker1.store.registerCancellableListener(notification -> {
            if (notification.getPath().equals(lockPath)) {
                lockEvents.add(notification.getType());
            }
        });
        broker1.resources.markScalableTopicDeletedAsync(topic).get();
        second.close().get();

        Awaitility.await().until(() -> lockEvents.contains(NotificationType.Deleted));
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .until(() -> !lockEvents.contains(NotificationType.Created));
    }

    /**
     * A controller created again for a topic on a broker that released an earlier one, as when the earlier one
     * failed to initialize, must follow its own leader election, not the released controller's.
     */
    @Test
    public void testRecreatedControllerServesAsLeaderAfterTakingTheLockOver() throws Exception {
        ScalableTopicController released = broker1.newController();
        released.initialize().get();
        released.close().get();
        ScalableTopicController leader = broker2.newController();
        leader.initialize().get();
        ScalableTopicController recreated = broker1.newController();
        recreated.initialize().get();
        assertThat(recreated.isLeader()).as("broker 1, following broker 2").isFalse();

        leader.close().get();

        Awaitility.await().untilAsserted(() -> assertThat(recreated.isLeader())
                .as("broker 1, whose election took the controller lock over").isTrue());
    }

    /**
     * Nothing else tells the consumers connected to a leader that loses the lock to move: it makes
     * them subscribe again, and the new leader gives them their session back and pushes them the
     * layout changes it makes.
     */
    @Test
    public void testConsumersOfADeposedLeaderSubscribeAgainWithTheNewOne() throws Exception {
        ScalableTopicController first = broker1.newController();
        first.initialize().get();
        TransportCnx cnx1 = openCnx();
        first.registerConsumer("sub", "consumer-1", 1L, ScalableConsumerType.STREAM, cnx1).get();
        ScalableTopicController second = broker2.newController();
        second.initialize().get();

        broker2.takeOverControllerLock();

        Awaitility.await().untilAsserted(() -> verify(cnx1).closeScalableConsumerSession(1L));
        Awaitility.await().until(second::isLeader);
        TransportCnx cnx2 = openCnx();
        ConsumerAssignment assignment = second.registerConsumer("sub", "consumer-1", 2L,
                ScalableConsumerType.STREAM, cnx2).get();
        assertThat(assignment.assignedSegments()).as("segments assigned to consumer-1").hasSize(SEGMENTS);
        assertThat(broker2.resources.listConsumersAsync(topic, "sub").get())
                .as("registered consumers").containsExactly("consumer-1");
        second.splitSegment(0).get();
        verify(cnx2, atLeastOnce()).sendScalableConsumerAssignment(eq(2L),
                argThat(update -> update.getLayoutEpoch() == 1));
    }

    /**
     * A leader that loses the lock and gets it back made its connected consumers subscribe again
     * meanwhile: they get their sessions back from it.
     */
    @Test
    public void testConsumersSubscribeAgainAfterALeadershipBlip() throws Exception {
        ScalableTopicController controller = broker1.newController();
        controller.initialize().get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("sub", "consumer-1", 1L, ScalableConsumerType.STREAM, cnx).get();
        ScalableTopicController other = broker2.newController();
        other.initialize().get();

        broker2.takeOverControllerLock();
        Awaitility.await().until(() -> !controller.isLeader());
        broker1.takeOverControllerLock();
        Awaitility.await().until(controller::isLeader);

        verify(cnx).closeScalableConsumerSession(1L);
        ConsumerAssignment assignment = controller.registerConsumer("sub", "consumer-1", 2L,
                ScalableConsumerType.STREAM, openCnx()).get();
        assertThat(assignment.assignedSegments()).as("segments assigned to consumer-1").hasSize(SEGMENTS);
        assertThat(broker1.resources.listConsumersAsync(topic, "sub").get())
                .as("registered consumers").containsExactly("consumer-1");
    }

    @Test(timeOut = 30_000)
    public void testOldAutoEvaluationCannotBlockOrClearTheReacquiredTerm() throws Exception {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicAutoScaleEnabled(false);
        config.setScalableTopicAutoScaleIntervalSeconds(3600);
        PulsarService pulsar = broker1.brokerService.getPulsar();
        when(pulsar.getConfig()).thenReturn(config);
        NamespaceResources namespaceResources = mock(NamespaceResources.class);
        when(broker1.pulsarResources.getNamespaceResources()).thenReturn(namespaceResources);
        when(namespaceResources.getPoliciesAsync(any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        ScalableTopicResources heldResources = spy(broker1.resources);
        BlockingQueue<CompletableFuture<Optional<ScalableTopicMetadata>>> requested = new LinkedBlockingQueue<>();
        List<CompletableFuture<Optional<ScalableTopicMetadata>>> reads = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            CompletableFuture<Optional<ScalableTopicMetadata>> read = new CompletableFuture<>();
            reads.add(read);
            requested.add(read);
            return read;
        }).when(heldResources).getScalableTopicMetadataAsync(topic);
        ScalableTopicController controller = new ScalableTopicController(topic, heldResources,
                broker1.brokerService, broker1.coordinationService);
        broker1.controllers.add(controller);
        try {
            controller.initialize().get(5, TimeUnit.SECONDS);
            broker2.newController().initialize().get(5, TimeUnit.SECONDS);
            Optional<ScalableTopicMetadata> metadata = broker1.resources.getScalableTopicMetadataAsync(topic, true)
                    .get(5, TimeUnit.SECONDS);
            CompletableFuture<Void> oldEvaluation = controller.evaluateAutoScaleForTest();
            CompletableFuture<Optional<ScalableTopicMetadata>> oldRead = requested.poll(5, TimeUnit.SECONDS);
            assertThat(oldRead).as("the first term's auto policy read is held").isNotNull();
            assertThat(controller.isAutoScaleEvaluationInFlight()).isTrue();

            broker2.takeOverControllerLock();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> !controller.isLeader());
            broker1.takeOverControllerLock();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(controller::isLeader);

            CompletableFuture<Void> currentEvaluation = controller.evaluateAutoScaleForTest();
            CompletableFuture<Optional<ScalableTopicMetadata>> currentRead = requested.poll(5, TimeUnit.SECONDS);
            assertThat(currentRead).as("the new term evaluates before the old future resolves").isNotNull();
            assertThat(currentEvaluation).isNotDone();
            oldRead.complete(metadata);
            oldEvaluation.get(5, TimeUnit.SECONDS);
            assertThat(controller.isAutoScaleEvaluationInFlight())
                    .as("the old completion must not clear the new term's in-flight flag").isTrue();
            assertThat(currentEvaluation).isNotDone();

            currentRead.complete(metadata);
            currentEvaluation.get(5, TimeUnit.SECONDS);
            assertThat(controller.isAutoScaleEvaluationInFlight()).isFalse();
            assertThat(requested).as("the old term must not request a coalesced evaluation in the new term").isEmpty();
        } finally {
            reads.forEach(read -> read.completeExceptionally(new IllegalStateException("release held policy read")));
        }
    }

    /**
     * A released controller's leader election takes no part in elections, not even when the
     * metadata session reconnects: the controller created again on the broker leads.
     */
    @Test
    public void testReleasedControllerTakesNoPartAfterReconnect() throws Exception {
        ScalableTopicController released = broker1.newController();
        released.initialize().get();
        released.close().get();
        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        broker1.store.registerCancellableSessionListener(sessionEvents::add);

        zks.stop();
        zks.start();

        Awaitility.await().until(() -> sessionEvents.contains(SessionEvent.Reconnected));
        String lockPath = broker1.resources.controllerLockPath(topic);
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .until(() -> !broker1.store.exists(lockPath).get());
        ScalableTopicController recreated = broker1.newController();
        recreated.initialize().get();
        assertThat(recreated.isLeader()).as("the controller created again on broker 1").isTrue();
    }

    /** Registrations that wait for a leader to take over again reach it in their order. */
    @Test
    public void testRegistrationsHeldByATakeOverArriveInTheirOrder() throws Exception {
        ScalableTopicResources heldResources = spy(broker1.resources);
        ScalableTopicService service = new ScalableTopicService(broker1.brokerService, heldResources,
                broker1.coordinationService);
        CompletableFuture<List<String>> subscriptions = new CompletableFuture<>();
        try {
            ScalableTopicController controller = service.getOrCreateController(topic).get(5, TimeUnit.SECONDS);
            broker2.newController().initialize().get(5, TimeUnit.SECONDS);
            broker2.takeOverControllerLock();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> !controller.isLeader());
            doReturn(subscriptions).when(heldResources).listSubscriptionsAsync(topic);
            broker1.takeOverControllerLock();
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> !controller.takeOverInProgress().isDone());

            TransportCnx first = openCnx();
            TransportCnx repeat = openCnx();
            var held = List.of(
                    service.registerConsumer(topic, "sub", "consumer", 1, ScalableConsumerType.STREAM, first),
                    service.registerConsumer(topic, "sub", "consumer", 1, ScalableConsumerType.STREAM, repeat));
            subscriptions.complete(List.of());
            for (var registration : held) {
                registration.get(5, TimeUnit.SECONDS);
            }
            clearInvocations(first, repeat);
            service.registerConsumer(topic, "sub", "other", 2, ScalableConsumerType.STREAM, openCnx())
                    .get(5, TimeUnit.SECONDS);

            verify(repeat).sendScalableConsumerAssignment(eq(1L), any());
            verify(first, never()).sendScalableConsumerAssignment(anyLong(), any());
        } finally {
            subscriptions.complete(List.of());
            service.close();
        }
    }

    /**
     * A follower seeing the lock released for a topic whose record can't be read, like the empty
     * one that a store re-creating missing parents leaves under the lock of a deleted topic, has
     * nothing to serve: it doesn't take the lock.
     */
    @Test
    public void testFollowerLeavesTheLockOfAnUnreadableTopic() throws Exception {
        ScalableTopicController leader = broker1.newController();
        leader.initialize().get();
        ScalableTopicController follower = broker2.newController();
        follower.initialize().get();
        broker1.store.put(broker1.resources.topicPath(topic), new byte[0], Optional.empty()).get();

        leader.close().get();

        String lockPath = broker2.resources.controllerLockPath(topic);
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .until(() -> !broker2.store.exists(lockPath).get());
        assertThat(follower.isLeader()).as("broker 2's controller").isFalse();
    }

    /**
     * A follower whose re-election failed, and that then finds the topic marked deleted, gives up: its
     * election must not be retried, which would take the lock of the topic being deleted.
     */
    @Test
    public void testFollowerLeavesTheLockOfATopicMarkedDeletedAfterAFailedReElection() throws Exception {
        ScalableTopicController leader = broker1.newController();
        leader.initialize().get();
        String lockPath = broker2.resources.controllerLockPath(topic);
        MetadataStoreExtended failingStore = mock(MetadataStoreExtended.class, delegatesTo(broker2.store));
        try (CoordinationService coordinationService = new CoordinationServiceImpl(failingStore)) {
            ScalableTopicController follower = new ScalableTopicController(topic, broker2.resources,
                    broker2.brokerService, coordinationService);
            broker2.controllers.add(follower);
            follower.initialize().get();
            assertThat(follower.getLeaderState()).isEqualTo(LeaderElectionState.Following);
            // The re-election fails to read the lock, once, and the topic is marked deleted meanwhile
            CompletableFuture<Void> reElectionFailed = new CompletableFuture<>();
            doAnswer(__ -> broker1.resources.markScalableTopicDeletedAsync(topic).thenCompose(___ -> {
                reElectionFailed.complete(null);
                return CompletableFuture.failedFuture(new MetadataStoreException("request timed out"));
            })).doAnswer(delegatesTo(broker2.store)).when(failingStore).get(lockPath);

            leader.close().get();

            reElectionFailed.get(10, TimeUnit.SECONDS);
            // Waits for the election to settle or to be closed
            assertThat(follower.getLeaderBrokerId().get(10, TimeUnit.SECONDS))
                    .as("leader known to the election of the follower").isEmpty();
            assertThat(broker2.store.exists(lockPath).get()).as("controller lock").isFalse();
        }
    }

    /**
     * The leader releases the lock while the follower's metadata store is disconnected: ZooKeeper doesn't
     * send the follower that event after it has reconnected with the same session, so the follower has to
     * look at the lock itself. The topic has no leader otherwise.
     */
    @Test(timeOut = 60_000)
    public void testFollowerTakesOverALockReleasedWhileItWasDisconnected() throws Exception {
        ScalableTopicController leader = broker1.newController();
        leader.initialize().get();
        try (DisconnectableBroker broker3 = new DisconnectableBroker("broker-3")) {
            ScalableTopicController follower = broker3.broker.newController();
            follower.initialize().get();
            assertThat(follower.isLeader()).as("broker 3, following broker 1").isFalse();

            broker3.disconnect();
            leader.close().get();
            broker3.reconnect();

            Awaitility.await().untilAsserted(() -> assertThat(follower.isLeader())
                    .as("broker 3, the only one left to lead").isTrue());
        }
    }

    /**
     * As above, but another broker has taken the lock before the follower reconnects: the follower must
     * learn of the new leader, and keep following.
     */
    @Test(timeOut = 60_000)
    public void testFollowerLearnsOfALeaderElectedWhileItWasDisconnected() throws Exception {
        broker1.newController().initialize().get();
        try (DisconnectableBroker broker3 = new DisconnectableBroker("broker-3")) {
            ScalableTopicController follower = broker3.broker.newController();
            follower.initialize().get();
            assertThat(follower.getLeaderBrokerId().get()).as("leader known to broker 3").contains("broker-1");

            broker3.disconnect();
            broker2.takeOverControllerLock();
            broker3.reconnect();

            Awaitility.await().untilAsserted(() -> assertThat(follower.getLeaderBrokerId().get())
                    .as("leader known to broker 3").contains("broker-2"));
            assertThat(follower.isLeader()).as("broker 3, now following broker 2").isFalse();
        }
    }

    @DataProvider
    public Object[][] leaderOrFollower() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * The topic is deleted while the metadata store of a broker with a controller for it is disconnected.
     * Once reconnected, the controller must find that the topic is gone, and leave no lock behind.
     */
    @Test(dataProvider = "leaderOrFollower", timeOut = 60_000)
    public void testControllerOfATopicDeletedWhileDisconnectedIsReleased(boolean leader) throws Exception {
        if (!leader) {
            broker1.newController().initialize().get();
        }
        try (DisconnectableBroker broker3 = new DisconnectableBroker("broker-3")) {
            ScalableTopicController controller = broker3.broker.newController();
            controller.setTopicDeletedAction(controller::close);
            controller.initialize().get();
            assertThat(controller.isLeader()).as("broker 3 leads").isEqualTo(leader);

            broker3.disconnect();
            for (ScalableTopicController other : broker1.controllers) {
                other.close().get();
            }
            broker1.resources.deleteScalableTopicAsync(topic).get();
            broker3.reconnect();

            Awaitility.await().untilAsserted(() -> {
                assertThat(controller.isClosed()).as("controller of the deleted topic closed").isTrue();
                assertThat(broker1.store.exists(broker1.resources.controllerLockPath(topic)).get())
                        .as("controller lock of the deleted topic").isFalse();
            });
        }
    }

    /** A broker that can lose its connection to ZooKeeper, and only that broker, without losing its session. */
    private final class DisconnectableBroker implements AutoCloseable {
        private final DisconnectableZkProxy proxy = new DisconnectableZkProxy(zks.getConnectionString());
        private final Broker broker;
        private final BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        private final long sessionId;

        DisconnectableBroker(String brokerId) throws Exception {
            broker = new Broker(brokerId, proxy.getConnectionString());
            broker.store.registerCancellableSessionListener(sessionEvents::add);
            sessionId = broker.zkStore().getZkSessionId();
        }

        void disconnect() throws Exception {
            proxy.disconnect();
            assertThat(sessionEvents.poll(10, TimeUnit.SECONDS)).isEqualTo(SessionEvent.ConnectionLost);
        }

        void reconnect() throws Exception {
            proxy.reconnect();
            assertThat(sessionEvents.poll(10, TimeUnit.SECONDS)).isEqualTo(SessionEvent.Reconnected);
            assertThat(broker.zkStore().getZkSessionId()).as("ZooKeeper session, kept").isEqualTo(sessionId);
        }

        @Override
        public void close() throws Exception {
            proxy.reconnect();
            broker.close();
            proxy.close();
        }
    }

    /** A broker of the test: its own metadata session, coordination service and controllers. */
    private final class Broker implements AutoCloseable {
        private final String brokerId;
        private final MetadataStoreExtended store;
        private final CoordinationService coordinationService;
        private final ScalableTopicResources resources;
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        private final BrokerService brokerService = mock(BrokerService.class);
        private final List<ScalableTopicController> controllers = new ArrayList<>();
        private final PulsarResources pulsarResources = mock(PulsarResources.class);
        private final TopicResources topicResources = mock(TopicResources.class);

        Broker(String brokerId) throws Exception {
            this(brokerId, zks.getConnectionString());
        }

        Broker(String brokerId, String connectionString) throws Exception {
            this.brokerId = brokerId;
            store = MetadataStoreExtended.create(connectionString, MetadataStoreConfig.builder().build());
            coordinationService = new CoordinationServiceImpl(store);
            resources = new ScalableTopicResources(store, 30);

            PulsarService pulsar = mock(PulsarService.class);
            PulsarAdmin admin = mock(PulsarAdmin.class);
            ScalableTopics scalableTopics = mock(ScalableTopics.class);
            when(brokerService.getPulsar()).thenReturn(pulsar);
            when(pulsar.getBrokerId()).thenReturn(brokerId);
            when(pulsar.getExecutor()).thenReturn(scheduler);
            when(pulsar.getAdminClient()).thenReturn(admin);
            when(admin.scalableTopics()).thenReturn(scalableTopics);
            when(scalableTopics.createSegmentAsync(anyString(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(scalableTopics.terminateSegmentAsync(anyString()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            // No segment ever drains.
            when(scalableTopics.getSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                    .thenReturn(CompletableFuture.completedFuture(1L));
            // No segment has a subscription of its own.
            when(pulsar.getPulsarResources()).thenReturn(pulsarResources);
            when(pulsarResources.getTopicResources()).thenReturn(topicResources);
            when(topicResources.getManagedLedgerCursorsFromStoreAsync(any(TopicName.class)))
                    .thenReturn(CompletableFuture.completedFuture(Optional.of(List.of())));
        }

        ScalableTopicController newController() {
            ScalableTopicController controller =
                    new ScalableTopicController(topic, resources, brokerService, coordinationService);
            controllers.add(controller);
            return controller;
        }

        ZKMetadataStore zkStore() {
            return (ZKMetadataStore) ((DualMetadataStore) store).getSourceStore();
        }

        /**
         * Replace the controller lock with one owned by this broker's session, in a single transaction: the
         * other brokers' elections, re-electing when they see the lock deleted, find this broker holding it.
         */
        void takeOverControllerLock() throws Exception {
            String lockPath = resources.controllerLockPath(topic);
            byte[] value = ObjectMapperFactory.getMapper().writer().writeValueAsBytes(brokerId);
            zkStore().getZkClient().multi(List.of(
                    Op.delete(lockPath, -1),
                    Op.create(lockPath, value, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL)));
        }

        @Override
        public void close() throws Exception {
            for (ScalableTopicController controller : controllers) {
                controller.close().get();
            }
            coordinationService.close();
            store.close();
            scheduler.shutdownNow();
        }
    }
}
