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

import static org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX;
import static org.apache.pulsar.broker.service.scalable.TransportCnxMocks.openCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.ConsumerRegistration;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata.PendingLayoutTransition;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.resources.SubscriptionMetadata;
import org.apache.pulsar.broker.resources.SubscriptionType;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LeaderElection;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link ScalableTopicController} using an in-memory metadata store
 * (so leader election and subscription/consumer persistence are exercised for real) with
 * the cross-broker admin client mocked.
 */
public class ScalableTopicControllerTest {

    private static final int INITIAL_SEGMENTS = 4;
    private static final String BROKER_ID = "broker-test";

    private MetadataStoreExtended store;
    private CoordinationService coordinationService;
    private ScalableTopicResources resources;
    private ScheduledExecutorService scheduler;

    private BrokerService brokerService;
    private PulsarService pulsar;
    private NamespaceService namespaceService;
    private PulsarAdmin admin;
    private Topics topics;
    private ScalableTopics scalableTopics;
    /**
     * The cursors of each segment topic's managed ledger by its name: a list of cursor names,
     * {@link #NO_MANAGED_LEDGER} if it doesn't exist, or the failure to read them.
     */
    private Map<String, Object> managedLedgers;
    private static final Object NO_MANAGED_LEDGER = Optional.empty();
    private TopicResources topicResources;
    /**
     * The properties of the cursors, by managed-ledger name and cursor name joined with {@code /}: a map, or the
     * failure to read them. A cursor that isn't there has none.
     */
    private Map<String, Object> cursorProperties;
    private ManagedLedgerFactory managedLedgerFactory;

    private TopicName topicName;
    private ScalableTopicController controller;
    private ScalableTopicControllerMetrics metrics;

    @BeforeMethod
    public void setUp() throws Exception {
        store = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        coordinationService = new CoordinationServiceImpl(store);
        resources = new ScalableTopicResources(store, 30);
        scheduler = Executors.newSingleThreadScheduledExecutor();

        topicName = TopicName.get("topic://tenant/ns/my-topic");

        // Seed the topic's initial metadata so initialize() has something to load.
        ScalableTopicMetadata metadata =
                ScalableTopicController.createInitialMetadata(INITIAL_SEGMENTS, 4, Map.of());
        resources.createScalableTopicAsync(topicName, metadata).get();

        // --- Mock the BrokerService / PulsarService / PulsarAdmin chain ---
        brokerService = mock(BrokerService.class);
        pulsar = mock(PulsarService.class);
        admin = mock(PulsarAdmin.class);
        topics = mock(Topics.class);
        scalableTopics = mock(ScalableTopics.class);

        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(brokerService.getTopicIfExists(anyString()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(pulsar.getBrokerId()).thenReturn(BROKER_ID);
        when(pulsar.getExecutor()).thenReturn(scheduler);
        when(pulsar.getAdminClient()).thenReturn(admin);
        when(admin.topics()).thenReturn(topics);
        when(admin.scalableTopics()).thenReturn(scalableTopics);

        // Default: all admin ops succeed.
        when(topics.getSubscriptionsAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(List.of()));
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.terminateSegmentAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.deleteSegmentSubscriptionAsync(anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        // Stats: no segment is owned locally, so every segment's stats come back through the
        // (mocked) segment-stats admin endpoint.
        namespaceService = mock(NamespaceService.class);
        when(pulsar.getNamespaceService()).thenReturn(namespaceService);
        when(namespaceService.isServiceUnitOwnedAsync(any()))
                .thenReturn(CompletableFuture.completedFuture(false));
        when(scalableTopics.getSegmentStatsAsync(anyString(), anyLong()))
                .thenAnswer(inv -> CompletableFuture.completedFuture(segmentTopicStats()));

        // Managed-ledger metadata: every segment's topic exists, with no cursors unless a test sets some.
        managedLedgers = new HashMap<>();
        topicResources = mock(TopicResources.class);
        when(topicResources.getManagedLedgerCursorsFromStoreAsync(any(TopicName.class))).thenAnswer(invocation -> {
            Object cursors = managedLedgers.getOrDefault(
                    invocation.<TopicName>getArgument(0).getPersistenceNamingEncoding(), List.of());
            if (cursors instanceof Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
            return CompletableFuture.completedFuture(cursors instanceof List<?> names
                    ? Optional.of(names.stream().map(String.class::cast).toList())
                    : Optional.empty());
        });
        PulsarResources pulsarResources = mock(PulsarResources.class);
        when(pulsar.getPulsarResources()).thenReturn(pulsarResources);
        when(pulsarResources.getTopicResources()).thenReturn(topicResources);
        cursorProperties = new HashMap<>();
        managedLedgerFactory = mock(ManagedLedgerFactory.class);
        when(brokerService.getManagedLedgerFactoryForTopic(any(TopicName.class)))
                .thenReturn(CompletableFuture.completedFuture(managedLedgerFactory));
        when(managedLedgerFactory.getCursorPropertiesAsync(anyString(), anyString())).thenAnswer(invocation -> {
            Object properties = cursorProperties.getOrDefault(
                    invocation.getArgument(0) + "/" + invocation.getArgument(1), Map.of());
            return properties instanceof Throwable failure
                    ? CompletableFuture.failedFuture(failure)
                    : CompletableFuture.completedFuture(properties);
        });
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString(), anyMap()))
                .thenReturn(CompletableFuture.completedFuture(null));

        metrics = mock(ScalableTopicControllerMetrics.class);
        controller = newController(topicName);
    }

    /** The name of the managed ledger of a segment's topic in the current layout. */
    private String managedLedgerOf(long segmentId) throws Exception {
        return TopicName.get(backingTopicOf(segmentId)).getPersistenceNamingEncoding();
    }

    private String managedLedgerOf(SegmentInfo segment) {
        return TopicName.get(SegmentTopicName.backingTopicName(topicName, segment)).getPersistenceNamingEncoding();
    }

    /** The stats every mocked segment reports: owned by {@code segment-owner}, 1.5 msg/s in. */
    private static SegmentTopicStats segmentTopicStats() {
        SegmentTopicStats stats = new SegmentTopicStats();
        stats.setOwnerBroker("segment-owner");
        stats.setMsgRateIn(1.5);
        return stats;
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (controller != null) {
            controller.close().join();
        }
        if (coordinationService != null) {
            coordinationService.close();
        }
        if (store != null) {
            store.close();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    private ScalableTopicController newController(TopicName tn) {
        ScalableTopicController result = new ScalableTopicController(tn, resources, brokerService,
                coordinationService);
        result.setMetrics(metrics);
        return result;
    }

    private ScalableTopicController newControllerWithClock(TopicName tn,
                                                           java.time.Clock clock,
                                                           java.time.Duration gcInterval) {
        ScalableTopicController result = new ScalableTopicController(tn, resources, brokerService, coordinationService,
                clock, gcInterval);
        result.setMetrics(metrics);
        return result;
    }

    @Test(timeOut = 10_000)
    public void testMetricCountsDoNotWaitForControllerMonitor() throws Exception {
        synchronized (controller) {
            assertEquals(CompletableFuture.supplyAsync(controller::metricCounts, scheduler).get(5, TimeUnit.SECONDS),
                    new ScalableTopicControllerMetrics.Counts(0, 0, 0));
        }
    }

    @Test
    public void testLayoutMetricsAndLeaderCounts() throws Exception {
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(0, 0, 0));
        controller.initialize().get();
        verify(metrics).recordTakeover(anyDouble(), eq(true));
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(1, 4, 0));

        controller.splitSegment(0).get();
        verify(metrics).recordOperation(eq("split"), eq("manual"), eq("success"), anyDouble());
        verify(metrics).recordSeal(eq("split"), anyDouble());
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(1, 5, 1));

        controller.mergeSegments(1, 2).get();
        verify(metrics).recordOperation(eq("merge"), eq("manual"), eq("success"), anyDouble());
        verify(metrics).recordSeal(eq("merge"), anyDouble());
        controller.rebucketSegment(3, 2).get();
        verify(metrics).recordOperation(eq("rebucket"), eq("manual"), eq("success"), anyDouble());
        verify(metrics).recordSeal(eq("rebucket"), anyDouble());
        controller.close().get();
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(0, 0, 0));
    }

    @Test
    public void testLayoutMetricFailureBeforeSealing() throws Exception {
        controller.initialize().get();
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("create failed")));
        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        verify(metrics).recordOperation(eq("split"), eq("manual"), eq("failure"), anyDouble());
        verify(metrics, never()).recordSeal(anyString(), anyDouble());
    }

    @Test
    public void testLayoutMetricPartialAfterSealBeforeCommit() throws Exception {
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("CAS failed")))
                .when(resources).commitLayoutTransitionAsync(eq(topicName), any(), anyLong(), any());

        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        verify(scalableTopics).terminateSegmentAsync(anyString());
        verify(metrics).recordOperation(eq("split"), eq("manual"), eq("partial"), anyDouble());
        verify(metrics, never()).recordSeal(anyString(), anyDouble());
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(1, 4, 0));
    }

    private record PendingTakeover(CompletableFuture<Void> initialization,
                                   CompletableFuture<List<String>> restore) { }

    private PendingTakeover startPendingTakeover() throws Exception {
        controller.close().get(5, TimeUnit.SECONDS);
        resources = spy(resources);
        CompletableFuture<List<String>> restore = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        doAnswer(invocation -> {
            entered.complete(null);
            return restore;
        }).when(resources).listSubscriptionsAsync(topicName);
        controller = newController(topicName);
        CompletableFuture<Void> initialization = controller.initialize();
        entered.get(5, TimeUnit.SECONDS);
        return new PendingTakeover(initialization, restore);
    }

    @Test
    public void testClosedTakeoverIsNotRecordedAsFailure() throws Exception {
        PendingTakeover pending = startPendingTakeover();
        try {
            controller.close().get(5, TimeUnit.SECONDS);
            pending.restore().complete(List.of());
            pending.initialization().handle((__, ex) -> null).get(5, TimeUnit.SECONDS);
            verify(metrics, never()).recordTakeover(anyDouble(), anyBoolean());
        } finally {
            pending.restore().complete(List.of());
        }
    }

    @Test
    public void testSuccessfulTakeoverRecordedBeforeWaitersResume() throws Exception {
        PendingTakeover pending = startPendingTakeover();
        try {
            CompletableFuture<Void> closedByWaiter = controller.takeOverInProgress()
                    .thenCompose(__ -> controller.close());
            pending.restore().complete(List.of());
            pending.initialization().get(5, TimeUnit.SECONDS);
            closedByWaiter.get(5, TimeUnit.SECONDS);
            verify(metrics).recordTakeover(anyDouble(), eq(true));
            verify(metrics, never()).recordTakeover(anyDouble(), eq(false));
            assertTrue(controller.isClosed());
        } finally {
            pending.restore().complete(List.of());
        }
    }

    @Test
    public void testFailedTakeoverMetric() throws Exception {
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("takeover failed")))
                .when(resources).listSubscriptionsAsync(topicName);
        assertThrows(ExecutionException.class, () -> controller.initialize().get());
        verify(metrics).recordTakeover(anyDouble(), eq(false));
        assertEquals(controller.metricCounts(), new ScalableTopicControllerMetrics.Counts(0, 0, 0));
    }

    @Test
    public void testPruneMetricStorageDeleteFailureIsPartial() throws Exception {
        installGcMocks(0);
        controller.initialize().get();
        controller.splitSegment(0).get();
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("storage failed")));
        controller.runGcTickAsync().get();
        verify(metrics).recordOperation(eq("prune"), eq("auto"), eq("partial"), anyDouble());
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L));
    }

    @Test
    public void testPruneLoadCleanupFailureIsNotPartial() throws Exception {
        installGcMocks(0);
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        controller.splitSegment(0).get();
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("load cleanup failed")))
                .when(resources).deleteSegmentLoadAsync(topicName, 0);
        assertThrows(ExecutionException.class, () -> controller.runGcTickAsync().get());
        verify(scalableTopics).deleteSegmentAsync(anyString(), anyBoolean());
        verify(metrics).recordOperation(eq("prune"), eq("auto"), eq("failure"), anyDouble());
        verify(metrics, never()).recordOperation(eq("prune"), eq("auto"), eq("partial"), anyDouble());
    }

    @Test
    public void testOverlappingGcTicksCountOnlyLayoutChanges() throws Exception {
        installGcMocks(0);
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        controller.splitSegment(0).get();
        CompletableFuture<List<String>> subscriptions = new CompletableFuture<>();
        doReturn(subscriptions).when(resources).listSubscriptionsAsync(topicName);
        CompletableFuture<Void> first = controller.runGcTickAsync();
        CompletableFuture<Void> second = controller.runGcTickAsync();
        // Both ticks captured the same layout, and reach their CAS only after this completes.
        subscriptions.complete(List.of());
        CompletableFuture.allOf(first, second).get();
        verify(metrics).recordOperation(eq("prune"), eq("auto"), eq("success"), anyDouble());
    }

    @Test
    public void testMergeSecondSealFailureIsPartial() throws Exception {
        controller.initialize().get();
        when(scalableTopics.terminateSegmentAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("second seal failed")));
        assertThrows(ExecutionException.class, () -> controller.mergeSegments(0, 1).get());
        verify(metrics).recordOperation(eq("merge"), eq("manual"), eq("partial"), anyDouble());
        verify(metrics, never()).recordSeal(anyString(), anyDouble());
    }

    // --- initialize() ---

    @Test
    public void testInitializeBecomesLeader() throws Exception {
        controller.initialize().get();
        assertTrue(controller.isLeader());
        SegmentLayout layout = controller.getLayout().get();
        assertEquals(layout.getAllSegments().size(), INITIAL_SEGMENTS);
        assertEquals(layout.getActiveSegments().size(), INITIAL_SEGMENTS);
        assertEquals(layout.getEpoch(), 0);
    }

    /**
     * Recovery path: a {@code createScalableTopic} can commit metadata then crash
     * before it materializes all the initial segment topics. The next time the
     * controller initializes (broker restart, bundle ownership transfer, leader
     * re-election), it must recreate any missing active-segment backing topics
     * so producers/consumers can use them again. The check is idempotent —
     * existing segments are simply re-loaded.
     */
    @Test
    public void testInitializeRecreatesMissingActiveSegments() throws Exception {
        controller.initialize().get();

        // The leader's initialize() must have asked the admin client to
        // (re)materialize each of the INITIAL_SEGMENTS active segments.
        verify(scalableTopics, times(INITIAL_SEGMENTS))
                .createSegmentAsync(anyString(), any());
    }

    /**
     * Idempotency partner to the above: a non-leader controller must NOT trigger
     * segment-topic creation. Only the leader heals; followers just observe the
     * layout. (We can't easily build a "loser" in this single-broker harness, but
     * we can at least verify that no segment is created when the controller fails
     * to become leader — e.g., because the topic metadata is gone.)
     */
    @Test
    public void testInitializeDoesNotCreateSegmentsWhenNotLeader() throws Exception {
        // Drive a "not leader" outcome by pointing at a topic with no metadata —
        // initialize() bails before electLeader() / ensureActiveSegmentsExist().
        TopicName missing = TopicName.get("topic://tenant/ns/does-not-exist");
        ScalableTopicController orphan = newController(missing);
        try {
            orphan.initialize().get();
            fail("expected IllegalStateException for missing topic");
        } catch (ExecutionException expected) {
            // Bailed before leader-elect, as desired.
        } finally {
            orphan.close().join();
        }
        verify(scalableTopics, times(0))
                .createSegmentAsync(eq(missing.toString()), any());
    }

    @Test
    public void testInitializeFailsWhenTopicMissing() throws Exception {
        TopicName missing = TopicName.get("topic://tenant/ns/does-not-exist");
        ScalableTopicController orphan = newController(missing);
        try {
            orphan.initialize().get();
            fail("expected IllegalStateException for missing topic");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException,
                    "expected IllegalStateException, got " + e.getCause());
            assertTrue(e.getCause().getMessage().contains("Scalable topic not found"));
        } finally {
            orphan.close().join();
        }
    }

    @Test
    public void testInitializeFailsWhenTopicMarkedDeleted() throws Exception {
        resources.markScalableTopicDeletedAsync(topicName).get();
        try {
            controller.initialize().get();
            fail("expected IllegalStateException for a topic being deleted");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException,
                    "expected IllegalStateException, got " + e.getCause());
            assertTrue(e.getCause().getMessage().contains("being deleted"));
        }
        assertFalse(store.exists(resources.controllerLockPath(topicName)).get(),
                "no controller may be elected for a topic being deleted");
    }

    /**
     * A controller that read the record before the delete marked it can still win the election
     * after the delete released the leader. It must give the lock back once elected.
     */
    @Test
    public void testInitializeGivesTheLockBackWhenTopicMarkedDeletedWhileElecting() throws Exception {
        // Replaced by the racing controller, like ScalableTopicService does: closed first, so that
        // the racing one gets a leader election of its own.
        controller.close().join();
        AtomicBoolean marked = new AtomicBoolean();
        ScalableTopicResources markingResources = new ScalableTopicResources(store, 30) {
            @Override
            public CompletableFuture<Optional<ScalableTopicMetadata>> getScalableTopicMetadataAsync(
                    TopicName tn, boolean refresh) {
                // The first read sees the record unmarked, then the delete marks it.
                return super.getScalableTopicMetadataAsync(tn, refresh)
                        .thenCompose(md -> marked.compareAndSet(false, true)
                                ? markScalableTopicDeletedAsync(tn).thenApply(__ -> md)
                                : CompletableFuture.completedFuture(md));
            }
        };
        ScalableTopicController racing = new ScalableTopicController(topicName, markingResources,
                brokerService, coordinationService);
        try {
            racing.initialize().get();
            fail("expected IllegalStateException for a topic marked deleted while electing");
        } catch (ExecutionException e) {
            assertTrue(e.getCause().getMessage().contains("being deleted"),
                    "unexpected failure: " + e.getCause());
        }
        assertFalse(racing.isLeader());
        assertFalse(store.get(resources.controllerLockPath(topicName)).get().isPresent(),
                "the controller lock must be given back");
        verify(scalableTopics, times(0)).createSegmentAsync(anyString(), any());
        racing.close().join();
    }

    /**
     * Like a record marked deleted, a record that can't be read once the controller won the
     * election, like the empty one that a store re-creating missing parents leaves under the lock
     * of a deleted topic, leaves nothing to serve: the controller gives the lock back rather than
     * retrying the takeover forever.
     */
    @Test
    public void testInitializeGivesTheLockBackWhenTopicUnreadableWhileElecting() throws Exception {
        // Replaced by the racing controller, like ScalableTopicService does: closed first, so that
        // the racing one gets a leader election of its own.
        controller.close().join();
        AtomicBoolean emptied = new AtomicBoolean();
        ScalableTopicResources emptyingResources = new ScalableTopicResources(store, 30) {
            @Override
            public CompletableFuture<Optional<ScalableTopicMetadata>> getScalableTopicMetadataAsync(
                    TopicName tn, boolean refresh) {
                // The first read sees the record, then it is emptied.
                return super.getScalableTopicMetadataAsync(tn, refresh)
                        .thenCompose(md -> emptied.compareAndSet(false, true)
                                ? store.put(topicPath(tn), new byte[0], Optional.empty()).thenApply(__ -> md)
                                : CompletableFuture.completedFuture(md));
            }
        };
        ScalableTopicController racing = new ScalableTopicController(topicName, emptyingResources,
                brokerService, coordinationService);
        try {
            racing.initialize().get();
            fail("expected a failure for a topic whose record can't be read");
        } catch (ExecutionException e) {
            assertTrue(e.getCause().getMessage().contains("being deleted"),
                    "unexpected failure: " + e.getCause());
        }
        assertFalse(racing.isLeader());
        assertFalse(store.get(resources.controllerLockPath(topicName)).get().isPresent(),
                "the controller lock must be given back");
        verify(scalableTopics, times(0)).createSegmentAsync(anyString(), any());
        racing.close().join();
    }

    @Test
    public void testElectionReopenedByAClosedControllerIsClosedWhenItFails() throws Exception {
        LeaderElection<?> election = mock(LeaderElection.class);
        when(election.asyncClose()).thenReturn(CompletableFuture.completedFuture(null));
        CoordinationService mockedCoordinationService = mock(CoordinationService.class);
        doReturn(election).when(mockedCoordinationService).getLeaderElection(any(), anyString(), any());
        ScalableTopicController closing = new ScalableTopicController(topicName, resources, brokerService,
                mockedCoordinationService);
        // Closed right before it elects, which reopens the election
        doAnswer(inv -> {
            closing.close();
            return CompletableFuture.failedFuture(new MetadataStoreException("request timed out"));
        }).when(election).elect(any());

        assertThatThrownBy(() -> closing.initialize().get(5, TimeUnit.SECONDS))
                .hasRootCauseMessage("request timed out");

        // By close(), and once the election it reopened failed: that one would be retried otherwise
        verify(election, times(2)).asyncClose();
    }

    @Test
    public void testElectionReopenedWhileTheControllerClosesIsClosedWhenItFails() throws Exception {
        LeaderElection<?> election = mock(LeaderElection.class);
        CoordinationService mockedCoordinationService = mock(CoordinationService.class);
        doReturn(election).when(mockedCoordinationService).getLeaderElection(any(), anyString(), any());
        ScalableTopicController closing = new ScalableTopicController(topicName, resources, brokerService,
                mockedCoordinationService);
        // The first call is the one of close(), which stays in it until the election it reopens has failed
        CompletableFuture<Void> closeClosedTheElection = new CompletableFuture<>();
        CompletableFuture<Void> electionFailed = new CompletableFuture<>();
        doAnswer(__ -> {
            closeClosedTheElection.complete(null);
            electionFailed.get(10, TimeUnit.SECONDS);
            return CompletableFuture.completedFuture(null);
        }).doReturn(CompletableFuture.completedFuture(null)).when(election).asyncClose();
        AtomicReference<CompletableFuture<Void>> closeDone = new AtomicReference<>();
        // close() runs right before the controller elects, which reopens the election it just closed
        doAnswer(__ -> {
            closeDone.set(CompletableFuture.supplyAsync(closing::close).thenCompose(future -> future));
            closeClosedTheElection.get(10, TimeUnit.SECONDS);
            return CompletableFuture.failedFuture(new MetadataStoreException("request timed out"));
        }).when(election).elect(any());

        try {
            assertThatThrownBy(() -> closing.initialize().get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("request timed out");

            // By close(), and once the election it reopened failed: that one would be retried otherwise
            verify(election, times(2)).asyncClose();
        } finally {
            electionFailed.complete(null);
        }
        closeDone.get().get(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public static Object[][] failedReElectionClose() {
        return new Object[][] {{false, false}, {true, false}, {false, true}};
    }

    /**
     * A follower's failed re-election is closed, rather than retried by the election, which wouldn't check the topic
     * before taking the lock.
     */
    @Test(dataProvider = "failedReElectionClose")
    @SuppressWarnings("unchecked")
    public void testFollowerClosesItsElectionWhenTheReElectionFails(boolean leadingJustBeforeTheClose,
                                                                   boolean closeFails) throws Exception {
        LeaderElection<String> election = mock(LeaderElection.class);
        when(election.asyncClose()).thenReturn(CompletableFuture.completedFuture(null));
        CoordinationService mockedCoordinationService = mock(CoordinationService.class);
        AtomicReference<Consumer<LeaderElectionState>> listener = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(2));
            return election;
        }).when(mockedCoordinationService).getLeaderElection(any(), anyString(), any());
        resources = spy(resources);
        ScalableTopicController follower = new ScalableTopicController(topicName, resources, brokerService,
                mockedCoordinationService);
        doAnswer(__ -> {
            listener.get().accept(LeaderElectionState.Following);
            return CompletableFuture.completedFuture(LeaderElectionState.Following);
        }).when(election).elect(any());
        follower.initialize().get(5, TimeUnit.SECONDS);

        // Complete the metadata read inline so initialize() reaches the close before we check its result.
        doReturn(CompletableFuture.completedFuture(Optional.of(readMetadata()))).doCallRealMethod()
                .when(resources).getScalableTopicMetadataAsync(topicName, true);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("request timed out")))
                .when(election).elect(any());
        // Closing may need to check ownership of a provisional lock. Only the first close waits for that read.
        CompletableFuture<Void> electionClosed = new CompletableFuture<>();
        doAnswer(__ -> {
            if (leadingJustBeforeTheClose) {
                listener.get().accept(LeaderElectionState.Leading);
            }
            return electionClosed;
        }).doReturn(CompletableFuture.completedFuture(null)).when(election).asyncClose();
        clearInvocations(election);
        CompletableFuture<Void> reElection = follower.initialize();

        verify(election, atLeastOnce()).asyncClose();
        assertThat(reElection).as("reElect must not retry until the previous election finishes closing").isNotDone();
        // Stop serving immediately, even while the close is in progress.
        assertThat(follower.getLeaderState()).isEqualTo(LeaderElectionState.Following);
        assertThat(follower.takeOverInProgress()).isDone();
        if (closeFails) {
            electionClosed.completeExceptionally(new MetadataStoreException("close failed"));
        } else {
            electionClosed.complete(null);
        }
        assertThatThrownBy(() -> reElection.get(5, TimeUnit.SECONDS)).hasRootCauseMessage("request timed out");
        follower.close().get(5, TimeUnit.SECONDS);
    }

    /**
     * A failed takeover is retried, backing off, while the election keeps the controller the
     * leader. A request reaching the controller in between waits for the retry, rather than
     * failing at once as reaching a broker that is not the leader.
     */
    @Test
    public void testFailedTakeOverIsRetriedWhileRequestsWait() throws Exception {
        // Replaced by the failing controller, like ScalableTopicService does: closed first, so that
        // the failing one gets a leader election of its own.
        controller.close().join();
        AtomicInteger listings = new AtomicInteger();
        ScalableTopicResources failingOnceResources = new ScalableTopicResources(store, 30) {
            @Override
            public CompletableFuture<List<String>> listSubscriptionsAsync(TopicName tn) {
                // Restoring the consumer sessions is the last step of a takeover.
                return listings.getAndIncrement() == 0
                        ? CompletableFuture.failedFuture(new IllegalStateException("injected"))
                        : super.listSubscriptionsAsync(tn);
            }
        };
        ScalableTopicController retrying = new ScalableTopicController(topicName, failingOnceResources,
                brokerService, coordinationService);
        try {
            retrying.initialize().get();
            fail("expected the first takeover attempt to fail");
        } catch (ExecutionException e) {
            assertTrue(e.getCause().getMessage().contains("injected"), "unexpected failure: " + e.getCause());
        }
        CompletableFuture<Void> takeover = retrying.takeOverInProgress();
        assertFalse(takeover.isDone(), "a request must wait for the retry");
        assertFalse(retrying.isLeader());

        takeover.get(10, TimeUnit.SECONDS);
        assertTrue(retrying.isLeader());
        retrying.close().join();
    }

    @Test
    public void testLeaderBrokerIdPersisted() throws Exception {
        controller.initialize().get();
        Optional<String> leaderId = controller.getLeaderBrokerId().get();
        assertEquals(leaderId, Optional.of(BROKER_ID));
    }

    @Test
    public void testInitializeRestoresPersistedConsumers() throws Exception {
        // Pre-populate a subscription and a couple of consumer registrations.
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        resources.registerConsumerAsync(topicName, "sub-a", "c1").get();
        resources.registerConsumerAsync(topicName, "sub-a", "c2").get();

        controller.initialize().get();

        // Restored consumers should appear in the in-memory coordinator
        // immediately, even before any client reconnects.
        var assignment = resources.listConsumersAsync(topicName, "sub-a").get();
        assertEquals(assignment.size(), 2);
    }

    // --- checkLeader guard ---

    @Test
    public void testWriteOperationThrowsWhenNotLeader() {
        // Controller not initialized → not leader.
        assertFalse(controller.isLeader());
        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        assertThrows(ExecutionException.class, () -> controller.mergeSegments(0, 1).get());
        assertThrows(IllegalStateException.class,
                () -> controller.createSubscription("sub", SubscriptionType.STREAM));
        assertThrows(IllegalStateException.class, () -> controller.deleteSubscription("sub"));
        assertThrows(IllegalStateException.class,
                () -> controller.registerConsumer(
                        "sub", "c1", 1L, ScalableConsumerType.STREAM, openCnx()));
        assertThrows(IllegalStateException.class, () -> controller.unregisterConsumer("sub", "c1", 1L));
    }

    // --- Consumer registration ---

    @Test
    public void testRegisterConsumerPersistsAndAssigns() throws Exception {
        controller.initialize().get();
        ConsumerAssignment assignment = controller.registerConsumer(
                "sub-a", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();

        assertEquals(assignment.assignedSegments().size(), INITIAL_SEGMENTS,
                "single consumer owns all active segments");
        // Registration is persisted.
        var persisted = resources.listConsumersAsync(topicName, "sub-a").get();
        assertEquals(persisted.size(), 1);
        assertEquals(persisted.get(0), "c1");
    }

    @DataProvider
    public Object[][] drainPollRegistrations() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "drainPollRegistrations")
    public void testConfiguredDrainPollBackoff(boolean restore) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("scalableTopicDrainPollIntervalSeconds", "3,8");
        ServiceConfiguration config = PulsarConfigurationLoader.create(properties, ServiceConfiguration.class);
        when(pulsar.getConfig()).thenReturn(config);
        var executor = mock(ScheduledExecutorService.class);
        when(pulsar.getExecutor()).thenReturn(executor);
        if (restore) {
            resources.createSubscriptionAsync(topicName, "sub", SubscriptionType.STREAM).get();
            resources.registerConsumerAsync(topicName, "sub", "c1").get();
        }
        controller.initialize().get();
        controller.splitSegment(0).get();

        var poll = ArgumentCaptor.forClass(Runnable.class);
        var delay = ArgumentCaptor.forClass(Long.class);
        doReturn(mock(ScheduledFuture.class)).when(executor)
                .schedule(poll.capture(), delay.capture(), eq(TimeUnit.MILLISECONDS));
        when(scalableTopics.getSegmentSubscriptionBacklogAsync(anyString(), eq("sub")))
                .thenReturn(CompletableFuture.completedFuture(100L))
                .thenReturn(CompletableFuture.completedFuture(10L))
                .thenReturn(CompletableFuture.completedFuture(1L))
                .thenReturn(CompletableFuture.completedFuture(0L));

        controller.registerConsumer("sub", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();
        // Falling backlog still backs off to the cap. Observing zero resets the next delay.
        long[] expectedDelaysMs = {3000, 6000, 8000, 8000, 3000};
        for (int i = 0; i < expectedDelaysMs.length; i++) {
            assertThat(poll.getAllValues()).hasSize(i + 1);
            long expectedMs = expectedDelaysMs[i];
            assertThat(delay.getValue()).isBetween(expectedMs * 95 / 100, expectedMs * 105 / 100);
            poll.getValue().run();
        }
        verify(scalableTopics, times(4)).getSegmentSubscriptionBacklogAsync(anyString(), eq("sub"));
    }

    @Test
    public void testRegisterConsumerRejectsDotSubscriptionNames() throws Exception {
        controller.initialize().get();
        for (String subscription : List.of(".", "..")) {
            assertThat(controller.registerConsumer(subscription, "c1", 1L, ScalableConsumerType.STREAM,
                    openCnx()))
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(IllegalArgumentException.class);
        }
        assertThat(resources.listSubscriptionsAsync(topicName).get()).isEmpty();
    }

    @Test
    public void testRegisterConsumerReconnectDoesNotDuplicate() throws Exception {
        controller.initialize().get();
        controller.registerConsumer(
                "sub-a", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();
        // Reconnect: same name, new consumerId.
        ConsumerAssignment assignment = controller.registerConsumer(
                "sub-a", "c1", 99L, ScalableConsumerType.STREAM, openCnx()).get();

        assertEquals(assignment.assignedSegments().size(), INITIAL_SEGMENTS);
        // Still just one persisted registration.
        assertEquals(resources.listConsumersAsync(topicName, "sub-a").get().size(), 1);
    }

    @Test
    public void testRestoredCheckpointGroupGetsWholeSegments() throws Exception {
        // One segment with N = 4 entry-buckets and three persisted members of a checkpoint group.
        // After a controller failover the members are restored without their consumer type, which
        // isn't persisted: the first one to reconnect must still get the segment whole.
        TopicName oneSegment = TopicName.get("topic://tenant/ns/one-segment");
        resources.createScalableTopicAsync(oneSegment,
                ScalableTopicController.createInitialMetadata(1, 4, Map.of())).get();
        resources.createSubscriptionAsync(oneSegment, "group", SubscriptionType.STREAM).get();
        for (String member : List.of("member-1", "member-2", "member-3")) {
            resources.registerConsumerAsync(oneSegment, "group", member).get();
        }
        ScalableTopicController restored = newController(oneSegment);
        try {
            restored.initialize().get();
            ConsumerAssignment assignment = restored.registerConsumer("group", "member-1", 1L,
                    ScalableConsumerType.CHECKPOINT, openCnx()).get();

            assertEquals(assignment.assignedSegments().size(), 1);
            assertTrue(assignment.assignedSegments().get(0).bucketRanges().isEmpty(),
                    "a checkpoint member must get the segment whole, not a share of its buckets");
        } finally {
            restored.close().join();
        }
    }

    @Test
    public void testUnregisterConsumerDeletesPersistedEntry() throws Exception {
        controller.initialize().get();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();
        controller.registerConsumer("sub-a", "c2", 2L, ScalableConsumerType.STREAM, openCnx()).get();
        assertEquals(resources.listConsumersAsync(topicName, "sub-a").get().size(), 2);

        controller.unregisterConsumer("sub-a", "c1", 1L).get();
        assertEquals(resources.listConsumersAsync(topicName, "sub-a").get(),
                List.of("c2"));
    }

    // Model the empty parent records created on ZooKeeper and Oxia. The memory store creates only the leaf.
    private String createGroupDirectories(String group) throws Exception {
        String path = resources.subscriptionPath(topicName, group);
        store.put(path, new byte[0], Optional.of(-1L)).get();
        store.put(path + "/consumers", new byte[0], Optional.of(-1L)).get();
        return path;
    }

    @Test
    public void testLastCheckpointExpiryReleasesSealedSegment() throws Exception {
        installGcMocks(0);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicConsumerSessionGracePeriodSeconds(0);
        when(pulsar.getConfig()).thenReturn(config);
        controller.initialize().get();
        String path = createGroupDirectories("group");
        TransportCnx cnx = openCnx();
        controller.registerConsumer("group", "a", 1L, ScalableConsumerType.CHECKPOINT, cnx).get();
        controller.registerConsumer("group", "b", 2L, ScalableConsumerType.CHECKPOINT, cnx).get();
        clearInvocations(scalableTopics);
        controller.splitSegment(0).get();
        verify(scalableTopics, times(2)).createSegmentAsync(anyString(), argThat(List::isEmpty));
        controller.unregisterConsumer("group", "a", 1L).get();
        assertThat(resources.listConsumersAsync(topicName, "group").get()).containsExactly("b");
        controller.runGcTickAsync().get();
        assertThat(controller.getLayout().get().getAllSegments()).containsKey(0L);

        controller.onConsumerDisconnect("group", "b", cnx);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(store.get(path + "/consumers/b").get()).isEmpty();
            assertThat(store.get(path + "/consumers").get()).isEmpty();
            assertThat(store.get(path).get()).isEmpty();
        });
        controller.runGcTickAsync().get();
        assertThat(controller.getLayout().get().getAllSegments()).doesNotContainKey(0L);
    }

    @Test
    public void testCheckpointLeaveDuringSplitPreservesExplicitSubscriptionsAndSourceCursors() throws Exception {
        controller.initialize().get();
        controller.createSubscription("explicit", SubscriptionType.STREAM).get();
        managedLedgers.put(managedLedgerOf(0), List.of("durable"));
        for (String name : List.of("explicit", "durable", "group")) {
            controller.registerConsumer(name, "a", 1L, ScalableConsumerType.CHECKPOINT, openCnx()).get();
        }
        clearInvocations(scalableTopics);
        CompletableFuture<Void> sealing = new CompletableFuture<>();
        CompletableFuture<Void> seal = new CompletableFuture<>();
        when(scalableTopics.terminateSegmentAsync(anyString())).thenAnswer(inv -> {
            sealing.complete(null);
            return seal;
        });
        CompletableFuture<SegmentLayout> split = controller.splitSegment(0);
        CompletableFuture.anyOf(sealing, split).get(5, TimeUnit.SECONDS);
        verify(scalableTopics, times(2)).createSegmentAsync(anyString(),
                argThat(subs -> subs.size() == 2 && subs.containsAll(List.of("explicit", "durable"))));
        CompletableFuture<Void> leave = controller.unregisterConsumer("group", "a", 1L);
        assertThat(leave).isNotDone();
        seal.complete(null);
        CompletableFuture.allOf(split, leave).get(5, TimeUnit.SECONDS);
        assertThat(resources.listSubscriptionsAsync(topicName).get()).containsExactlyInAnyOrder("explicit", "durable");
    }

    @Test
    public void testMergeDuringLastCheckpointLeave() throws Exception {
        controller.close().get();
        ScalableTopicResources original = resources;
        resources = spy(resources);
        CompletableFuture<Void> cleaning = new CompletableFuture<>();
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        doAnswer(inv -> {
            cleaning.complete(null);
            return cleanup.thenCompose(__ -> original.removeEmptySubscriptionParentsAsync(topicName, "group"));
        }).when(resources).removeEmptySubscriptionParentsAsync(topicName, "group");
        controller = newController(topicName);
        controller.initialize().get();
        String path = createGroupDirectories("group");
        controller.registerConsumer("group", "a", 1L, ScalableConsumerType.CHECKPOINT, openCnx()).get();
        CompletableFuture<Void> leave = controller.unregisterConsumer("group", "a", 1L);
        CompletableFuture.anyOf(cleaning, leave).get(5, TimeUnit.SECONDS);
        clearInvocations(scalableTopics);
        CompletableFuture<SegmentLayout> merge = controller.mergeSegments(0, 1);
        assertThat(merge).isNotDone();
        cleanup.complete(null);
        CompletableFuture.allOf(leave, merge).get(5, TimeUnit.SECONDS);
        assertThat(store.get(path + "/consumers").get()).isEmpty();
        assertThat(store.get(path).get()).isEmpty();
        verify(scalableTopics).createSegmentAsync(anyString(), argThat(List::isEmpty));
    }

    @Test
    public void testSameNameRejoinDuringLastSessionExpiry() throws Exception {
        controller.close().get();
        ScalableTopicResources original = resources;
        resources = spy(resources);
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        doAnswer(inv -> {
            deleting.complete(null);
            return resume.thenCompose(__ -> original.unregisterConsumerAsync(topicName, "group", "a"));
        }).when(resources).unregisterConsumerAsync(topicName, "group", "a");
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicConsumerSessionGracePeriodSeconds(0);
        when(pulsar.getConfig()).thenReturn(config);
        controller = newController(topicName);
        controller.initialize().get();
        createGroupDirectories("group");
        TransportCnx cnx = openCnx();
        controller.registerConsumer("group", "a", 1L, ScalableConsumerType.CHECKPOINT, cnx).get();
        controller.onConsumerDisconnect("group", "a", cnx);
        deleting.get(5, TimeUnit.SECONDS);
        var rejoin = controller.registerConsumer("group", "a", 2L, ScalableConsumerType.CHECKPOINT,
                openCnx());
        assertThat(rejoin).isNotDone();
        resume.complete(null);
        assertThat(rejoin.get(5, TimeUnit.SECONDS).assignedSegments()).hasSize(INITIAL_SEGMENTS);
        assertThat(resources.listConsumersAsync(topicName, "group").get()).containsExactly("a");
        assertThat(resources.listSubscriptionsAsync(topicName).get()).containsExactly("group");
    }

    @Test
    public void testNewCheckpointRegistrationDuringPrune() throws Exception {
        installGcMocks(0);
        controller.initialize().get();
        controller.splitSegment(0).get();
        CompletableFuture<Void> checking = new CompletableFuture<>();
        CompletableFuture<SegmentTopicStats> stats = new CompletableFuture<>();
        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L)).thenAnswer(inv -> {
            checking.complete(null);
            return stats;
        });
        CompletableFuture<Void> gc = controller.runGcTickAsync();
        CompletableFuture.anyOf(checking, gc).get(5, TimeUnit.SECONDS);
        controller.registerConsumer("group", "a", 1L, ScalableConsumerType.CHECKPOINT, openCnx()).get();
        stats.complete(segmentTopicStats());
        gc.get();
        assertThat(controller.getLayout().get().getAllSegments()).containsKey(0L);
        verify(metrics, never()).recordOperation(eq("prune"), anyString(), anyString(), anyDouble());
    }

    @Test
    public void testUnregisterConsumerUnknownSubscriptionIsNoop() throws Exception {
        controller.initialize().get();
        // No subscription 'ghost' exists; call should complete without error.
        controller.unregisterConsumer("ghost", "c1", 1L).get();
    }

    @Test
    public void testOnConsumerDisconnectUnknownSubscriptionIsNoop() throws Exception {
        controller.initialize().get();
        // Should not throw even though 'ghost' has no coordinator.
        controller.onConsumerDisconnect("ghost", "c1", openCnx());
    }

    // --- createSubscription / deleteSubscription ---

    @Test
    public void testCreateSubscriptionStream() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-stream", SubscriptionType.STREAM).get();

        Optional<SubscriptionMetadata> persisted =
                resources.getSubscriptionAsync(topicName, "sub-stream").get();
        assertTrue(persisted.isPresent());
        assertEquals(persisted.get().type(), SubscriptionType.STREAM);
        // Propagated to every active segment via the segment-subscription admin endpoint.
        verify(scalableTopics, org.mockito.Mockito.times(INITIAL_SEGMENTS))
                .createSegmentSubscriptionAsync(anyString(), anyString());
    }

    @Test
    public void testCreateSubscriptionQueue() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-queue", SubscriptionType.QUEUE).get();

        Optional<SubscriptionMetadata> persisted =
                resources.getSubscriptionAsync(topicName, "sub-queue").get();
        assertTrue(persisted.isPresent());
        assertEquals(persisted.get().type(), SubscriptionType.QUEUE);
    }

    @Test
    public void testCreateSubscriptionIdempotent() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        // Second call should not fail even though metadata already exists.
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
    }

    @Test
    public void testDeleteSubscription() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        assertTrue(resources.getSubscriptionAsync(topicName, "sub-a").get().isPresent());

        controller.deleteSubscription("sub-a").get();
        assertFalse(resources.getSubscriptionAsync(topicName, "sub-a").get().isPresent());
        // Propagated a delete to every segment (all segments incl. any sealed ones).
        verify(scalableTopics, org.mockito.Mockito.atLeast(INITIAL_SEGMENTS))
                .deleteSegmentSubscriptionAsync(anyString(), anyString());
    }

    @Test
    public void testDeleteSubscriptionRemovesInMemoryCoordinator() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.STREAM, cnx).get();
        controller.onConsumerDisconnect("sub-a", "c1", cnx);

        controller.deleteSubscription("sub-a").get();
        // After delete, the persisted consumer entries should be gone.
        assertEquals(resources.listConsumersAsync(topicName, "sub-a").get().size(), 0);
    }

    @DataProvider
    public Object[][] registeredConsumerTypes() {
        return new Object[][]{{ScalableConsumerType.STREAM}, {ScalableConsumerType.CHECKPOINT}};
    }

    /** The refused delete changes nothing: the consumer stays registered, and the segments keep their cursors. */
    @Test(dataProvider = "registeredConsumerTypes")
    public void testDeleteSubscriptionRefusedWithConnectedConsumer(ScalableConsumerType type) throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("sub-a", "c1", 1L, type, cnx).get();

        assertDeleteRefused("sub-a");
        verify(scalableTopics, never()).deleteSegmentSubscriptionAsync(anyString(), anyString());
        assertThat(resources.getSubscriptionAsync(topicName, "sub-a").get()).isPresent();
        assertThat(resources.listConsumersAsync(topicName, "sub-a").get()).containsExactly("c1");

        controller.unregisterConsumer("sub-a", "c1", 1L, cnx).get();
        controller.deleteSubscription("sub-a").get();
        assertThat(resources.getSubscriptionAsync(topicName, "sub-a").get()).isEmpty();
    }

    /** The connection has closed, but the controller hasn't been told yet. */
    @Test
    public void testDeleteSubscriptionWithConsumerOnClosedConnection() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.CHECKPOINT, cnx).get();
        when(cnx.isActive()).thenReturn(false);

        controller.deleteSubscription("sub-a").get();

        assertThat(resources.listConsumersAsync(topicName, "sub-a").get()).isEmpty();
    }

    /**
     * A consumer that asked to leave doesn't hold back the delete if its registration couldn't be deleted: its client
     * doesn't ask again, and keeps the connection open for its other consumers. It does if it registers again.
     */
    @Test
    public void testDeleteSubscriptionAfterFailedUnregister() throws Exception {
        controller.close().get();
        resources = spy(resources);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("session expired")))
                .doReturn(FutureUtil.failedFuture(new MetadataStoreException("session expired")))
                .doCallRealMethod()
                .when(resources).unregisterConsumerAsync(topicName, "sub-a", "c1");
        controller = newController(topicName);
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.CHECKPOINT, cnx).get();
        assertThatThrownBy(() -> controller.unregisterConsumer("sub-a", "c1", 1L, cnx).get())
                .hasMessageContaining("session expired");

        controller.registerConsumer("sub-a", "c1", 2L, ScalableConsumerType.CHECKPOINT, cnx).get();
        assertDeleteRefused("sub-a");

        assertThatThrownBy(() -> controller.unregisterConsumer("sub-a", "c1", 2L, cnx).get())
                .hasMessageContaining("session expired");
        controller.deleteSubscription("sub-a").get();
        assertThat(resources.listConsumersAsync(topicName, "sub-a").get()).isEmpty();
    }

    private void assertDeleteRefused(String subscription) {
        assertThatThrownBy(() -> controller.deleteSubscription(subscription).get(5, TimeUnit.SECONDS))
                .cause().isInstanceOfSatisfying(RestException.class,
                        ex -> assertThat(ex.getResponse().getStatus()).isEqualTo(412));
    }

    /**
     * A segment that fails to delete the subscription fails the delete, once the other segments are done. Repeating
     * the delete completes it, although the subscription's record is gone: the cursor that is left is found.
     */
    @Test
    public void testDeleteSubscriptionReportsFailedSegmentAndCanBeRepeated() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        managedLedgers.put(managedLedgerOf(0), List.of("sub-a"));
        CompletableFuture<Void> lastSegment = new CompletableFuture<>();
        PulsarAdminException failure = new PulsarAdminException(
                new RuntimeException("not available"), "Segment not available", 503);
        when(scalableTopics.deleteSegmentSubscriptionAsync(backingTopicOf(0), "sub-a"))
                .thenReturn(CompletableFuture.failedFuture(failure))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.deleteSegmentSubscriptionAsync(backingTopicOf(3), "sub-a"))
                .thenReturn(lastSegment)
                .thenReturn(CompletableFuture.completedFuture(null));

        CompletableFuture<Void> delete = controller.deleteSubscription("sub-a");
        verify(scalableTopics, timeout(5000)).deleteSegmentSubscriptionAsync(backingTopicOf(3), "sub-a");
        assertThat(delete).as("waits for the other segments").isNotDone();
        lastSegment.complete(null);
        assertThatThrownBy(() -> delete.get(5, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(resources.hasSubscriptionRecordAsync(topicName, "sub-a").get()).isFalse();

        controller.deleteSubscription("sub-a").get(5, TimeUnit.SECONDS);

        for (int segment = 0; segment < INITIAL_SEGMENTS; segment++) {
            verify(scalableTopics, times(2)).deleteSegmentSubscriptionAsync(backingTopicOf(segment), "sub-a");
        }
    }

    /** A segment without the subscription counts as deleted. A legacy segment answers with 404 then. */
    @Test
    public void testDeleteSubscriptionMissingOnSegment() throws Exception {
        controller.initialize().get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        when(scalableTopics.deleteSegmentSubscriptionAsync(backingTopicOf(1), "sub-a"))
                .thenReturn(CompletableFuture.failedFuture(segmentSubscriptionNotFound()));

        controller.deleteSubscription("sub-a").get(5, TimeUnit.SECONDS);

        verify(scalableTopics).deleteSegmentSubscriptionAsync(backingTopicOf(1), "sub-a");
        assertThat(resources.getSubscriptionAsync(topicName, "sub-a").get()).isEmpty();
    }

    // --- splitSegment / mergeSegments ---

    @Test
    public void testSplitSegment() throws Exception {
        controller.initialize().get();
        // initialize() now eagerly creates the active segment topics for recovery —
        // ignore those when counting what splitSegment itself triggered.
        clearInvocations(scalableTopics);
        SegmentLayout before = controller.getLayout().get();
        long epochBefore = before.getEpoch();
        int activeBefore = before.getActiveSegments().size();

        SegmentLayout after = controller.splitSegment(0).get();

        assertEquals(after.getEpoch(), epochBefore + 1);
        assertEquals(after.getActiveSegments().size(), activeBefore + 1,
                "split produces two children in place of one active parent → net +1 active");
        // Admin API was used to create the two new child segments + terminate the parent.
        verify(scalableTopics, org.mockito.Mockito.times(2))
                .createSegmentAsync(anyString(), any());
        verify(scalableTopics, org.mockito.Mockito.times(1)).terminateSegmentAsync(anyString());
    }

    @Test
    public void testMergeSegments() throws Exception {
        controller.initialize().get();
        clearInvocations(scalableTopics);
        SegmentLayout before = controller.getLayout().get();
        long epochBefore = before.getEpoch();
        int activeBefore = before.getActiveSegments().size();

        // Segments 0 and 1 are adjacent by construction of createInitialMetadata.
        SegmentLayout after = controller.mergeSegments(0, 1).get();

        assertEquals(after.getEpoch(), epochBefore + 1);
        assertEquals(after.getActiveSegments().size(), activeBefore - 1,
                "merge fuses two active segments into one → net -1 active");
        verify(scalableTopics, org.mockito.Mockito.times(1))
                .createSegmentAsync(anyString(), any());
        verify(scalableTopics, org.mockito.Mockito.times(2)).terminateSegmentAsync(anyString());
    }

    /**
     * A QUEUE consumer subscribes to each segment's topic without registering its subscription on the scalable
     * topic. A split creates on the children every durable subscription of the parent, read from its managed-ledger
     * metadata, besides the registered ones, but not the compaction cursor nor the cursors that aren't
     * subscriptions. A reader's non-durable cursor has no metadata.
     */
    @Test
    public void testSplitCreatesParentSubscriptionsOnChildren() throws Exception {
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        controller.initialize().get();
        controller.createSubscription("stream-sub", SubscriptionType.STREAM).get();
        managedLedgers.put(managedLedgerOf(0), List.of("stream-sub", "queue-sub", "pulsar.replay", "pulsar.repl",
                Compactor.COMPACTION_SUBSCRIPTION, "pulsar.dedup", "pulsar.repl.remote-cluster", "pulsar.repl-shadow"));
        clearInvocations(scalableTopics);

        controller.splitSegment(0).get();

        verify(scalableTopics, times(2)).createSegmentAsync(anyString(),
                argThat(subs -> subs.size() == 4
                        && subs.containsAll(List.of("stream-sub", "queue-sub", "pulsar.replay", "pulsar.repl"))));
    }

    /** A merge creates on the child the durable subscriptions of both parents. */
    @Test
    public void testMergeCreatesParentSubscriptionsOnChild() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub-a", "queue-sub"));
        managedLedgers.put(managedLedgerOf(1), List.of("queue-sub-b", "queue-sub"));
        clearInvocations(scalableTopics);

        controller.mergeSegments(0, 1).get();

        verify(scalableTopics).createSegmentAsync(anyString(), argThat(subs -> subs.size() == 3
                && subs.containsAll(List.of("queue-sub-a", "queue-sub-b", "queue-sub"))));
    }

    /** A rebucket creates on its successor the durable subscriptions of the segment it replaces. */
    @Test
    public void testRebucketCreatesParentSubscriptionsOnSuccessor() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        clearInvocations(scalableTopics);

        controller.rebucketSegment(0, 2).get();

        verify(scalableTopics).createSegmentAsync(anyString(), eq(List.of("queue-sub")));
    }

    /**
     * A split creates a subscription on the children with the properties of its cursor on the parent, which a
     * consumer that comes back doesn't set again. Those without properties are created with the children's topics.
     */
    @Test
    public void testSplitCarriesSubscriptionPropertiesToChildren() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub", "plain-sub"));
        cursorProperties.put(managedLedgerOf(0) + "/queue-sub", Map.of("filter", "a"));
        clearInvocations(scalableTopics);

        controller.splitSegment(0).get();

        verify(scalableTopics, times(2)).createSegmentAsync(anyString(), eq(List.of("plain-sub")));
        verify(scalableTopics, times(2)).createSegmentSubscriptionAsync(anyString(), eq("queue-sub"),
                eq(Map.of("filter", "a")));
    }

    /**
     * The child of a merge gets the properties of a subscription from the parent with the lowest segment id that
     * has any, as a whole.
     */
    @Test
    public void testMergeTakesSubscriptionPropertiesOfTheLowestParentThatHasAny() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("differing", "only-in-1"));
        managedLedgers.put(managedLedgerOf(1), List.of("differing", "only-in-1"));
        cursorProperties.put(managedLedgerOf(0) + "/differing", Map.of("a", "0"));
        cursorProperties.put(managedLedgerOf(1) + "/differing", Map.of("a", "1", "b", "1"));
        cursorProperties.put(managedLedgerOf(1) + "/only-in-1", Map.of("c", "1"));
        clearInvocations(scalableTopics);

        controller.mergeSegments(0, 1).get();

        verify(scalableTopics).createSegmentAsync(anyString(), eq(List.of()));
        verify(scalableTopics).createSegmentSubscriptionAsync(anyString(), eq("differing"), eq(Map.of("a", "0")));
        verify(scalableTopics).createSegmentSubscriptionAsync(anyString(), eq("only-in-1"), eq(Map.of("c", "1")));
    }

    /** A split whose parent's subscription properties can't be read is given up before sealing the parent. */
    @Test
    public void testSplitChecksParentSubscriptionPropertiesFailClosed() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        cursorProperties.put(managedLedgerOf(0) + "/queue-sub", new MetadataStoreException("session expired"));
        clearInvocations(scalableTopics);

        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        verify(scalableTopics, never()).createSegmentAsync(anyString(), any());
        verify(scalableTopics, never()).terminateSegmentAsync(anyString());
        assertTrue(controller.getLayout().get().getAllSegments().get(0L).isActive(), "the parent keeps serving");
    }

    /**
     * The broker's internal cursor properties, such as the delayed-delivery bucket snapshots, stay with the parent:
     * the children get only the other properties, and a subscription that has only internal ones is created on them
     * without properties.
     */
    @Test
    public void testSplitDoesNotCarryInternalCursorPropertiesToChildren() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub", "delayed-sub"));
        cursorProperties.put(managedLedgerOf(0) + "/queue-sub",
                Map.of("filter", "a", DELAYED_BUCKET_KEY_PREFIX + "_1_10", "5"));
        cursorProperties.put(managedLedgerOf(0) + "/delayed-sub", Map.of(DELAYED_BUCKET_KEY_PREFIX + "_1_10", "5"));
        clearInvocations(scalableTopics);

        controller.splitSegment(0).get();

        verify(scalableTopics, times(2)).createSegmentAsync(anyString(), eq(List.of("delayed-sub")));
        verify(scalableTopics, times(2)).createSegmentSubscriptionAsync(anyString(), eq("queue-sub"),
                eq(Map.of("filter", "a")));
        verify(scalableTopics, never()).createSegmentSubscriptionAsync(anyString(), eq("delayed-sub"), anyMap());
    }

    /**
     * A subscription with properties isn't created on a child once the transition is no longer current, here because
     * the controller's term ended while the child's topic was being created.
     */
    @Test
    public void testSplitCreatesSubscriptionWithPropertiesOnlyWhileTheTransitionIsCurrent() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        cursorProperties.put(managedLedgerOf(0) + "/queue-sub", Map.of("filter", "a"));
        clearInvocations(scalableTopics);
        when(scalableTopics.createSegmentAsync(anyString(), any())).thenAnswer(invocation -> {
            controller.close();
            return CompletableFuture.completedFuture(null);
        });

        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        verify(scalableTopics).createSegmentAsync(anyString(), eq(List.of()));
        verify(scalableTopics, never()).createSegmentSubscriptionAsync(anyString(), anyString(), anyMap());
    }

    /**
     * A split whose parent's subscriptions can't be read is given up before sealing it, rather than creating the
     * children without them. A parent whose managed ledger is gone has no subscription. The segment stats aren't
     * read, so an owner whose cached layout lags doesn't matter.
     */
    @Test
    public void testSplitChecksParentSubscriptionsFailClosed() throws Exception {
        controller.initialize().get();
        managedLedgers.put(managedLedgerOf(0), new MetadataStoreException("session expired"));
        clearInvocations(scalableTopics);

        assertThrows(ExecutionException.class, () -> controller.splitSegment(0).get());
        verify(scalableTopics, never()).createSegmentAsync(anyString(), any());
        verify(scalableTopics, never()).terminateSegmentAsync(anyString());
        assertTrue(controller.getLayout().get().getAllSegments().get(0L).isActive(),
                "the parent keeps serving");

        managedLedgers.put(managedLedgerOf(0), NO_MANAGED_LEDGER);
        controller.splitSegment(0).get();
        verify(scalableTopics, times(2)).createSegmentAsync(anyString(), eq(List.of()));
        verify(scalableTopics, never()).getSegmentStatsAsync(anyString(), anyLong());
    }

    /**
     * A new leader that replays a transition which a previous leader reserved but didn't start sealing creates the
     * source's durable subscriptions on the children.
     */
    @Test
    public void testTakeoverOfAnUnsealedTransitionCreatesSourceSubscriptionsOnChildren() throws Exception {
        ScalableTopicMetadata before = readMetadata();
        reserveSplit(before, 0);
        managedLedgers.put(managedLedgerOf(before.getSegments().get(0L)), List.of("queue-sub"));

        controller.initialize().get(10, TimeUnit.SECONDS);

        assertThat(readMetadata().getPendingLayoutTransition()).isNull();
        verify(scalableTopics, times(2)).createSegmentAsync(anyString(), eq(List.of("queue-sub")));
    }

    /**
     * Once a transition is marked sealing, its successors were created with their subscriptions: a new leader
     * completes it without reading the sources' subscriptions again, so a source it can't read doesn't hold it.
     */
    @Test
    public void testTakeoverOfASealingTransitionDoesNotReadSourceSubscriptionsAgain() throws Exception {
        ScalableTopicMetadata before = readMetadata();
        PendingLayoutTransition plan = reserveSplit(before, 0);
        resources.markLayoutTransitionSealingAsync(topicName, plan, () -> true).get(10, TimeUnit.SECONDS);
        managedLedgers.put(managedLedgerOf(before.getSegments().get(0L)),
                new MetadataStoreException("session expired"));

        controller.initialize().get(10, TimeUnit.SECONDS);

        ScalableTopicMetadata after = readMetadata();
        assertThat(after.getPendingLayoutTransition()).isNull();
        assertThat(after.getEpoch()).isEqualTo(before.getEpoch() + 1);
        verify(managedLedgerFactory, never()).getCursorPropertiesAsync(anyString(), anyString());
        for (long child : plan.replacements().keySet()) {
            if (!plan.sources().containsKey(child)) {
                verify(scalableTopics, atLeastOnce()).createSegmentAsync(
                        SegmentTopicName.backingTopicName(topicName, after.getSegments().get(child)), List.of());
            }
        }
    }

    @Test
    public void testSplitSegmentPropagatesToRegisteredConsumer() throws Exception {
        controller.initialize().get();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();

        SegmentLayout after = controller.splitSegment(0).get();
        // consumer still owns everything after split (single consumer).
        assertEquals(after.getActiveSegments().size(), INITIAL_SEGMENTS + 1);
    }

    // --- getStats ---

    @Test
    public void testGetStatsBaseline() throws Exception {
        controller.initialize().get();
        ScalableTopicStats stats = controller.getStats().get();

        assertEquals(stats.getLayout().getEpoch(), 0);
        assertEquals(stats.getLayout().getSegments().size(), INITIAL_SEGMENTS);
        // Every segment's stats were collected through the admin endpoint and folded in.
        for (ScalableTopicStats.LayoutSegment segment : stats.getLayout().getSegments().values()) {
            assertTrue(segment.isActive());
            assertEquals(segment.getOwnerBroker(), "segment-owner");
        }
        assertEquals(stats.getMsgRateIn(), 1.5 * INITIAL_SEGMENTS);
        verify(scalableTopics, times(INITIAL_SEGMENTS)).getSegmentStatsAsync(eq(topicName.toString()), anyLong());
        // No subscriptions or producers yet.
        assertTrue(stats.getSubscriptions().isEmpty());
        assertTrue(stats.getProducers().isEmpty());
    }

    @Test
    public void testGetStatsAfterSplitAndSubscriptions() throws Exception {
        controller.initialize().get();
        controller.splitSegment(0).get();
        controller.createSubscription("sub-a", SubscriptionType.STREAM).get();
        controller.createSubscription("sub-b", SubscriptionType.QUEUE).get();
        controller.registerConsumer("sub-a", "c1", 1L, ScalableConsumerType.STREAM, openCnx()).get();
        TransportCnx c2Cnx = openCnx();
        controller.registerConsumer("sub-a", "c2", 2L, ScalableConsumerType.STREAM, c2Cnx).get();
        // c2 drops its connection: within the grace period it stays registered, disconnected.
        controller.onConsumerDisconnect("sub-a", "c2", c2Cnx);

        ScalableTopicStats stats = controller.getStats().get();

        Map<Long, ScalableTopicStats.LayoutSegment> segments = stats.getLayout().getSegments();
        assertEquals(stats.getLayout().getEpoch(), 1);
        assertEquals(segments.size(), INITIAL_SEGMENTS + 2,
                "split adds two children, keeps parent as sealed");
        assertEquals(segments.values().stream().filter(ScalableTopicStats.LayoutSegment::isSealed).count(), 1);

        // The DAG edges of the split are reported on both sides.
        long child1 = INITIAL_SEGMENTS;
        long child2 = INITIAL_SEGMENTS + 1;
        ScalableTopicStats.LayoutSegment parent = segments.get(0L);
        assertTrue(parent.isSealed());
        assertEquals(parent.getChildIds(), List.of(child1, child2));
        assertEquals(segments.get(child1).getParentIds(), List.of(0L));
        assertTrue(segments.get(child2).isActive());

        assertEquals(stats.getSubscriptions().keySet(), Set.of("sub-a", "sub-b"));
        ScalableTopicStats.SubscriptionStats subA = stats.getSubscriptions().get("sub-a");
        assertEquals(subA.getType(), ScalableSubscriptionType.STREAM);
        assertEquals(subA.getConsumers().size(), 2);
        Map<String, ScalableTopicStats.ConsumerStats> byName = new HashMap<>();
        Set<Long> assigned = new HashSet<>();
        for (ScalableTopicStats.ConsumerStats consumer : subA.getConsumers()) {
            byName.put(consumer.getConsumerName(), consumer);
            assigned.addAll(consumer.getSegmentIds());
        }
        assertTrue(byName.get("c1").isConnected());
        assertFalse(byName.get("c2").isConnected(), "a consumer in its grace period is listed as disconnected");
        assertTrue(assigned.containsAll(List.of(1L, 2L, 3L)),
                "the untouched active segments are assigned across the consumers, got " + assigned);

        ScalableTopicStats.SubscriptionStats subB = stats.getSubscriptions().get("sub-b");
        assertEquals(subB.getType(), ScalableSubscriptionType.QUEUE);
        assertTrue(subB.getConsumers().isEmpty());
    }

    /** The backing topic name of a segment of the test topic, as the controller computes it. */
    private String backingTopicOf(long segmentId) throws Exception {
        return SegmentTopicName.backingTopicName(topicName,
                controller.getLayout().get().getAllSegments().get(segmentId));
    }

    @Test
    public void testGetStatsReadsLocallyOwnedSegmentsDirectly() throws Exception {
        controller.initialize().get();
        // Segment 1 is owned by this broker: its stats are read from the loaded topic, and
        // the admin endpoint is not involved for it.
        String local = backingTopicOf(1);
        when(namespaceService.isServiceUnitOwnedAsync(TopicName.get(local)))
                .thenReturn(CompletableFuture.completedFuture(true));
        Topic localTopic = mock(Topic.class);
        TopicStatsImpl localStats = new TopicStatsImpl();
        localStats.ownerBroker = BROKER_ID;
        localStats.msgRateIn = 7;
        doReturn(CompletableFuture.completedFuture(localStats))
                .when(localTopic).asyncGetStats(any(GetStatsOptions.class));
        when(brokerService.getTopicIfExists(local))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(localTopic)));

        ScalableTopicStats stats = controller.getStats().get();

        assertEquals(stats.getLayout().getSegments().get(1L).getOwnerBroker(), BROKER_ID);
        assertEquals(stats.getLayout().getSegments().get(0L).getOwnerBroker(), "segment-owner");
        assertEquals(stats.getMsgRateIn(), 7 + 1.5 * (INITIAL_SEGMENTS - 1));
        verify(scalableTopics, never()).getSegmentStatsAsync(topicName.toString(), 1L);
        verify(scalableTopics, times(INITIAL_SEGMENTS - 1))
                .getSegmentStatsAsync(eq(topicName.toString()), anyLong());
    }

    @Test
    public void testGetStatsToleratesSegmentFetchFailures() throws Exception {
        controller.initialize().get();
        String topic = topicName.toString();
        // Segment 0: the owner says the backing topic doesn't exist (never materialized or
        // already pruned). Segment 1: the owner is unreachable. Segment 2: owned here but not
        // loaded. Segment 3: healthy.
        when(scalableTopics.getSegmentStatsAsync(topic, 0L))
                .thenReturn(FutureUtil.failedFuture(new PulsarAdminException.NotFoundException(
                        new RuntimeException("gone"), "Segment topic not found", 404)));
        when(scalableTopics.getSegmentStatsAsync(topic, 1L))
                .thenReturn(FutureUtil.failedFuture(new RuntimeException("connection refused")));
        when(namespaceService.isServiceUnitOwnedAsync(TopicName.get(backingTopicOf(2))))
                .thenReturn(CompletableFuture.completedFuture(true));

        ScalableTopicStats stats = controller.getStats().get();

        Map<Long, ScalableTopicStats.LayoutSegment> segments = stats.getLayout().getSegments();
        assertEquals(segments.size(), INITIAL_SEGMENTS, "every segment keeps its layout entry");
        for (long id : List.of(0L, 1L, 2L)) {
            assertNull(segments.get(id).getOwnerBroker(), "segment " + id + " has no stats, so no owner");
            assertEquals(segments.get(id).getState(), "ACTIVE");
        }
        assertEquals(segments.get(3L).getOwnerBroker(), "segment-owner");
        assertEquals(stats.getMsgRateIn(), 1.5, "only the healthy segment contributes to the aggregates");
    }

    @DataProvider
    public Object[][] policyReadFailures() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "policyReadFailures")
    public void testGetStatsToleratesPolicyReadFailure(boolean namespaceFailure) throws Exception {
        installGcMocks(-1);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicAutoScaleEnabled(true);
        when(pulsar.getConfig()).thenReturn(config);
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        controller.createSubscription("stats-sub", SubscriptionType.QUEUE).get();
        resources.reportSegmentLoadAsync(topicName, 0, new SegmentLoadStats(11, 22, 33, 44)).get();
        var namespaces = pulsar.getPulsarResources().getNamespaceResources();
        var namespacePolicies = namespaces.getPoliciesAsync(topicName.getNamespaceObject()).get();
        var metadata = resources.getScalableTopicMetadataAsync(topicName).get();
        IllegalStateException readFailure = new IllegalStateException("policy read failed");
        if (namespaceFailure) {
            when(namespaces.getPoliciesAsync(topicName.getNamespaceObject()))
                    .thenReturn(CompletableFuture.failedFuture(readFailure));
        } else {
            doReturn(CompletableFuture.failedFuture(readFailure))
                    .when(resources).getScalableTopicMetadataAsync(topicName);
        }
        clearInvocations(scalableTopics);

        ScalableTopicStats stats = controller.getStats().get(10, TimeUnit.SECONDS);
        assertThat(stats.getAutoScale().getPolicy()).as("optional policy read failure omits only the policy").isNull();
        assertThat(stats.getControllerBroker()).isEqualTo(BROKER_ID);
        assertThat(stats.getLayout().getSegments()).hasSize(INITIAL_SEGMENTS);
        assertThat(stats.getMsgRateIn()).isEqualTo(1.5 * INITIAL_SEGMENTS);
        assertThat(stats.getSubscriptions()).containsKey("stats-sub");
        assertThat(stats.getLayout().getSegments().get(0L).getLoad().getMsgRateIn()).isEqualTo(11);
        verify(scalableTopics, times(INITIAL_SEGMENTS)).getSegmentStatsAsync(eq(topicName.toString()), anyLong());

        // Best-effort policy collection belongs only to stats, not the evaluator's operational path.
        assertThatThrownBy(() -> controller.evaluateAutoScaleForTest().get(10, TimeUnit.SECONDS))
                .hasCause(readFailure);
        verify(scalableTopics, never()).terminateSegmentAsync(anyString());
        verify(scalableTopics, never()).createSegmentAsync(anyString(), any());

        if (namespaceFailure) {
            when(namespaces.getPoliciesAsync(topicName.getNamespaceObject()))
                    .thenReturn(CompletableFuture.completedFuture(namespacePolicies));
        } else {
            doReturn(CompletableFuture.completedFuture(metadata))
                    .when(resources).getScalableTopicMetadataAsync(topicName);
        }
        assertThat(controller.getStats().get(10, TimeUnit.SECONDS).getAutoScale().getPolicy())
                .as("policy collection recovers on the next request").isNotNull();
    }

    // --- createInitialMetadata ---

    @Test
    public void testCreateInitialMetadataDefaults() {
        ScalableTopicMetadata md = ScalableTopicController.createInitialMetadata(4, 4, Map.of());
        assertEquals(md.getEpoch(), 0);
        assertEquals(md.getNextSegmentId(), 4);
        assertEquals(md.getSegments().size(), 4);
    }

    @Test
    public void testCreateInitialMetadataRejectsZeroSegments() {
        assertThrows(IllegalArgumentException.class,
                () -> ScalableTopicController.createInitialMetadata(0, 4, Map.of()));
    }

    // --- close / lifecycle ---

    @Test
    public void testCloseReleasesLeadership() throws Exception {
        controller.initialize().get();
        assertTrue(controller.isLeader());
        controller.close().get();
        // Replace with null so the teardown doesn't close it again.
        controller = null;

        // A fresh controller can become leader now.
        ScalableTopicController second = newController(topicName);
        try {
            second.initialize().get();
            assertTrue(second.isLeader());
        } finally {
            second.close().join();
        }
    }

    // --- Seek subscription / clear backlog ---

    /**
     * The seek path classifies each segment by its {@code [createdAtMs, sealedAtMs)} window
     * against the requested timestamp. With 3 segments — one sealed entirely before the
     * timestamp, one straddling, and one created entirely after — we expect:
     * <ul>
     *   <li>Sealed-and-old segment: skip-all admin call (cursor → end).</li>
     *   <li>Straddling segment: seek admin call with the requested timestamp.</li>
     *   <li>Created-after segment: seek admin call with timestamp 0 (i.e. earliest).</li>
     * </ul>
     */
    @Test
    public void testSeekSubscriptionDispatchesPerSegmentByTimestamp() throws Exception {
        // Build a custom metadata with three segments at specific timestamps.
        long t0 = 1_000_000L;
        long t1 = 2_000_000L;
        long t2 = 3_000_000L;
        long t3 = 4_000_000L;
        // Segment 0: created at t0, sealed at t1 (entirely before tSeek).
        // Segment 1: created at t1, still active (straddles tSeek).
        // Segment 2: created at t3, still active (entirely after tSeek).
        long tSeek = t2;

        org.apache.pulsar.common.scalable.SegmentInfo seg0 = new org.apache.pulsar.common.scalable.SegmentInfo(
                0L,
                org.apache.pulsar.common.scalable.HashRange.of(0x0000, 0x3FFF),
                org.apache.pulsar.common.scalable.SegmentState.SEALED,
                List.of(), List.of(3L),
                /*createdAtEpoch*/ 0, /*sealedAtEpoch*/ 1,
                /*createdAtMs*/ t0, /*sealedAtMs*/ t1, null, /*entryBucketSplits*/ List.of());
        org.apache.pulsar.common.scalable.SegmentInfo seg1 = new org.apache.pulsar.common.scalable.SegmentInfo(
                1L,
                org.apache.pulsar.common.scalable.HashRange.of(0x4000, 0x7FFF),
                org.apache.pulsar.common.scalable.SegmentState.ACTIVE,
                List.of(), List.of(),
                0, -1, t1, -1, null, /*entryBucketSplits*/ List.of());
        org.apache.pulsar.common.scalable.SegmentInfo seg2 = new org.apache.pulsar.common.scalable.SegmentInfo(
                2L,
                org.apache.pulsar.common.scalable.HashRange.of(0x8000, 0xFFFF),
                org.apache.pulsar.common.scalable.SegmentState.ACTIVE,
                List.of(), List.of(),
                0, -1, t3, -1, null, /*entryBucketSplits*/ List.of());

        TopicName seekTopic = TopicName.get("topic://tenant/ns/seek-topic");
        ScalableTopicMetadata md = ScalableTopicMetadata.builder()
                .epoch(2).nextSegmentId(4)
                .segments(java.util.Map.of(0L, seg0, 1L, seg1, 2L, seg2))
                .properties(java.util.Map.of())
                .build();
        resources.createScalableTopicAsync(seekTopic, md).get();
        resources.createSubscriptionAsync(seekTopic, "sub-a", SubscriptionType.STREAM).get();
        ScalableTopicController c = new ScalableTopicController(
                seekTopic, resources, brokerService, coordinationService);
        try {
            // Stub the segment-aware admin calls.
            when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                    .thenReturn(CompletableFuture.completedFuture(null));

            c.initialize().get();
            c.seekSubscription("sub-a", tSeek).get();

            // Sealed-old segment: skip-all admin call once.
            verify(scalableTopics, org.mockito.Mockito.times(1))
                    .clearSegmentSubscriptionBacklogAsync(anyString(), org.mockito.ArgumentMatchers.eq("sub-a"));

            // Two seek calls: one for the straddling segment (t == tSeek), one for the
            // created-after segment (t == 0 because seg2.createdAtMs >= tSeek).
            org.mockito.ArgumentCaptor<Long> tsCaptor = org.mockito.ArgumentCaptor.forClass(Long.class);
            verify(scalableTopics, org.mockito.Mockito.times(2))
                    .seekSegmentSubscriptionAsync(anyString(),
                            org.mockito.ArgumentMatchers.eq("sub-a"),
                            tsCaptor.capture());
            java.util.List<Long> sentTs = tsCaptor.getAllValues();
            assertTrue(sentTs.contains(tSeek), "expected straddling segment to receive tSeek");
            assertTrue(sentTs.contains(0L), "expected created-after segment to receive 0");
        } finally {
            c.close().join();
        }
    }

    /** Clear-backlog dispatches skip-all to every segment in the DAG. */
    @Test
    public void testClearBacklogDispatchesSkipAllToEverySegment() throws Exception {
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        controller.initialize().get();

        controller.clearBacklog("sub-a").get();
        // INITIAL_SEGMENTS active segments, no sealed ones in the baseline → exactly N calls.
        verify(scalableTopics, org.mockito.Mockito.times(INITIAL_SEGMENTS))
                .clearSegmentSubscriptionBacklogAsync(anyString(),
                        org.mockito.ArgumentMatchers.eq("sub-a"));
    }

    private static PulsarAdminException.NotFoundException segmentSubscriptionNotFound() {
        return new PulsarAdminException.NotFoundException(
                new RuntimeException("Subscription not found"), "Subscription not found", 404);
    }

    private static void assertNotFound(CompletableFuture<?> future) {
        Throwable cause = FutureUtil.unwrapCompletionException(
                org.testng.Assert.expectThrows(ExecutionException.class, future::get));
        assertThat(cause).isInstanceOf(RestException.class);
        assertThat(((RestException) cause).getResponse().getStatus()).isEqualTo(404);
    }

    /**
     * A missing subscription is answered with 404 rather than silently succeeding, and no
     * segment cursor is materialised.
     */
    @Test
    public void testMissingSubscriptionIsNotFound() throws Exception {
        controller.initialize().get();

        assertNotFound(controller.seekSubscription("missing", System.currentTimeMillis()));
        assertNotFound(controller.clearBacklog("missing"));
        assertNotFound(controller.deleteSubscription("missing"));

        verify(scalableTopics, never()).seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong());
        verify(scalableTopics, never()).clearSegmentSubscriptionBacklogAsync(anyString(), anyString());
        verify(scalableTopics, never()).createSegmentSubscriptionAsync(anyString(), anyString());
        verify(scalableTopics, never()).deleteSegmentSubscriptionAsync(anyString(), anyString());
        assertThat(resources.getSubscriptionAsync(topicName, "missing").get()).isEmpty();
    }

    /**
     * A 404 from a segment of an existing subscription creates the missing cursor there and
     * retries the seek at the requested position instead of skipping the segment.
     */
    @Test
    public void testSeekCreatesMissingSegmentCursorAtRequestedTimestamp() throws Exception {
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        controller.initialize().get();
        long timestampMs = System.currentTimeMillis() + 60_000L;
        Set<String> created = ConcurrentHashMap.newKeySet();
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    created.add(invocation.getArgument(0));
                    return CompletableFuture.completedFuture(null);
                });
        when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                .thenAnswer(invocation -> created.contains(invocation.<String>getArgument(0))
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(segmentSubscriptionNotFound()));

        controller.seekSubscription("sub-a", timestampMs).get();

        verify(scalableTopics, times(INITIAL_SEGMENTS))
                .createSegmentSubscriptionAsync(anyString(), eq("sub-a"));
        verify(scalableTopics, times(INITIAL_SEGMENTS * 2))
                .seekSegmentSubscriptionAsync(anyString(), eq("sub-a"), eq(timestampMs));
    }

    /**
     * A 404 from a segment of an existing subscription creates the missing cursor there and
     * retries clear-backlog so the new cursor advances to the end.
     */
    @Test
    public void testClearBacklogCreatesMissingSegmentCursors() throws Exception {
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        controller.initialize().get();
        Set<String> created = ConcurrentHashMap.newKeySet();
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    created.add(invocation.getArgument(0));
                    return CompletableFuture.completedFuture(null);
                });
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenAnswer(invocation -> created.contains(invocation.<String>getArgument(0))
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(segmentSubscriptionNotFound()));

        controller.clearBacklog("sub-a").get();

        verify(scalableTopics, times(INITIAL_SEGMENTS))
                .createSegmentSubscriptionAsync(anyString(), eq("sub-a"));
        verify(scalableTopics, times(INITIAL_SEGMENTS * 2))
                .clearSegmentSubscriptionBacklogAsync(anyString(), eq("sub-a"));
    }

    /**
     * A QUEUE consumer's subscription has no scalable-topic record, only cursors on the
     * segment topics. It still exists for seek, clear-backlog and delete.
     */
    @Test
    public void testRecordlessQueueSubscriptionExistsThroughSegmentCursors() throws Exception {
        controller.initialize().get();
        assertThat(resources.getSubscriptionAsync(topicName, "queue-sub").get()).isEmpty();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        String segmentWithCursor = backingTopicOf(0);
        Set<String> created = ConcurrentHashMap.newKeySet();
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    created.add(invocation.getArgument(0));
                    return CompletableFuture.completedFuture(null);
                });
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    String segment = invocation.getArgument(0);
                    return segment.equals(segmentWithCursor) || created.contains(segment)
                            ? CompletableFuture.completedFuture(null)
                            : CompletableFuture.failedFuture(segmentSubscriptionNotFound());
                });

        controller.clearBacklog("queue-sub").get();

        verify(scalableTopics, times(INITIAL_SEGMENTS - 1))
                .createSegmentSubscriptionAsync(anyString(), eq("queue-sub"));
        // Delete must accept the recordless subscription and clean up every segment cursor.
        controller.deleteSubscription("queue-sub").get();
        verify(scalableTopics).deleteSegmentSubscriptionAsync(eq(segmentWithCursor), eq("queue-sub"));
    }

    @Test
    public void testRecordlessSubscriptionSurvivesOneUnreadableSegmentLedger() throws Exception {
        controller.initialize().get();
        String segmentWithCursor = backingTopicOf(0);
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        managedLedgers.put(managedLedgerOf(1),
                new org.apache.pulsar.metadata.api.MetadataStoreException("metadata store read failed"));
        Set<String> created = ConcurrentHashMap.newKeySet();
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    created.add(invocation.getArgument(0));
                    return CompletableFuture.completedFuture(null);
                });
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    String segment = invocation.getArgument(0);
                    return segment.equals(segmentWithCursor) || created.contains(segment)
                            ? CompletableFuture.completedFuture(null)
                            : CompletableFuture.failedFuture(segmentSubscriptionNotFound());
                });
        when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                .thenAnswer(invocation -> {
                    String segment = invocation.getArgument(0);
                    return segment.equals(segmentWithCursor) || created.contains(segment)
                            ? CompletableFuture.completedFuture(null)
                            : CompletableFuture.failedFuture(segmentSubscriptionNotFound());
                });

        controller.clearBacklog("queue-sub").get(5, TimeUnit.SECONDS);
        controller.seekSubscription("queue-sub", System.currentTimeMillis()).get(5, TimeUnit.SECONDS);

        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub"));
        controller.deleteSubscription("queue-sub").get(5, TimeUnit.SECONDS);
        verify(scalableTopics).deleteSegmentSubscriptionAsync(eq(segmentWithCursor), eq("queue-sub"));
    }

    @Test
    public void testConcurrentSeekDoesNotResurrectCursorAfterDelete() throws Exception {
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        controller.initialize().get();
        Set<String> created = ConcurrentHashMap.newKeySet();
        CompletableFuture<Void> createGate = new CompletableFuture<>();
        AtomicInteger createCalls = new AtomicInteger();
        when(scalableTopics.createSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    String segment = invocation.getArgument(0);
                    createCalls.incrementAndGet();
                    return createGate.thenApply(__ -> {
                        created.add(segment);
                        return null;
                    });
                });
        when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                .thenAnswer(invocation -> created.contains(invocation.<String>getArgument(0))
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(segmentSubscriptionNotFound()));
        when(scalableTopics.deleteSegmentSubscriptionAsync(anyString(), anyString()))
                .thenAnswer(invocation -> {
                    created.remove(invocation.<String>getArgument(0));
                    return CompletableFuture.completedFuture(null);
                });

        CompletableFuture<Void> seek = controller.seekSubscription("sub-a", System.currentTimeMillis());
        Awaitility.await().until(() -> createCalls.get() == INITIAL_SEGMENTS);
        CompletableFuture<Void> delete = controller.deleteSubscription("sub-a");
        Awaitility.await().during(200, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> !delete.isDone());
        createGate.complete(null);

        seek.get(5, TimeUnit.SECONDS);
        delete.get(5, TimeUnit.SECONDS);
        assertThat(created).isEmpty();
    }

    /**
     * 503 from the segment endpoint == "topic not loaded yet". This is a transient
     * unload (e.g. ownership churn); the controller MUST surface it so the caller can
     * retry the parent-level operation, instead of silently skipping segments.
     */
    @Test
    public void testSeekPropagates503TransientUnload() throws Exception {
        org.apache.pulsar.client.admin.PulsarAdminException unavailable =
                new org.apache.pulsar.client.admin.PulsarAdminException(
                        new RuntimeException("Service Unavailable"),
                        "Segment topic not loaded", 503);
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                .thenReturn(CompletableFuture.failedFuture(unavailable));
        controller.initialize().get();

        java.util.concurrent.ExecutionException ex =
                org.testng.Assert.expectThrows(java.util.concurrent.ExecutionException.class,
                        () -> controller.seekSubscription("sub-a", System.currentTimeMillis()).get());
        Throwable cause = ex.getCause() instanceof java.util.concurrent.CompletionException
                ? ex.getCause().getCause() : ex.getCause();
        assertTrue(cause instanceof org.apache.pulsar.client.admin.PulsarAdminException,
                "expected 503 PulsarAdminException to propagate, got " + cause);
    }

    /** Same contract as seek: 503 from a per-segment clear-backlog must propagate. */
    @Test
    public void testClearBacklogPropagates503TransientUnload() throws Exception {
        org.apache.pulsar.client.admin.PulsarAdminException unavailable =
                new org.apache.pulsar.client.admin.PulsarAdminException(
                        new RuntimeException("Service Unavailable"),
                        "Segment topic not loaded", 503);
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(unavailable));
        controller.initialize().get();

        java.util.concurrent.ExecutionException ex =
                org.testng.Assert.expectThrows(java.util.concurrent.ExecutionException.class,
                        () -> controller.clearBacklog("sub-a").get());
        Throwable cause = ex.getCause() instanceof java.util.concurrent.CompletionException
                ? ex.getCause().getCause() : ex.getCause();
        assertTrue(cause instanceof org.apache.pulsar.client.admin.PulsarAdminException,
                "expected 503 PulsarAdminException to propagate, got " + cause);
    }

    // --- Sealed-segment GC ---

    /**
     * After a split, the parent is sealed; with no live subscriptions and a small
     * configured retention the GC tick should prune the parent from the layout and
     * delete its backing topic.
     */
    @Test
    public void testGcTickPrunesDrainedSealedSegmentPastRetention() throws Exception {
        // Inject GC-related mocks (topic-policies + namespace policies + delete).
        installGcMocks(/* nsRetentionMinutes */ 1);

        // Use a controllable clock so we can fast-forward past the retention window.
        long startMs = 1_700_000_000_000L;
        AdjustableClock clock = new AdjustableClock(startMs);
        if (controller != null) {
            controller.close().join();
        }
        controller = newControllerWithClock(topicName, clock,
                java.time.Duration.ofHours(1)); // GC interval irrelevant — we drive ticks manually
        controller.initialize().get();

        int sealedBefore = controller.sealedSegmentCount();
        // Split segment 0 → seg 0 sealed at startMs, children created at startMs.
        controller.splitSegment(0).get();
        assertEquals(controller.sealedSegmentCount(), sealedBefore + 1);

        // Give the doomed segment a load record, as the owning broker's reporter would.
        resources.reportSegmentLoadAsync(topicName, 0,
                new org.apache.pulsar.common.scalable.SegmentLoadStats(1, 1, 1, 1)).get();

        // Tick at the seal time — retention not yet elapsed; nothing pruned.
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "tick within retention window must not prune");

        // Fast-forward past 1 minute; tick should now prune segment 0.
        clock.set(startMs + java.util.concurrent.TimeUnit.MINUTES.toMillis(1) + 1_000L);
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "tick past retention must prune the sealed segment");
        // Backing topic delete was issued via the segment-aware admin call.
        verify(scalableTopics).deleteSegmentAsync(anyString(), anyBoolean());
        verify(metrics).recordOperation(eq("prune"), eq("auto"), eq("success"), anyDouble());
        // The pruned segment's load record is deleted along with it.
        assertFalse(resources.getSegmentLoadAsync(topicName, 0).get().isPresent(),
                "prune must delete the segment's load record");
    }

    /**
     * If retention is set to "keep forever" (negative value), the GC tick is a no-op
     * even for sealed + drained segments.
     */
    @Test
    public void testGcTickRespectsKeepForeverRetention() throws Exception {
        installGcMocks(/* nsRetentionMinutes */ -1);

        long now = 1_700_000_000_000L;
        if (controller != null) {
            controller.close().join();
        }
        java.time.Clock fixed = java.time.Clock.fixed(
                java.time.Instant.ofEpochMilli(now + 365L * 86_400_000L),
                java.time.ZoneOffset.UTC);
        controller = newControllerWithClock(topicName, fixed, java.time.Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get();

        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "negative retention must keep sealed segments forever");
    }

    /** With no local topic retention, a global topic retention applies ahead of the namespace's. */
    @Test
    public void testGcTickUsesGlobalTopicRetentionWhenNoLocal() throws Exception {
        installGcMocks(/* nsRetentionMinutes */ -1, null, new RetentionPolicies(1, -1));
        long startMs = 1_700_000_000_000L;
        AdjustableClock clock = new AdjustableClock(startMs);
        if (controller != null) {
            controller.close().join();
        }
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get();

        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "tick within the global retention window must not prune");

        clock.set(startMs + TimeUnit.MINUTES.toMillis(1) + 1_000L);
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "tick past the global retention must prune the sealed segment");
    }

    /** A local topic retention overrides the global one, even when it keeps forever. */
    @Test
    public void testGcTickLocalTopicRetentionOverridesGlobal() throws Exception {
        installGcMocks(/* nsRetentionMinutes */ 1, new RetentionPolicies(-1, -1),
                new RetentionPolicies(1, -1));
        long startMs = 1_700_000_000_000L;
        AdjustableClock clock = new AdjustableClock(startMs);
        if (controller != null) {
            controller.close().join();
        }
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get();

        clock.set(startMs + TimeUnit.HOURS.toMillis(1));
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "local keep-forever retention must win over the global one");
    }

    @DataProvider(name = "replicatorPrefixSubscriptions")
    public Object[][] replicatorPrefixSubscriptions() {
        return new Object[][] {
                {"pulsar.repl", "pulsar.replay"},
                {"pulsar.repl", "pulsar.repl"},
                {"custom-repl", "custom-replay"}
        };
    }

    @Test(dataProvider = "replicatorPrefixSubscriptions")
    public void testGcKeepsSubscriptionOverlappingReplicatorPrefix(String prefix, String subscription)
            throws Exception {
        installGcMocks(0);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setReplicatorPrefix(prefix);
        when(pulsar.getConfig()).thenReturn(config);
        controller.initialize().get();
        controller.splitSegment(0).get();
        managedLedgers.put(managedLedgerOf(0), List.of(subscription, prefix + ".remote-cluster", prefix + "-shadow"));
        SegmentTopicStats stats = segmentTopicStats();
        stats.getSubscriptions().put(subscription, subscriptionStats(10));
        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(CompletableFuture.completedFuture(stats));

        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a user subscription sharing the replicator prefix must keep its backlog");
        verify(scalableTopics, never()).deleteSegmentAsync(anyString(), anyBoolean());

        stats.getSubscriptions().get(subscription).setMsgBacklog(0);
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a replication cursor must not prevent pruning after the user subscription drains");
        verify(scalableTopics).deleteSegmentAsync(anyString(), anyBoolean());
    }

    /**
     * A QUEUE consumer subscribes to each segment's topic without registering its subscription on the
     * scalable topic. The GC keeps a sealed segment while such a subscription has a backlog on it, also
     * when the topic hasn't loaded its cursor (as with lazy cursor recovery), and prunes it once every
     * durable subscription has drained it. The non-durable cursor of a reader, the compaction cursor and
     * the cursors that aren't subscriptions don't hold it.
     */
    @Test
    public void testGcTickKeepsSegmentWithBacklogOfUnregisteredSubscription() throws Exception {
        installGcMocks(0);
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        controller.initialize().get();
        controller.splitSegment(0).get();
        managedLedgers.put(managedLedgerOf(0), List.of("queue-sub", "lazily-recovered-sub",
                Compactor.COMPACTION_SUBSCRIPTION, "pulsar.dedup", "pulsar.repl.remote-cluster"));
        SegmentTopicStats stats = segmentTopicStats();
        stats.getSubscriptions().put("queue-sub", subscriptionStats(10));
        stats.getSubscriptions().put("reader-sub", subscriptionStats(10));
        stats.getSubscriptions().put(Compactor.COMPACTION_SUBSCRIPTION, subscriptionStats(10));
        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(CompletableFuture.completedFuture(stats));

        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a subscription with a backlog on the sealed segment must keep it");

        stats.getSubscriptions().get("queue-sub").setMsgBacklog(0);
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a durable subscription missing from the stats must keep the sealed segment");
        verify(scalableTopics, never()).deleteSegmentAsync(anyString(), anyBoolean());

        stats.getSubscriptions().put("lazily-recovered-sub", subscriptionStats(0));
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "once every durable subscription drained the sealed segment, the GC prunes it");
        verify(scalableTopics).deleteSegmentAsync(anyString(), anyBoolean());
    }

    /**
     * The GC keeps a sealed segment whose topic exists but whose subscriptions it can't read, also when the
     * segment's owner answers 404 because its cached layout doesn't have the segment yet. It prunes a segment
     * whose managed ledger is gone.
     */
    @Test
    public void testGcTickChecksSegmentSubscriptionsFailClosed() throws Exception {
        installGcMocks(0);
        controller.initialize().get();
        controller.splitSegment(0).get();
        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(FutureUtil.failedFuture(new RuntimeException("connection refused")));
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a segment whose subscriptions can't be read must be kept");

        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(FutureUtil.failedFuture(new PulsarAdminException.NotFoundException(
                        new RuntimeException("stale layout"), "Segment 0 not found in scalable topic", 404)));
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a 404 for a segment whose managed ledger exists must keep it");

        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenAnswer(inv -> CompletableFuture.completedFuture(segmentTopicStats()));
        managedLedgers.put(managedLedgerOf(0), new MetadataStoreException("session expired"));
        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a segment whose managed-ledger metadata can't be read must be kept");
        verify(scalableTopics, never()).deleteSegmentAsync(anyString(), anyBoolean());

        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(FutureUtil.failedFuture(new PulsarAdminException.NotFoundException(
                        new RuntimeException("gone"), "Segment topic not found", 404)));
        managedLedgers.put(managedLedgerOf(0), NO_MANAGED_LEDGER);
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a segment whose topic is gone has nothing left to drain");
    }

    /**
     * The GC reads a segment's cursors from the metadata store, not from the local cache: a QUEUE subscription
     * created on the segment's owner after the cache was filled keeps the segment while the stats show its backlog,
     * even before the controller's broker processes the notification of its cursor.
     */
    @Test
    public void testGcTickReadsSegmentCursorsPastALaggingCache() throws Exception {
        installGcMocks(0);
        MetadataStoreExtended managedLedgerStore = mock(MetadataStoreExtended.class);
        TopicResources managedLedgerResources = new TopicResources(managedLedgerStore);
        when(pulsar.getPulsarResources().getTopicResources()).thenReturn(managedLedgerResources);
        controller.initialize().get();
        String path = "/managed-ledgers/" + managedLedgerOf(0);
        when(managedLedgerStore.sync(path)).thenReturn(CompletableFuture.completedFuture(null));
        when(managedLedgerStore.get(path)).thenReturn(CompletableFuture.completedFuture(Optional.of(
                new GetResult(new byte[0], new Stat(path, 0, 0, 0, false, false)))));
        // The cache still has the cursor list of an earlier read, without sub-b.
        when(managedLedgerStore.getChildren(path)).thenReturn(CompletableFuture.completedFuture(List.of("sub-a")));
        when(managedLedgerStore.getChildrenFromStore(path))
                .thenReturn(CompletableFuture.completedFuture(List.of("sub-a", "sub-b")));
        controller.splitSegment(0).get();
        SegmentTopicStats stats = segmentTopicStats();
        stats.getSubscriptions().put("sub-a", subscriptionStats(0));
        stats.getSubscriptions().put("sub-b", subscriptionStats(10));
        when(scalableTopics.getSegmentStatsAsync(topicName.toString(), 0L))
                .thenReturn(CompletableFuture.completedFuture(stats));

        controller.runGcTickAsync().get();
        assertTrue(controller.getLayout().get().getAllSegments().containsKey(0L),
                "a subscription missing from the cached cursor list must still keep the segment");
        verify(scalableTopics, never()).deleteSegmentAsync(anyString(), anyBoolean());

        stats.getSubscriptions().get("sub-b").setMsgBacklog(0);
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(0L),
                "once every subscription drained the sealed segment, the GC prunes it");
    }

    private static SegmentTopicStats.SubscriptionStats subscriptionStats(long backlog) {
        SegmentTopicStats.SubscriptionStats sub = new SegmentTopicStats.SubscriptionStats();
        sub.setMsgBacklog(backlog);
        return sub;
    }

    /**
     * Ancestors first: a sealed segment that every subscription has drained stays in the DAG while
     * its parent is still there. Pruning it would drop it from its children's parent lists, and a
     * consumer could then read its children before the parent's remaining messages.
     */
    @Test
    public void testGcTickPrunesAncestorsFirst() throws Exception {
        installGcMocks(/* nsRetentionMinutes */ 1);
        long startMs = 1_700_000_000_000L;
        AdjustableClock clock = new AdjustableClock(startMs);
        if (controller != null) {
            controller.close().join();
        }
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        resources.createSubscriptionAsync(topicName, "sub-a", SubscriptionType.STREAM).get();

        // Split 0, then split one of its children: that child is now a sealed intermediate segment.
        controller.splitSegment(0).get();
        long intermediate = controller.getLayout().get().getAllSegments().get(0L).childIds().get(1);
        controller.splitSegment(intermediate).get();
        // sub-a still has backlog on segment 0 and has drained everything else.
        long[] rootBacklog = {5};
        when(scalableTopics.getSegmentStatsAsync(eq(topicName.toString()), anyLong()))
                .thenAnswer(invocation -> {
                    SegmentTopicStats stats = segmentTopicStats();
                    stats.getSubscriptions().put("sub-a",
                            subscriptionStats(invocation.<Long>getArgument(1) == 0L ? rootBacklog[0] : 0L));
                    return CompletableFuture.completedFuture(stats);
                });

        clock.set(startMs + TimeUnit.MINUTES.toMillis(1) + 1_000L);
        controller.runGcTickAsync().get();
        Map<Long, SegmentInfo> segments = controller.getLayout().get().getAllSegments();
        assertTrue(segments.containsKey(0L), "segment 0 still has backlog");
        assertTrue(segments.containsKey(intermediate),
                "a drained segment must not be pruned while its parent is still in the DAG");

        // Once segment 0 drains it is pruned, and its child goes on the next tick.
        rootBacklog[0] = 0;
        controller.runGcTickAsync().get();
        segments = controller.getLayout().get().getAllSegments();
        assertFalse(segments.containsKey(0L));
        assertTrue(segments.containsKey(intermediate), "pruned one generation per tick");
        controller.runGcTickAsync().get();
        assertFalse(controller.getLayout().get().getAllSegments().containsKey(intermediate));
    }

    /** Settable {@link java.time.Clock} for the GC tick tests. */
    private static final class AdjustableClock extends java.time.Clock {
        private volatile long nowMs;

        AdjustableClock(long initialMs) {
            this.nowMs = initialMs;
        }

        void set(long nowMs) {
            this.nowMs = nowMs;
        }

        @Override
        public java.time.ZoneId getZone() {
            return java.time.ZoneOffset.UTC;
        }

        @Override
        public java.time.Clock withZone(java.time.ZoneId zone) {
            return this; // tests don't care about zone
        }

        @Override
        public java.time.Instant instant() {
            return java.time.Instant.ofEpochMilli(nowMs);
        }

        @Override
        public long millis() {
            return nowMs;
        }
    }

    private static Optional<TopicPolicies> topicPoliciesOf(RetentionPolicies retention) {
        if (retention == null) {
            return Optional.empty();
        }
        var policies = new TopicPolicies();
        policies.setRetentionPolicies(retention);
        return Optional.of(policies);
    }

    /**
     * Wire up the mocks the GC tick needs: empty topic-policies (so retention falls
     * through to namespace), a namespace policy with the requested retention, a
     * "drained" segment-backlog response (cursor at end), and a successful topic
     * delete admin call.
     */
    private void installGcMocks(int nsRetentionMinutes) {
        installGcMocks(nsRetentionMinutes, null, null);
    }

    /**
     * As {@link #installGcMocks(int)}, with topic-level retention in the local and/or global
     * scope; a null argument means no policy in that scope.
     */
    @SuppressWarnings("unchecked")
    private void installGcMocks(int nsRetentionMinutes, RetentionPolicies localTopicRetention,
                                RetentionPolicies globalTopicRetention) {
        // Topic-policies service: the local and global scopes answer separately.
        var tps = mock(TopicPoliciesService.class);
        when(pulsar.getTopicPoliciesService()).thenReturn(tps);
        when(tps.getTopicPoliciesAsync(any(),
                eq(TopicPoliciesService.GetType.LOCAL_ONLY)))
                .thenReturn(CompletableFuture.completedFuture(topicPoliciesOf(localTopicRetention)));
        when(tps.getTopicPoliciesAsync(any(),
                eq(TopicPoliciesService.GetType.GLOBAL_ONLY)))
                .thenReturn(CompletableFuture.completedFuture(topicPoliciesOf(globalTopicRetention)));

        // Namespace policy with the requested retention. Wired through PulsarResources.
        var pulsarResources = mock(org.apache.pulsar.broker.resources.PulsarResources.class);
        var namespaceResources = mock(org.apache.pulsar.broker.resources.NamespaceResources.class);
        when(pulsar.getPulsarResources()).thenReturn(pulsarResources);
        when(pulsarResources.getTopicResources()).thenReturn(topicResources);
        when(pulsarResources.getNamespaceResources()).thenReturn(namespaceResources);
        org.apache.pulsar.common.policies.data.Policies nsPolicies =
                new org.apache.pulsar.common.policies.data.Policies();
        nsPolicies.retention_policies =
                new org.apache.pulsar.common.policies.data.RetentionPolicies(
                        nsRetentionMinutes, /* sizeMB */ -1);
        when(namespaceResources.getPoliciesAsync(any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(nsPolicies)));

        // No active subscriptions on the parent → nothing to drain → segment is
        // immediately considered prunable on retention expiry.
        // (resources.listSubscriptionsAsync returns [] from the in-memory store by default.)

        // Backing-topic delete succeeds (segment-aware admin call).
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    public void testStatsExposeLatestLoadAndManualOperationCooldowns() throws Exception {
        long now = 1_700_000_000_000L;
        AdjustableClock clock = new AdjustableClock(now);
        controller.close().get();
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        assertThat(controller.getStats().get().getLayout().getLastOperation()).isNull();
        resources.reportSegmentLoadAsync(topicName, 0, new SegmentLoadStats(11, 22, 33, 44)).get();
        long modified = resources.getSegmentLoadAsync(topicName, 0).get().orElseThrow()
                .getStat().getModificationTimestamp();
        clock.set(modified + 2250);
        ScalableTopicStats stats = controller.getStats().get();
        assertThat(stats.getControllerBroker()).isEqualTo(BROKER_ID);
        ScalableTopicStats.SegmentLoadStats load = stats.getLayout().getSegments().get(0L).getLoad();
        assertThat(load.getMsgRateIn()).isEqualTo(11);
        assertThat(load.getByteRateIn()).isEqualTo(22);
        assertThat(load.getMsgRateOut()).isEqualTo(33);
        assertThat(load.getByteRateOut()).isEqualTo(44);
        assertThat(load.getAgeSeconds()).isEqualTo(2.25);
        assertThat(stats.getLayout().getSegments().get(1L).getLoad()).isNull();
        clock.set(now);
        controller.splitSegment(0).get();
        stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getLastSplitAt()).isEqualTo(Instant.ofEpochMilli(now).toString());
        assertOperation(stats, "split", "manual", "success", List.of(0L));
        // A caller mutating its snapshot cannot change the leader's retained operation.
        stats.getLayout().getLastOperation().getSegmentIds().clear();
        assertThat(controller.getStats().get().getLayout().getLastOperation().getSegmentIds()).containsExactly(0L);
        controller.rebucketSegment(1, 8).get();
        stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getLastRebucketAt()).isEqualTo(Instant.ofEpochMilli(now).toString());
        assertOperation(stats, "rebucket", "manual", "success", List.of(1L));
        controller.mergeSegments(2, 3).get();
        stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getLastMergeAt()).isEqualTo(Instant.ofEpochMilli(now).toString());
        assertOperation(stats, "merge", "manual", "success", List.of(2L, 3L));
        controller.close().get();
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        ScalableTopicStats recovered = controller.getStats().get();
        assertThat(recovered.getLayout().getLastOperation()).isNull();
        assertThat(recovered.getAutoScale().getLastSplitAt()).isEqualTo(stats.getAutoScale().getLastSplitAt());
        assertThat(recovered.getAutoScale().getLastMergeAt()).isEqualTo(stats.getAutoScale().getLastMergeAt());
        assertThat(recovered.getAutoScale().getLastRebucketAt()).isEqualTo(stats.getAutoScale().getLastRebucketAt());
    }

    @Test
    public void testSplitMetadataFailureAfterSealIsPartial() throws Exception {
        controller.close().get();
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("layout commit failed")))
                .when(resources).commitLayoutTransitionAsync(eq(topicName), any(), anyLong(), any());
        assertThatThrownBy(() -> controller.splitSegment(0).get()).hasCauseInstanceOf(IllegalStateException.class);
        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, "split", "manual", "partial", List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains("layout commit failed");
        assertThat(stats.getAutoScale().getLastSplitAt()).isNull();
        assertThat(stats.getLayout().getSegments().get(0L).isActive()).isTrue();
        verify(scalableTopics).terminateSegmentAsync(anyString());
    }

    @DataProvider
    public Object[][] postCommitFailurePhases() {
        return new Object[][]{
                {"split", false}, {"split", true},
                {"merge", false}, {"merge", true},
                {"rebucket", false}, {"rebucket", true}
        };
    }

    @Test(dataProvider = "postCommitFailurePhases")
    public void testCommittedLayoutFailuresAreNotPartial(String operation, boolean notificationFailure)
            throws Exception {
        controller.close().get();
        ScalableTopicResources actualResources = resources;
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        TransportCnx cnx = openCnx();
        controller.registerConsumer("stats-sub", "consumer", 1L, ScalableConsumerType.STREAM, cnx).get();
        IllegalStateException operationFailure = new IllegalStateException(
                notificationFailure ? "notification failed" : "layout refresh failed");
        if (notificationFailure) {
            doThrow(operationFailure).when(cnx).sendScalableConsumerAssignment(eq(1L), any());
        } else {
            doAnswer(invocation -> {
                CompletableFuture<Optional<ScalableTopicMetadata>> read =
                        actualResources.getScalableTopicMetadataAsync(topicName, true);
                // Planning and replay now read the record before the CAS as well. Fail only
                // the readback of the committed generation, preserving this test's cut point.
                return read.thenCompose(md -> md.orElseThrow().getEpoch() > 0
                        ? CompletableFuture.failedFuture(operationFailure) : CompletableFuture.completedFuture(md));
            }).when(resources).getScalableTopicMetadataAsync(topicName, true);
        }

        CompletableFuture<SegmentLayout> change = switch (operation) {
            case "split" -> controller.splitSegment(0);
            case "merge" -> controller.mergeSegments(0, 1);
            case "rebucket" -> controller.rebucketSegment(0, 8);
            default -> throw new IllegalArgumentException("Unknown operation " + operation);
        };
        assertThatThrownBy(() -> change.get(10, TimeUnit.SECONDS)).hasCause(operationFailure);
        assertThat(resources.getScalableTopicMetadataAsync(topicName).get().orElseThrow().getEpoch())
                .as("the layout commit succeeded before the injected error").isEqualTo(1);
        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, operation, "manual", "failure",
                "merge".equals(operation) ? List.of(0L, 1L) : List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains(operationFailure.getMessage());
        assertThat(stats.getLayout().getEpoch()).isEqualTo(notificationFailure ? 1L : 0L);
    }

    @DataProvider
    public Object[][] splitFailurePhases() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "splitFailurePhases")
    public void testSuccessfulPruneReplacesEarlierSplitFailure(boolean afterSeal) throws Exception {
        installGcMocks(1);
        AdjustableClock clock = new AdjustableClock(1_700_000_000_000L);
        controller.close().get();
        resources = spy(resources);
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get(); // An older sealed segment is available for the next GC tick.
        clock.set(clock.millis() + TimeUnit.MINUTES.toMillis(1));
        IllegalStateException splitFailure = new IllegalStateException("split failed");
        if (afterSeal) {
            doReturn(CompletableFuture.failedFuture(splitFailure))
                    .when(resources).commitLayoutTransitionAsync(eq(topicName), any(), anyLong(), any());
        } else {
            when(scalableTopics.createSegmentAsync(anyString(), any()))
                    .thenReturn(CompletableFuture.failedFuture(splitFailure));
        }
        assertThatThrownBy(() -> controller.splitSegment(1).get()).hasCause(splitFailure);
        assertOperation(controller.getStats().get(), "split", "manual",
                afterSeal ? "partial" : "failure", List.of(1L));
        if (afterSeal) {
            doCallRealMethod().when(resources).commitLayoutTransitionAsync(eq(topicName), any(), anyLong(), any());
        } else {
            when(scalableTopics.createSegmentAsync(anyString(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
        }
        // A transition that failed after sealing stays pending until recovery completes it, ahead of
        // another layout writer. One that failed before sealing was cancelled.
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(resources.getScalableTopicMetadataAsync(topicName, true).get().orElseThrow()
                        .getPendingLayoutTransition()).isNull());
        clock.set(clock.millis() + 1000);
        controller.runGcTickAsync().get();

        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, "prune", "auto", "success", List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).isNull();
        assertThat(stats.getLayout().getSegments()).doesNotContainKey(0L);
        controller.runGcTickAsync().get();
        assertThat(controller.getStats().get().getLayout().getLastOperation())
                .as("an empty GC tick is not another layout operation")
                .isEqualTo(stats.getLayout().getLastOperation());
    }

    @Test
    public void testStatsRecordFailureAndPartiallySealedMerge() throws Exception {
        controller.initialize().get();
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("create failed")));
        assertThatThrownBy(() -> controller.splitSegment(0).get()).hasCauseInstanceOf(IllegalStateException.class);
        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, "split", "manual", "failure", List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains("create failed");
        assertThat(stats.getAutoScale().getLastSplitAt()).isNull();
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        assertThat(resources.getScalableTopicMetadataAsync(topicName, true).get().orElseThrow()
                .getPendingLayoutTransition()).as("the split failed before sealing: it was cancelled").isNull();
        when(scalableTopics.terminateSegmentAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("second seal failed")));
        assertThatThrownBy(() -> controller.mergeSegments(0, 1).get()).hasCauseInstanceOf(IllegalStateException.class);
        stats = controller.getStats().get();
        assertOperation(stats, "merge", "manual", "partial", List.of(0L, 1L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains("second seal failed");
        assertThat(stats.getAutoScale().getLastMergeAt()).isNull();
    }

    @Test
    public void testFailureBeforeSealingCancelsTheTransitionAndKeepsSubscriptionsWorking() throws Exception {
        controller.initialize().get();
        ScalableTopicMetadata before = readMetadata();
        IllegalStateException createFailure = new IllegalStateException("topic limit reached");
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(createFailure));
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThatThrownBy(() -> controller.splitSegment(0).get(10, TimeUnit.SECONDS)).hasCause(createFailure);

        ScalableTopicMetadata after = readMetadata();
        assertThat(after.getPendingLayoutTransition()).as("no source was sealed: the plan is given up").isNull();
        assertThat(after.getEpoch()).isEqualTo(before.getEpoch());
        assertThat(after.getSegments()).as("the published layout keeps serving").isEqualTo(before.getSegments());
        assertThat(after.getNextSegmentId()).isEqualTo(before.getNextSegmentId() + 2);
        verify(scalableTopics, never()).terminateSegmentAsync(anyString());
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(scalableTopics, times(2)).deleteSegmentAsync(anyString(), eq(true)));

        controller.createSubscription("after-failure", SubscriptionType.STREAM).get(10, TimeUnit.SECONDS);
        verify(scalableTopics, times(INITIAL_SEGMENTS))
                .createSegmentSubscriptionAsync(anyString(), eq("after-failure"));
    }

    @Test
    public void testTakeoverCancelsAnUnsealedTransitionThatCannotComplete() throws Exception {
        ScalableTopicMetadata before = readMetadata();
        // A previous leader reserved this plan and stopped before sealing any source.
        reserveSplit(before, 0);
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("topic limit reached")));

        controller.initialize().get(10, TimeUnit.SECONDS);

        assertTrue(controller.isLeader());
        ScalableTopicMetadata after = readMetadata();
        assertThat(after.getPendingLayoutTransition()).isNull();
        assertThat(after.getEpoch()).isEqualTo(before.getEpoch());
        assertThat(after.getSegments()).isEqualTo(before.getSegments());
        verify(scalableTopics, never()).terminateSegmentAsync(anyString());
    }

    @Test
    public void testTakeoverSealsAMissingSourceOfASealingTransition() throws Exception {
        ScalableTopicMetadata before = readMetadata();
        PendingLayoutTransition plan = reserveSplit(before, 0);
        // A previous leader started sealing, then the source's backing topic was deleted.
        resources.markLayoutTransitionSealingAsync(topicName, plan, () -> true).get(10, TimeUnit.SECONDS);
        SegmentInfo source = before.getSegments().get(0L);
        String sourceTopic = SegmentTopicName.fromParent(topicName, source.hashRange(), 0L).toString();
        when(scalableTopics.terminateSegmentAsync(sourceTopic))
                .thenReturn(FutureUtil.failedFuture(new PulsarAdminException.NotFoundException(
                        new RuntimeException("gone"), "Segment topic not found", 404)))
                .thenReturn(CompletableFuture.completedFuture(null));

        controller.initialize().get(10, TimeUnit.SECONDS);

        assertTrue(controller.isLeader());
        ScalableTopicMetadata after = readMetadata();
        assertThat(after.getPendingLayoutTransition()).isNull();
        assertThat(after.getEpoch()).isEqualTo(before.getEpoch() + 1);
        assertThat(after.getSegments().get(0L).isSealed()).isTrue();
        verify(scalableTopics).createSegmentAsync(sourceTopic, List.of());
        verify(scalableTopics, times(2)).terminateSegmentAsync(sourceTopic);
    }

    @Test
    public void testRecoveredTransitionRecordsTheSourceAsSealedWhenItWasTerminated() throws Exception {
        // A previous leader made this plan and stopped before sealing its source: the source kept
        // accepting messages until the next leader terminated it, ten minutes later.
        PendingLayoutTransition plan = reserveSplit(readMetadata(), 0);
        AdjustableClock clock = new AdjustableClock(plan.startedAtMs() + TimeUnit.MINUTES.toMillis(10));
        controller.close().get();
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));

        controller.initialize().get(10, TimeUnit.SECONDS);

        SegmentInfo source = readMetadata().getSegments().get(0L);
        assertThat(source.isSealed()).isTrue();
        assertThat(source.sealedAtMs()).isEqualTo(clock.millis());
        // A seek into those ten minutes must read the source from the timestamp, not skip all of it.
        when(scalableTopics.seekSegmentSubscriptionAsync(anyString(), anyString(), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.clearSegmentSubscriptionBacklogAsync(anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        controller.createSubscription("sub", SubscriptionType.STREAM).get(10, TimeUnit.SECONDS);
        long seekMs = plan.startedAtMs() + TimeUnit.MINUTES.toMillis(5);
        controller.seekSubscription("sub", seekMs).get(10, TimeUnit.SECONDS);
        verify(scalableTopics).seekSegmentSubscriptionAsync(
                SegmentTopicName.fromParent(topicName, source.hashRange(), 0L).toString(), "sub", seekMs);
        verify(scalableTopics, never()).clearSegmentSubscriptionBacklogAsync(anyString(), anyString());
    }

    @Test
    public void testCancelledSuccessorsAreKeptOnceTheTopicIsCreatedAgain() throws Exception {
        controller.close().get();
        ScalableTopicResources actualResources = resources;
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("topic limit reached")));
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        // The reply to the cancel arrives after the topic was deleted and created again: the new topic
        // is another incarnation, whose segments can have the names of the cancelled successors.
        doAnswer(invocation -> actualResources.cancelLayoutTransitionAsync(
                        invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2))
                .thenCompose(__ -> actualResources.getCache().readModifyUpdate(
                        actualResources.topicPath(topicName),
                        md -> md.toBuilder().incarnationId(UUID.randomUUID().toString()).build()))
                .thenApply(__ -> null))
                .when(resources).cancelLayoutTransitionAsync(eq(topicName), any(), any());

        assertThatThrownBy(() -> controller.splitSegment(0).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(IllegalStateException.class);

        assertThat(readMetadata().getPendingLayoutTransition()).as("the plan was cancelled").isNull();
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                verify(scalableTopics, never()).deleteSegmentAsync(anyString(), anyBoolean()));
    }

    @Test
    public void testSubscriptionMutationAfterAFailedReadbackUsesThePublishedLayout() throws Exception {
        controller.close().get();
        ScalableTopicResources actualResources = resources;
        resources = spy(resources);
        controller = newController(topicName);
        controller.initialize().get();
        IllegalStateException readbackFailure = new IllegalStateException("readback failed");
        AtomicBoolean failReadback = new AtomicBoolean(true);
        doAnswer(invocation -> actualResources.getScalableTopicMetadataAsync(topicName, true)
                .thenCompose(md -> md.orElseThrow().getEpoch() > 0 && failReadback.compareAndSet(true, false)
                        ? CompletableFuture.<Optional<ScalableTopicMetadata>>failedFuture(readbackFailure)
                        : CompletableFuture.completedFuture(md)))
                .when(resources).getScalableTopicMetadataAsync(topicName, true);

        // The commit is durable, but reading it back fails; the subscription is queued behind it.
        CompletableFuture<SegmentLayout> split = controller.splitSegment(0);
        CompletableFuture<Void> subscription = controller.createSubscription("late", SubscriptionType.STREAM);
        assertThatThrownBy(() -> split.get(10, TimeUnit.SECONDS)).hasCause(readbackFailure);
        subscription.get(10, TimeUnit.SECONDS);

        SegmentLayout published = SegmentLayout.fromMetadata(readMetadata());
        assertThat(published.getEpoch()).isEqualTo(1);
        for (SegmentInfo active : published.getActiveSegments().values()) {
            verify(scalableTopics).createSegmentSubscriptionAsync(
                    SegmentTopicName.fromParent(topicName, active.hashRange(), active.segmentId()).toString(), "late");
        }
        SegmentInfo sealed = published.getAllSegments().get(0L);
        verify(scalableTopics, never()).createSegmentSubscriptionAsync(
                SegmentTopicName.fromParent(topicName, sealed.hashRange(), 0L).toString(), "late");
    }

    private ScalableTopicMetadata readMetadata() throws Exception {
        return resources.getScalableTopicMetadataAsync(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
    }

    private PendingLayoutTransition reserveSplit(ScalableTopicMetadata md, long segmentId)
            throws Exception {
        long nowMs = System.currentTimeMillis();
        SegmentLayout base = SegmentLayout.fromMetadata(md);
        SegmentLayout planned = base.splitSegment(segmentId, nowMs);
        Map<Long, SegmentInfo> replacements = new HashMap<>();
        planned.getAllSegments().forEach((id, segment) -> {
            if (!segment.equals(base.getAllSegments().get(id))) {
                replacements.put(id, segment);
            }
        });
        PendingLayoutTransition plan = new PendingLayoutTransition(
                UUID.randomUUID().toString(), md.getIncarnationId(), "split", "manual", md.getEpoch(),
                md.getNextSegmentId(), nowMs, Map.of(segmentId, md.getSegments().get(segmentId)), replacements,
                planned.getNextSegmentId(), false);
        resources.reserveLayoutTransitionAsync(topicName, plan, () -> true).get(10, TimeUnit.SECONDS);
        return plan;
    }

    @Test
    public void testPruneStorageFailureIsVisibleWithoutChangingGcResult() throws Exception {
        installGcMocks(0);
        AdjustableClock clock = new AdjustableClock(1_700_000_000_000L);
        controller.close().get();
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get();
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("delete failed")));
        clock.set(clock.millis() + 1000);
        controller.runGcTickAsync().get();
        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, "prune", "auto", "partial", List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains("delete failed");
        assertThat(stats.getLayout().getSegments()).doesNotContainKey(0L);
    }

    @Test
    public void testPruneLoadCleanupFailureIsNotStoragePartial() throws Exception {
        installGcMocks(0);
        AdjustableClock clock = new AdjustableClock(1_700_000_000_000L);
        controller.close().get();
        resources = spy(resources);
        controller = newControllerWithClock(topicName, clock, Duration.ofHours(1));
        controller.initialize().get();
        controller.splitSegment(0).get();
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("load cleanup failed")))
                .when(resources).deleteSegmentLoadAsync(topicName, 0);
        clock.set(clock.millis() + 1000);
        assertThatThrownBy(() -> controller.runGcTickAsync().get()).hasCauseInstanceOf(IllegalStateException.class);
        ScalableTopicStats stats = controller.getStats().get();
        assertOperation(stats, "prune", "auto", "failure", List.of(0L));
        assertThat(stats.getLayout().getLastOperation().getError()).contains("load cleanup failed");
        verify(scalableTopics).deleteSegmentAsync(anyString(), anyBoolean());
    }

    @Test
    public void testEffectivePolicyAndBlockedReasonInStats() throws Exception {
        installGcMocks(-1);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicAutoScaleEnabled(true);
        config.setScalableTopicMaxSegments(INITIAL_SEGMENTS);
        when(pulsar.getConfig()).thenReturn(config);
        resources.updateScalableTopicAsync(topicName, md -> {
            md.setAutoScalePolicy(AutoScalePolicyOverride.builder().splitMsgRateInThreshold(12345.0).build());
            return md;
        }).get();
        controller.initialize().get();
        resources.reportSegmentLoadAsync(topicName, 0, new SegmentLoadStats(20000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        ScalableTopicStats stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getPolicy().getEnabled()).isTrue();
        assertThat(stats.getAutoScale().getPolicy().getMaxSegments()).isEqualTo(INITIAL_SEGMENTS);
        assertThat(stats.getAutoScale().getPolicy().getSplitMsgRateInThreshold()).isEqualTo(12345.0);
        assertThat(stats.getAutoScale().getBlockedReason()).isEqualTo("max_segments");
        config.setScalableTopicMaxSegments(INITIAL_SEGMENTS + 1);
        controller.evaluateAutoScaleForTest().get();
        stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getBlockedReason()).isNull();
        assertOperation(stats, "split", "auto", "success", List.of(0L));
        config.setScalableTopicMaxSegments(0);
        controller.evaluateAutoScaleForTest().get();
        stats = controller.getStats().get();
        assertThat(stats.getAutoScale().getBlockedReason()).isEqualTo("invalid_policy");
        assertThat(stats.getAutoScale().getPolicy().getMaxSegments()).isZero();
    }

    @Test
    public void testStatsPolicyReadsDoNotRecordBlockedEvaluations() throws Exception {
        installGcMocks(-1);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setScalableTopicAutoScaleEnabled(true);
        config.setScalableTopicMaxSegments(0);
        when(pulsar.getConfig()).thenReturn(config);
        controller.initialize().get();
        clearInvocations(metrics);

        for (int i = 0; i < 2; i++) {
            assertThat(controller.getStats().get().getAutoScale().getBlockedReason()).isEqualTo("invalid_policy");
        }
        verify(metrics, never()).recordBlocked(anyString());
        controller.evaluateAutoScaleForTest().get();
        verify(metrics).recordBlocked("invalid_policy");
        controller.getStats().get();
        verify(metrics, times(1)).recordBlocked("invalid_policy");
    }

    private static void assertOperation(ScalableTopicStats stats, String operation, String trigger,
                                        String status, List<Long> segmentIds) {
        ScalableTopicStats.LayoutOperationStats last = stats.getLayout().getLastOperation();
        assertThat(last).isNotNull();
        assertThat(last.getOperation()).isEqualTo(operation);
        assertThat(last.getTrigger()).isEqualTo(trigger);
        assertThat(last.getStatus()).isEqualTo(status);
        assertThat(last.getSegmentIds()).containsExactlyElementsOf(segmentIds);
        assertThat(Instant.parse(last.getAt())).isNotNull();
    }

    // --- ConsumerRegistration record sanity ---

    @Test
    public void testConsumerRegistrationIsEmptyRecord() {
        // If someone adds fields, this test documents the expectation that the znode
        // value is just a marker.
        ConsumerRegistration a = new ConsumerRegistration();
        ConsumerRegistration b = new ConsumerRegistration();
        assertEquals(a, b);
    }

    // --- createMigratedMetadata (PIP-475 regular-to-scalable migration) ---

    @Test
    public void testCreateMigratedMetadataForPartitionedTopic() {
        // 3-partition source → 3 sealed legacy parents (ids 0..2, full range, wrapping
        // each -partition-K) + 3 active range-based children (ids 3..5, full fan-in).
        TopicName base = TopicName.get("persistent://tenant/ns/my-topic");
        ScalableTopicMetadata md = ScalableTopicController.createMigratedMetadata(base, 3, 4);

        assertEquals(md.getEpoch(), 0L);
        assertEquals(md.getNextSegmentId(), 6L);
        assertEquals(md.getSegments().size(), 6);

        // Parents 0..2: sealed legacy, full hash range, children = [3,4,5], no parents.
        for (int k = 0; k < 3; k++) {
            org.apache.pulsar.common.scalable.SegmentInfo parent = md.getSegments().get((long) k);
            assertTrue(parent.isSealed(), "parent " + k + " must be sealed");
            assertTrue(parent.isLegacy(), "parent " + k + " must be a legacy segment");
            assertEquals(parent.legacyTopicName(),
                    "persistent://tenant/ns/my-topic-partition-" + k);
            assertEquals(parent.hashRange().start(), 0x0000);
            assertEquals(parent.hashRange().end(), org.apache.pulsar.common.scalable.HashRange.MAX_HASH);
            assertTrue(parent.parentIds().isEmpty());
            assertEquals(parent.childIds(), List.of(3L, 4L, 5L));
        }

        // Children 3..5: active, range-based tiling, parents = [0,1,2], not legacy.
        int expectedWidth = (org.apache.pulsar.common.scalable.HashRange.MAX_HASH + 1) / 3;
        for (int j = 0; j < 3; j++) {
            long id = 3 + j;
            org.apache.pulsar.common.scalable.SegmentInfo child = md.getSegments().get(id);
            assertTrue(child.isActive(), "child " + id + " must be active");
            assertFalse(child.isLegacy(), "child " + id + " must be a regular segment");
            assertEquals(child.parentIds(), List.of(0L, 1L, 2L));
            assertTrue(child.childIds().isEmpty());
            int expectedStart = j * expectedWidth;
            assertEquals(child.hashRange().start(), expectedStart);
        }
        // Children tile the full space: first starts at 0, last ends at MAX_HASH.
        assertEquals(md.getSegments().get(3L).hashRange().start(), 0x0000);
        assertEquals(md.getSegments().get(5L).hashRange().end(),
                org.apache.pulsar.common.scalable.HashRange.MAX_HASH);
    }

    @Test
    public void testCreateMigratedMetadataForNonPartitionedTopic() {
        // Non-partitioned source (partitions <= 0) → 1 sealed legacy parent wrapping the
        // base persistent:// topic + 1 active child covering the full range.
        TopicName base = TopicName.get("persistent://tenant/ns/np-topic");
        ScalableTopicMetadata md = ScalableTopicController.createMigratedMetadata(base, 0, 4);

        assertEquals(md.getNextSegmentId(), 2L);
        assertEquals(md.getSegments().size(), 2);

        org.apache.pulsar.common.scalable.SegmentInfo parent = md.getSegments().get(0L);
        assertTrue(parent.isSealed());
        assertTrue(parent.isLegacy());
        assertEquals(parent.legacyTopicName(), "persistent://tenant/ns/np-topic");
        assertEquals(parent.childIds(), List.of(1L));

        org.apache.pulsar.common.scalable.SegmentInfo child = md.getSegments().get(1L);
        assertTrue(child.isActive());
        assertFalse(child.isLegacy());
        assertEquals(child.parentIds(), List.of(0L));
        assertEquals(child.hashRange().start(), 0x0000);
        assertEquals(child.hashRange().end(), org.apache.pulsar.common.scalable.HashRange.MAX_HASH);
    }
}
