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

import static org.apache.pulsar.broker.service.scalable.TransportCnxMocks.openCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Integration tests for the controller's auto split/merge wiring (PIP-483): the periodic /
 * event-driven evaluation reads load records + consumer counts, runs the evaluator, and
 * dispatches to the real splitSegment / mergeSegments paths (against an in-memory metadata
 * store and a mocked cross-broker admin client). The decision logic itself is unit-tested in
 * {@link AutoScalePolicyEvaluatorTest}; here we verify the plumbing actually fires.
 */
public class ScalableTopicControllerAutoScaleTest {

    private static final String BROKER_ID = "broker-test";

    private MetadataStoreExtended store;
    private CoordinationService coordinationService;
    private ScalableTopicResources resources;
    private ScheduledExecutorService scheduler;
    private BrokerService brokerService;
    private PulsarService pulsar;
    private ServiceConfiguration config;
    private ScalableTopics scalableTopics;
    private PulsarResources pulsarResources;
    private NamespaceResources namespaceResources;
    /** Namespace policies served by the mocked resources; null = namespace has no policies. */
    private Policies namespacePolicies;
    private ScalableTopicController controller;
    private TopicName topicName;
    private ScalableTopicControllerMetrics metrics;

    @BeforeMethod
    public void setUp() throws Exception {
        store = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build());
        coordinationService = new CoordinationServiceImpl(store);
        resources = new ScalableTopicResources(store, 30);
        scheduler = Executors.newSingleThreadScheduledExecutor();
        topicName = TopicName.get("topic://tenant/ns/my-topic");

        // Auto-scale tuned for deterministic single-shot evaluation: no cooldowns/windows so a
        // single evaluateAutoScaleForTest() call acts immediately, low-ish thresholds.
        metrics = mock(ScalableTopicControllerMetrics.class);
        config = new ServiceConfiguration();
        config.setScalableTopicAutoScaleEnabled(true);
        config.setScalableTopicMaxSegments(64);
        config.setScalableTopicMinSegments(1);
        config.setScalableTopicSplitCooldownSeconds(0);
        config.setScalableTopicMergeCooldownSeconds(0);
        config.setScalableTopicMergeWindowSeconds(0);
        config.setScalableTopicSplitMsgRateInThreshold(10_000);

        brokerService = mock(BrokerService.class);
        pulsar = mock(PulsarService.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Topics topics = mock(Topics.class);
        scalableTopics = mock(ScalableTopics.class);

        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(brokerService.getTopicIfExists(anyString()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(pulsar.getBrokerId()).thenReturn(BROKER_ID);
        when(pulsar.getExecutor()).thenReturn(scheduler);
        when(pulsar.getConfig()).thenReturn(config);
        // Physical segment topics are mocked out in this fixture. Resolve stats through
        // the existing local absent-topic stub so public policy/cooldown stats remain usable.
        NamespaceService namespaceService = mock(NamespaceService.class);
        when(pulsar.getNamespaceService()).thenReturn(namespaceService);
        when(namespaceService.isServiceUnitOwnedAsync(any()))
                .thenReturn(CompletableFuture.completedFuture(true));
        // Namespace policies feed the per-namespace auto-scale override resolution.
        // Default: no policies → broker config applies. Tests install overrides via
        // namespacePolicies. Reset explicitly — TestNG reuses the test instance.
        namespacePolicies = null;
        pulsarResources = mock(PulsarResources.class);
        namespaceResources = mock(NamespaceResources.class);
        when(pulsar.getPulsarResources()).thenReturn(pulsarResources);
        when(pulsarResources.getNamespaceResources()).thenReturn(namespaceResources);
        // The segments' topics have no managed ledgers either.
        TopicResources topicResources = mock(TopicResources.class);
        when(pulsarResources.getTopicResources()).thenReturn(topicResources);
        when(topicResources.getManagedLedgerCursorsFromStoreAsync(any(TopicName.class)))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(namespaceResources.getPoliciesAsync(any(NamespaceName.class)))
                .thenAnswer(__ -> CompletableFuture.completedFuture(
                        Optional.ofNullable(namespacePolicies)));

        when(pulsar.getAdminClient()).thenReturn(admin);
        when(admin.topics()).thenReturn(topics);
        when(admin.scalableTopics()).thenReturn(scalableTopics);
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(scalableTopics.terminateSegmentAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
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

    private void startController(int initialSegments) throws Exception {
        resources.createScalableTopicAsync(topicName,
                ScalableTopicController.createInitialMetadata(initialSegments, 4, Map.of())).get();
        controller = new ScalableTopicController(topicName, resources, brokerService,
                coordinationService);
        controller.setMetrics(metrics);
        controller.initialize().get();
    }

    private int activeSegmentCount() throws Exception {
        return controller.getLayout().get().getActiveSegments().size();
    }

    @Test
    public void testBlockedAutoScaleMetric() throws Exception {
        config.setScalableTopicMaxSegments(2);
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        verify(metrics).recordBlocked("max_segments");
        assertEquals(activeSegmentCount(), 2);
    }

    @Test
    public void testLoadDrivenSplit() throws Exception {
        startController(2);
        assertEquals(activeSegmentCount(), 2);

        // Segment 0 is hot on msgRateIn → expect a split.
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();

        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "hot segment should have been split");
        verify(metrics).recordOperation(eq("split"), eq("auto"), eq("success"), anyDouble());
    }

    @Test
    public void testNoSplitWhenUnderThreshold() throws Exception {
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(100, 0, 0, 0)).get();

        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2, "no segment over threshold → no change");
    }

    @Test
    public void testDisabledConfigIsNoOp() throws Exception {
        config.setScalableTopicAutoScaleEnabled(false);
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(1_000_000, 0, 0, 0)).get();

        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2, "disabled → no action even when hot");
    }

    @Test
    public void testColdSegmentsMerge() throws Exception {
        startController(4);
        // All segments cold (no load records written → treated as zero; but merge requires a
        // record present, so write explicit cold records). mergeWindow=0 so they're eligible.
        for (long id = 0; id < 4; id++) {
            resources.reportSegmentLoadAsync(topicName, id, new SegmentLoadStats(1, 0, 0, 0)).get();
        }

        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "a cold adjacent pair should have been merged");
    }

    @Test
    public void testConsumerDrivenSplit() throws Exception {
        // Zero the split-vs-rebucket floor so the cold test topic exercises the split lane.
        config.setScalableTopicSplitVsRebucketMinMsgRateInThreshold(0);
        startController(1);
        assertEquals(activeSegmentCount(), 1);

        // Two consumers on one segment → need a second segment. registerConsumer fires an
        // event-driven evaluation (fire-and-forget); await its effect.
        controller.registerConsumer("sub", "c1", 1L, ScalableConsumerType.STREAM,
                openCnx()).get();
        controller.registerConsumer("sub", "c2", 2L, ScalableConsumerType.STREAM,
                openCnx()).get();

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertEquals(activeSegmentCount(), 2,
                        "2 consumers on 1 segment should drive a split"));
    }

    @Test
    public void testNamespaceOverrideDisablesAutoScale() throws Exception {
        namespacePolicies = new Policies();
        namespacePolicies.scalableTopicAutoScalePolicy =
                AutoScalePolicyOverride.builder().enabled(false).build();

        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2,
                "namespace override enabled=false must suppress the split");
    }

    @Test
    public void testTopicOverrideWinsOverNamespace() throws Exception {
        // Namespace disables auto-scale; the topic explicitly re-enables it.
        namespacePolicies = new Policies();
        namespacePolicies.scalableTopicAutoScalePolicy =
                AutoScalePolicyOverride.builder().enabled(false).build();

        startController(2);
        resources.updateScalableTopicAsync(topicName, md -> {
            md.setAutoScalePolicy(AutoScalePolicyOverride.builder().enabled(true).build());
            return md;
        }).get();

        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3,
                "topic override enabled=true must win over the namespace disable");
    }

    @Test
    public void testTopicOverrideMaxSegmentsCapsSplit() throws Exception {
        startController(2);
        resources.updateScalableTopicAsync(topicName, md -> {
            md.setAutoScalePolicy(AutoScalePolicyOverride.builder().maxSegments(2).build());
            return md;
        }).get();

        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2,
                "per-topic maxSegments=2 must cap the split despite the hot segment");
    }

    @Test
    public void testTopicOverrideSurvivesSplit() throws Exception {
        // The override must survive a layout mutation (toMetadata must carry it over).
        startController(2);
        AutoScalePolicyOverride override =
                AutoScalePolicyOverride.builder().maxSegments(3).build();
        resources.updateScalableTopicAsync(topicName, md -> {
            md.setAutoScalePolicy(override);
            return md;
        }).get();

        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "first split allowed up to maxSegments=3");
        assertEquals(resources.getScalableTopicMetadataAsync(topicName).get()
                        .orElseThrow().getAutoScalePolicy(), override,
                "the per-topic override must survive the split's metadata rewrite");

        // At the cap now — further hot reports must not split.
        resources.reportSegmentLoadAsync(topicName, 1,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "capped at the per-topic maxSegments");
    }

    @Test
    public void testInvalidOverrideCombinationFallsBackToDisabled() throws Exception {
        // Namespace and topic overrides that are each valid against the broker defaults but
        // invalid combined: the namespace raises the merge threshold, the topic lowers the
        // matching split threshold below it (hysteresis inversion). The controller must not
        // fail the evaluation chain — it treats auto split/merge as disabled until fixed.
        namespacePolicies = new Policies();
        namespacePolicies.scalableTopicAutoScalePolicy = AutoScalePolicyOverride.builder()
                .mergeMsgRateInThreshold(5_000.0)
                .build();

        startController(2);
        resources.updateScalableTopicAsync(topicName, md -> {
            md.setAutoScalePolicy(AutoScalePolicyOverride.builder()
                    .splitMsgRateInThreshold(2_000.0)
                    .build());
            return md;
        }).get();

        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        // Must complete normally (no IllegalArgumentException) and take no action.
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2,
                "invalid override combination must disable auto split/merge, not split");
        verify(metrics).recordBlocked("invalid_policy");
    }

    /**
     * PIP-486 review: an invalid BROKER-level policy value (no override involved) must also
     * degrade to "auto scaling disabled" — the fallback is built from the unvalidated broker
     * defaults, so re-validating the same bad config cannot rethrow on every evaluation.
     */
    @Test
    public void testInvalidBrokerLevelPolicyDisablesAutoScale() throws Exception {
        config.setScalableTopicEntryBucketMaxPerSegment(0); // violates [1, ring] — broker-level
        startController(1);
        // Segment 0 is hot, so a valid policy splits it on this evaluation (the split pass never
        // reads the bucket ceiling); only the disabled fallback can stop it. Load, not a consumer
        // surplus: registering a consumer fires its own evaluation, which the call below would
        // coalesce into, so that split would land only after the assertion.
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        // Must complete normally (no IllegalArgumentException) and take no action.
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 1,
                "invalid broker-level policy must disable auto scaling, not fail or act");
    }

    @Test
    public void testConsumerBurstConvergesWithoutTicks() throws Exception {
        // A group of consumers joining in quick succession must converge to one segment
        // each purely from the event-driven evaluations + post-split follow-up chain — no
        // periodic tick and no manual evaluation calls. Zero the split-vs-rebucket floor so
        // the cold test topic stays in the split lane (this test is about the convergence
        // chain; the bucket lane has its own coverage).
        config.setScalableTopicSplitVsRebucketMinMsgRateInThreshold(0);
        startController(1);
        for (int i = 1; i <= 4; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(
                () -> assertEquals(activeSegmentCount(), 4,
                        "4 consumers must drive convergence to 4 segments"));
    }

    @Test
    public void testCloseCancelsPostSplitEvaluation() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0, new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3);

        controller.close().get();
        scheduler.shutdown();
        assertThat(scheduler.awaitTermination(2, TimeUnit.SECONDS))
                .as("shutdown must not wait for the split cooldown").isTrue();
    }

    @Test
    public void testSplitCooldownBlocksSecondSplit() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600); // 1h — blocks a second split
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();

        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "first split happens");

        // Still hot, but within cooldown → no second split.
        resources.reportSegmentLoadAsync(topicName, 1,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "second split blocked by cooldown");
    }

    @Test
    public void testGcBeforeRebucketCooldownExpiresPreservesTheObservedRollover() throws Exception {
        config.setScalableTopicRebucketCooldownSeconds(3600);
        config.setScalableTopicAutoScaleIntervalSeconds(3600);
        TopicPoliciesService topicPolicies = mock(TopicPoliciesService.class);
        when(pulsar.getTopicPoliciesService()).thenReturn(topicPolicies);
        when(topicPolicies.getTopicPoliciesAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        namespacePolicies = new Policies();
        namespacePolicies.retention_policies = new RetentionPolicies(0, -1);
        when(scalableTopics.deleteSegmentAsync(anyString(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        startController(1);
        controller.rebucketSegment(0, 8).get();
        String lastRollover = controller.getStats().get().getAutoScale().getLastRebucketAt();
        assertThat(lastRollover).isNotNull();

        controller.runGcTickAsync().get();
        assertThat(controller.getLayout().get().getAllSegments()).doesNotContainKey(0L);
        assertThat(controller.getLayout().get().getActiveSegments().values())
                .singleElement().satisfies(segment -> assertThat(segment.parentIds()).isEmpty());
        assertThat(controller.getStats().get().getAutoScale().getLastRebucketAt())
                .as("pruning lineage must not erase a cooldown already observed in this term")
                .isEqualTo(lastRollover);

        // Without its parent the successor no longer identifies the rollover in the DAG.
        // More consumers must still wait for the recorded cooldown before another rollover.
        config.setScalableTopicAutoScaleEnabled(false);
        for (int i = 1; i <= 9; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(10))
                .until(() -> !controller.isAutoScaleEvaluationInFlight());
        config.setScalableTopicAutoScaleEnabled(true);
        controller.evaluateAutoScaleForTest().get();
        assertEquals(soleActiveBucketCount(), 8, "GC must not allow a rollover inside the cooldown");
    }

    private int soleActiveBucketCount() throws Exception {
        var active = controller.getLayout().get().getActiveSegments().values();
        assertEquals(active.size(), 1, "expected a single active segment");
        return active.iterator().next().bucketCount();
    }

    /**
     * PIP-486 review: the post-rollover follow-up must be scheduled off the REBUCKET
     * cooldown. With the split cooldown huge and the rebucket cooldown short, consumers
     * joining inside the rebucket cooldown are absorbed by the follow-up evaluation — under
     * the old post-split scheduling nothing would re-evaluate for an hour.
     */
    @Test
    public void testPostRebucketFollowUpUsesRebucketCooldown() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        config.setScalableTopicRebucketCooldownSeconds(3);
        config.setScalableTopicAutoScaleIntervalSeconds(3600);
        startController(1); // one segment, N=4

        for (int i = 1; i <= 5; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertEquals(soleActiveBucketCount(), 8,
                        "five consumers on a cold topic roll the segment to 8"));

        // More joins land inside the rebucket cooldown: their event-driven evaluations are
        // blocked, so only the post-rollover follow-up can serve them.
        for (int i = 6; i <= 9; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(
                () -> assertEquals(soleActiveBucketCount(), 16,
                        "the follow-up after the rebucket cooldown must absorb the late joins"));
    }

    /**
     * PIP-486 review: a mid-batch rollover failure must still schedule the follow-up
     * evaluation, which retries the remainder once the rebucket cooldown expires.
     */
    @Test
    public void testMidBatchRebucketFailureStillSchedulesFollowUp() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        config.setScalableTopicRebucketCooldownSeconds(2);
        config.setScalableTopicAutoScaleIntervalSeconds(3600);
        resources.createScalableTopicAsync(topicName,
                ScalableTopicController.createInitialMetadata(2, 4, Map.of())).get(); // 2 × N=2
        AtomicBoolean injectedOnce = new AtomicBoolean();
        controller = new ScalableTopicController(topicName, resources, brokerService,
                coordinationService) {
            @Override
            public CompletableFuture<SegmentLayout> rebucketSegment(long segmentId,
                                                                    int newBucketCount) {
                if (segmentId == 1 && injectedOnce.compareAndSet(false, true)) {
                    return CompletableFuture.failedFuture(new RuntimeException("injected failure"));
                }
                return super.rebucketSegment(segmentId, newBucketCount);
            }
        };
        controller.initialize().get();

        // Seven consumers, cold topic: batch Rebucket([0,1] → 4). Segment 0 rolls, segment 1
        // fails once; capacity is then 6 < 7, so the follow-up must retry it.
        for (int i = 1; i <= 7; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var active = controller.getLayout().get().getActiveSegments().values();
            assertEquals(active.size(), 2);
            for (var segment : active) {
                assertEquals(segment.bucketCount(), 4,
                        "the follow-up must retry the failed remainder of the batch");
            }
        });
    }

    /**
     * PIP-486 review: after a leader failover the rollover cooldown must be re-seeded from
     * the layout (a same-range single-parent child is a rebucket successor), and the rollover
     * must NOT be charged to the split cooldown.
     */
    @Test
    public void testRebucketCooldownSurvivesLeaderFailover() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        config.setScalableTopicRebucketCooldownSeconds(3600);
        config.setScalableTopicAutoScaleIntervalSeconds(3600);
        startController(1); // one segment, N=4
        for (int i = 1; i <= 5; i++) {
            controller.registerConsumer("sub", "c" + i, i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertEquals(soleActiveBucketCount(), 8));

        // Leadership moves. The new leader must know a rollover just ran…
        controller.close().join();
        controller = new ScalableTopicController(topicName, resources, brokerService,
                coordinationService);
        controller.setMetrics(metrics);
        controller.initialize().get();

        // …so another consumer-driven rollover is blocked by the seeded rebucket cooldown…
        controller.registerConsumer("sub", "c9", 9L, ScalableConsumerType.STREAM,
                openCnx()).get();
        // registerConsumer fires an asynchronous consumer-change evaluation; a manual one
        // issued while it runs would be coalesced into it and return without evaluating.
        Awaitility.await().atMost(Duration.ofSeconds(10))
                .until(() -> !controller.isAutoScaleEvaluationInFlight());
        controller.evaluateAutoScaleForTest().get();
        assertEquals(soleActiveBucketCount(), 8,
                "the seeded rebucket cooldown must block an immediate second rollover");

        // …while a genuine load-driven split is NOT suppressed: the rollover must not have
        // been charged to the split cooldown.
        long successorId = controller.getLayout().get().getActiveSegments().keySet()
                .iterator().next();
        resources.reportSegmentLoadAsync(topicName, successorId,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 2,
                "a hot-segment split must fire — the rollover is not a split");
    }

    /**
     * A checkpoint group never shares a segment by entry-bucket (each member reads whole
     * segments through its own Readers), so on a cold topic its surplus members must not trigger
     * a rebucket rollover: more buckets add no parallelism for the group, they only shrink
     * producer batches. A stream subscription on the same topic still gets a rollover, sized to
     * its own consumers rather than to the larger group.
     */
    @Test
    public void testCheckpointGroupSurplusDoesNotRebucket() throws Exception {
        startController(1); // one segment, N=4

        // Nine members against 4 buckets; every registration runs the event-driven evaluation.
        for (int i = 1; i <= 9; i++) {
            controller.registerConsumer("group", "m" + i, i, ScalableConsumerType.CHECKPOINT,
                    openCnx()).get();
        }
        Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertEquals(soleActiveBucketCount(), 4,
                        "a checkpoint group's surplus must not roll the segment over"));

        for (int i = 1; i <= 5; i++) {
            controller.registerConsumer("sub", "c" + i, 100 + i, ScalableConsumerType.STREAM,
                    openCnx()).get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertEquals(soleActiveBucketCount(), 8,
                        "five stream consumers roll the segment to 8, ignoring the 9-member group"));
    }

    /**
     * The consumer type is not persisted, so after a leader failover a restored subscription's
     * type is unknown until one of its members registers again. It may be a checkpoint group, so
     * it must not trigger a rebucket rollover until a stream member registers.
     */
    @Test
    public void testRestoredSubscriptionRebucketsOnlyOnceKnownToBeStream() throws Exception {
        resources.createScalableTopicAsync(topicName,
                ScalableTopicController.createInitialMetadata(1, 4, Map.of())).get(); // N=4
        // Registrations persisted under a previous leader.
        for (int i = 1; i <= 5; i++) {
            resources.registerConsumerAsync(topicName, "sub", "c" + i).get();
        }
        controller = new ScalableTopicController(topicName, resources, brokerService,
                coordinationService);
        controller.setMetrics(metrics);
        controller.initialize().get();

        controller.evaluateAutoScaleForTest().get();
        assertEquals(soleActiveBucketCount(), 4,
                "a restored subscription of unknown type must not roll the segment over");

        controller.registerConsumer("sub", "c1", 1L, ScalableConsumerType.STREAM,
                openCnx()).get();
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertEquals(soleActiveBucketCount(), 8,
                        "once a stream member registers, its surplus is served by a rollover"));
    }

    @Test
    public void testSplitCooldownSurvivesLeaderFailover() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "first split happens");

        // Leadership moves: close this controller and elect a fresh one. The new leader's
        // in-memory cooldown clocks must be re-seeded from the layout (the children's
        // createdAtMs records when the last split ran), not reset to "never".
        controller.close().join();
        controller = new ScalableTopicController(topicName, resources, brokerService,
                coordinationService);
        controller.setMetrics(metrics);
        controller.initialize().get();

        resources.reportSegmentLoadAsync(topicName, 1,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3,
                "split cooldown must survive failover via layout-derived seeding");
    }

    @Test
    public void testFailedSplitDoesNotBurnCooldown() throws Exception {
        config.setScalableTopicSplitCooldownSeconds(3600);
        startController(2);
        resources.reportSegmentLoadAsync(topicName, 0,
                new SegmentLoadStats(20_000, 0, 0, 0)).get();

        // First attempt fails at the segment-topic-creation step. The evaluation future
        // surfaces the failure (the production tick wrapper logs-and-swallows it).
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("injected")));
        assertThrows(java.util.concurrent.ExecutionException.class,
                () -> controller.evaluateAutoScaleForTest().get());
        assertEquals(activeSegmentCount(), 2, "failed split leaves the layout unchanged");
        assertThat(controller.getStats().get().getAutoScale().getLastSplitAt())
                .as("a failed create does not start the split cooldown").isNull();

        // The failure must not have started the cooldown: once the transient error clears,
        // the next evaluation splits immediately instead of waiting out the hour.
        when(scalableTopics.createSegmentAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        assertThat(resources.getScalableTopicMetadataAsync(topicName, true).get().orElseThrow()
                .getPendingLayoutTransition()).as("the split failed before sealing: it was cancelled").isNull();
        controller.evaluateAutoScaleForTest().get();
        assertEquals(activeSegmentCount(), 3, "retry after a failed split is not cooldown-blocked");
        assertThat(controller.getStats().get().getAutoScale().getLastSplitAt())
                .as("the committed retry starts the cooldown").isNotNull();
    }
}
