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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SubscriptionCoordinatorTest {

    private static final Duration GRACE_PERIOD = Duration.ofMillis(200);

    private TopicName topicName;
    private SegmentLayout initialLayout;
    private ScalableTopicResources resources;
    private ScheduledExecutorService scheduler;
    private SubscriptionCoordinator coordinator;

    @BeforeMethod
    public void setup() {
        topicName = TopicName.get("topic://tenant/ns/my-topic");
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(4, 4, Map.of());
        initialLayout = SegmentLayout.fromMetadata(metadata);
        resources = mock(ScalableTopicResources.class);
        // All persistence ops succeed
        when(resources.registerConsumerAsync(any(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(resources.unregisterConsumerAsync(any(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        scheduler = Executors.newSingleThreadScheduledExecutor();
        coordinator = new SubscriptionCoordinator("test-sub", topicName, initialLayout,
                resources, scheduler, GRACE_PERIOD);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    @Test
    public void testConnectionClosedWhileTheRegistrationIsStored() throws Exception {
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(resources.registerConsumerAsync(any(), anyString(), anyString())).thenReturn(write);
        TransportCnx cnx = openCnx();
        CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> registration =
                coordinator.registerConsumer("consumer-1", 1L, cnx);

        when(cnx.isActive()).thenReturn(false);
        write.complete(null);

        ConsumerSession session = registration.get().keySet().iterator().next();
        assertFalse(session.isConnected());
    }

    /** A consumer that unsubscribes and closes its connection leaves at once, whichever is handled first. */
    @Test
    public void testUnsubscribeAfterTheDisconnect() throws Exception {
        ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
        SubscriptionCoordinator coordinator = coordinatorWith(timer);
        TransportCnx cnx = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx).get();
        coordinator.onConsumerDisconnect("consumer-1", cnx);

        coordinator.unregisterConsumer("consumer-1", 1L, cnx).get();

        assertTrue(coordinator.getConsumers().isEmpty());
    }

    /**
     * A reconnect that isn't attached because its connection has closed leaves the session with the previous one,
     * so the unsubscribe of the reconnect doesn't remove it: the grace period does.
     */
    @Test
    public void testLeaveAfterASkippedReconnectTakesTheGracePeriod() throws Exception {
        ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
        SubscriptionCoordinator coordinator = coordinatorWith(timer);
        TransportCnx first = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, first).get();
        coordinator.onConsumerDisconnect("consumer-1", first);
        TransportCnx second = openCnx();
        when(second.isActive()).thenReturn(false);
        coordinator.registerConsumer("consumer-1", 1L, second).get();

        coordinator.unregisterConsumer("consumer-1", 1L, second).get();

        assertEquals(coordinator.getConsumers().size(), 1);
        ArgumentCaptor<Runnable> graceExpiry = ArgumentCaptor.forClass(Runnable.class);
        verify(timer).schedule(graceExpiry.capture(), eq(GRACE_PERIOD.toMillis()), eq(TimeUnit.MILLISECONDS));
        graceExpiry.getValue().run();
        assertTrue(coordinator.getConsumers().isEmpty());
    }

    /** A coordinator whose timers run only when the test runs them. */
    private SubscriptionCoordinator coordinatorWith(ScheduledExecutorService timer) {
        return new SubscriptionCoordinator("test-sub", topicName, initialLayout, resources, timer, GRACE_PERIOD);
    }

    @Test
    public void testSingleConsumerGetsAllSegments() throws Exception {
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

        assertEquals(result.size(), 1);
        ConsumerAssignment assignment = findByName(result, "consumer-1");
        assertNotNull(assignment);
        assertEquals(assignment.assignedSegments().size(), 4);
        assertEquals(assignment.layoutEpoch(), 0);
    }

    @Test
    public void testTwoConsumersBalanced() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);
        assertEquals(findByName(result, "consumer-2").assignedSegments().size(), 2);
    }

    @Test
    public void testThreeConsumersWithFourSegments() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-3", 3L, openCnx()).get();

        assertEquals(result.size(), 3);
        int total = result.values().stream()
                .mapToInt(a -> a.assignedSegments().size())
                .sum();
        assertEquals(total, 4);

        Set<Long> assignedIds = new HashSet<>();
        for (ConsumerAssignment assignment : result.values()) {
            for (ConsumerAssignment.AssignedSegment seg : assignment.assignedSegments()) {
                assertTrue(assignedIds.add(seg.segmentId()),
                        "Segment " + seg.segmentId() + " assigned to multiple consumers");
            }
        }
        assertEquals(assignedIds.size(), 4);
    }

    @Test
    public void testUnregisterConsumerRebalances() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.unregisterConsumer("consumer-2", 2L).get();

        assertEquals(result.size(), 1);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 4);
    }

    @Test
    public void testLayoutChangeRebalances() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

        SegmentLayout newLayout = initialLayout.splitSegment(0, 0L);
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.onLayoutChange(newLayout).get();

        // After the split: segment 0 is sealed, two new active children take its place,
        // and segments 1..3 stay active. The default test coordinator runs without a
        // SegmentDrainChecker, so parent-drain ordering is disabled and every segment in
        // the DAG (active + sealed) is assigned — 5 active + 1 sealed = 6.
        assertEquals(result.size(), 1);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 6);
    }

    /**
     * Coordinator running with a {@link SegmentDrainChecker} must hold back active
     * children until <em>every</em> sealed parent is reported as drained. Until then
     * only the sealed parent and the unrelated initial active segments make it into
     * the assignment.
     */
    @Test
    public void testActiveChildrenBlockedUntilParentDrained() throws Exception {
        // Re-create the coordinator with a controllable drain checker. We start with no
        // sealed segments reported as drained.
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        SegmentDrainChecker checker = (segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId()));
        SubscriptionCoordinator orderedCoordinator = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout, resources, scheduler, Duration.ofMillis(200),
                checker, Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

            SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
            Map<ConsumerSession, ConsumerAssignment> result =
                    orderedCoordinator.onLayoutChange(afterSplit).get();

            // Layout: segment 0 sealed (parent=∅), segments 1..3 active (parent=∅),
            // segments 4 + 5 active (parent=[0]). Children of 0 must be excluded until
            // 0 is drained.
            ConsumerAssignment a = findByName(result, "consumer-1");
            assertNotNull(a);
            Set<Long> assigned = new HashSet<>(segmentIds(a));
            assertTrue(assigned.containsAll(Set.of(0L, 1L, 2L, 3L)),
                    "sealed parent + initial active children must be assigned, got " + assigned);
            assertFalse(assigned.contains(4L), "child of un-drained parent must be blocked");
            assertFalse(assigned.contains(5L), "child of un-drained parent must be blocked");

            // Mark the parent drained — the next poll should pick it up: the children
            // become assigned and the drained parent retires from the assignment (keeping
            // it would pin consumers to a dead segment).
            drained.add(0L);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                Set<Long> nowAssigned = new HashSet<>(segmentIds(
                        findByName(orderedCoordinator.currentAssignment(), "consumer-1")));
                assertTrue(nowAssigned.containsAll(Set.of(1L, 2L, 3L, 4L, 5L)),
                        "after parent drain, children + active segments must be assigned, got "
                                + nowAssigned);
                assertFalse(nowAssigned.contains(0L),
                        "the drained parent must retire from the assignment");
            });
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * A sealed segment is held back like an active one: after 0 splits into 4 and 5 and 5
     * splits again into 6 and 7, a subscription still behind on 0 must not read 5, which
     * holds newer messages of the same keys.
     */
    @Test
    public void testSealedChildBlockedUntilParentDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "only the root of the split lineage may be read");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 5L),
                    "0's children are read once 0 is drained, 5's children still wait");

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 6L, 7L));
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * A segment that received nothing before it was split is drained as soon as it is sealed,
     * while its own parent can still have backlog: its children must keep waiting for that
     * parent, not just for the empty segment.
     */
    @Test
    public void testGrandchildrenBlockedUntilRootDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "5's children must wait for 0, not just for 5");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 6L, 7L));
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsTrackEveryAncestorAndExcludeDrainedSegments() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            assertThat(orderedCoordinator.isCheckpointGroup()).as("STREAM coordinator").isFalse();
            assertThat(orderedCoordinator.getBlockedSegmentIds()).as("initial roots have no ancestors").isEmpty();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();

            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("both sealed children and active descendants wait for their ancestors")
                    .containsExactlyInAnyOrder(4L, 5L, 6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("a drained segment is retired, but its children still wait for the undrained root")
                    .containsExactlyInAnyOrder(4L, 6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("all ancestors drained releases every descendant").isEmpty();
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsClearAsAncestorsDrainInOrder() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("only grandchildren still wait for their direct parent")
                    .containsExactlyInAnyOrder(6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("drained ancestors are retired rather than reported as blocked").isEmpty();
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsDisabledWithoutDrainCheckerAndForCheckpointGroup() throws Exception {
        coordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
        assertThat(coordinator.isCheckpointGroup()).as("consumer type not yet known").isFalse();
        assertThat(coordinator.getBlockedSegmentIds()).as("ordering is disabled without a drain checker").isEmpty();

        coordinator.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(false));
        assertThat(coordinator.getBlockedSegmentIds()).as("STREAM ordering enabled")
                .containsExactlyInAnyOrder(4L, 5L, 6L, 7L);

        coordinator.markCheckpointGroup();
        assertThat(coordinator.isCheckpointGroup()).as("checkpoint consumer type is remembered").isTrue();
        assertThat(coordinator.getBlockedSegmentIds()).as("checkpoint groups have no broker ancestor blocking")
                .isEmpty();
    }

    /** A merged segment waits for the ancestors of both segments it merges. */
    @Test
    public void testMergedChildBlockedUntilGrandparentDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            // 0 splits into 4 and 5, which merge back into 6.
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).mergeSegments(4, 5, 0L)).get();

            orderedCoordinator.markSegmentsDrained(Set.of(4L, 5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "6 must wait for 0, not just for 4 and 5");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 6L));
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * After the drain poller has backed off, a fresh consumer registration must cancel
     * the long-delay scheduled task and re-arm at the initial delay — otherwise the new
     * consumer would wait the full backed-off delay before its first drain check.
     * Regression for the review note: {@code ensureDrainPollerRunning} alone is a no-op
     * when a task is already scheduled, so progress events have to cancel-and-rearm.
     */
    @Test
    public void testFreshRegisterCancelsBackedOffPollAndRearmsImmediately() throws Exception {
        java.util.concurrent.atomic.AtomicInteger checks = new java.util.concurrent.atomic.AtomicInteger();
        SegmentDrainChecker checker = (segment, sub) -> {
            checks.incrementAndGet();
            return CompletableFuture.completedFuture(false);
        };
        // Initial 50ms, max 5s — exponential, several polls happen quickly.
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout.splitSegment(0, 0L), resources, scheduler,
                Duration.ofMillis(200), checker, Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            c.registerConsumer("consumer-1", 1L, openCnx()).get();
            // Let a few polls happen so the backoff grows past the initial delay.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> checks.get() >= 3);

            int countBefore = checks.get();
            // Pretend the long-delay task is in flight by registering another consumer —
            // the reset+rearm helper must fire a fresh check at ~initial delay (50ms).
            c.registerConsumer("consumer-2", 2L, openCnx()).get();
            // 250ms is well under any plausible backed-off delay; if the task wasn't
            // cancelled and re-armed, no new check would land in this window.
            Thread.sleep(250);
            assertTrue(checks.get() > countBefore,
                    "register-on-progress must cancel pending task and re-arm at initial delay");
        } finally {
            c.close();
        }
    }

    /**
     * close() during an in-flight poll must prevent the {@code whenComplete} rearm path
     * from scheduling a new task — otherwise the controller goes away while a stale
     * drain check is queued for execution.
     */
    @Test
    public void testCloseRaceWithInFlightPollDoesNotLeakRearm() throws Exception {
        // Drain checker that blocks until released — gives us a deterministic in-flight
        // window that overlaps with close().
        CompletableFuture<Boolean> blocking = new CompletableFuture<>();
        java.util.concurrent.atomic.AtomicInteger checks = new java.util.concurrent.atomic.AtomicInteger();
        SegmentDrainChecker checker = (segment, sub) -> {
            checks.incrementAndGet();
            return blocking;
        };
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout.splitSegment(0, 0L), resources, scheduler,
                Duration.ofMillis(200), checker, Duration.ofMillis(20), Duration.ofSeconds(1));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        // Wait until at least one poll has started.
        Awaitility.await().atMost(2, TimeUnit.SECONDS).until(() -> checks.get() >= 1);

        c.close();
        // Release the in-flight check after close — its whenComplete will run with
        // closed=true and must NOT schedule another task.
        blocking.complete(false);

        int countAfterClose = checks.get();
        Thread.sleep(200);
        assertEquals(checks.get(), countAfterClose,
                "no further drain checks should fire after close()");
    }

    /**
     * On controller-leader failover the restore path creates a coordinator without
     * knowing the consumer type (not yet persisted in metadata). It must default to
     * <em>no parent-drain enforcement</em> — picking STREAM as a "conservative default"
     * would deadlock CHECKPOINT subscriptions, whose parents never report drained.
     */
    @Test
    public void testRestoredCoordinatorStartsWithoutParentDrainOrdering() throws Exception {
        // restoreConsumers installs a session and computes assignment immediately. With
        // no drain checker the active children of the (sealed) split parent are eligible
        // right away.
        coordinator.restoreConsumers(java.util.List.of("consumer-1"));
        SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.onLayoutChange(afterSplit).get();
        ConsumerAssignment a = findByName(result, "consumer-1");
        assertNotNull(a);
        Set<Long> assigned = new HashSet<>(segmentIds(a));
        // 4 active + 1 sealed + 2 split children — restore-path coordinator has no
        // checker so children are NOT held back.
        assertEquals(assigned.size(), 6,
                "restored coordinator (no drain checker) must hand out every DAG segment "
                        + "right away to avoid deadlocking CHECKPOINT/QUEUE subs, got "
                        + assigned);
    }

    /**
     * After a STREAM consumer reconnects to a restored coordinator, the controller is
     * expected to install a real drain checker via
     * {@link SubscriptionCoordinator#installDrainChecker(SegmentDrainChecker)}. Once
     * installed, parent-drain ordering kicks in: children of an un-drained parent get
     * filtered out of the next assignment.
     */
    @Test
    public void testInstallDrainCheckerAfterRestoreEnablesOrdering() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
        coordinator.onLayoutChange(afterSplit).get();
        // No checker yet → all 6 segments assigned.
        assertEquals(segmentIds(findByName(coordinator.currentAssignment(), "consumer-1")).size(),
                6);

        // Install a checker that says "nothing is drained" → children of segment 0 must
        // disappear from the next assignment.
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        coordinator.installDrainChecker((segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId())));
        Set<Long> assigned = new HashSet<>(segmentIds(
                findByName(coordinator.currentAssignment(), "consumer-1")));
        // Parent stays (sealed always assignable); children of 0 are blocked.
        assertTrue(assigned.contains(0L) && assigned.contains(1L) && assigned.contains(2L)
                        && assigned.contains(3L),
                "sealed parent + initial active segments must remain, got " + assigned);
        assertEquals(assigned.size(), 4,
                "active children of un-drained parent must be filtered after install, got "
                        + assigned);
    }

    @Test
    public void testEmptyAfterAllConsumersRemoved() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.unregisterConsumer("consumer-1", 1L).get();

        assertTrue(result.isEmpty());
        assertTrue(coordinator.getConsumers().isEmpty());
    }

    @Test
    public void testAssignmentDeterminism() throws Exception {
        coordinator.registerConsumer("consumer-a", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result1 =
                coordinator.registerConsumer("consumer-b", 2L, openCnx()).get();

        SubscriptionCoordinator coordinator2 = new SubscriptionCoordinator("test-sub", topicName,
                initialLayout, resources, scheduler, Duration.ofMillis(200));
        coordinator2.registerConsumer("consumer-a", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result2 =
                coordinator2.registerConsumer("consumer-b", 2L, openCnx()).get();

        assertEquals(segmentIds(findByName(result1, "consumer-a")),
                segmentIds(findByName(result2, "consumer-a")));
        assertEquals(segmentIds(findByName(result1, "consumer-b")),
                segmentIds(findByName(result2, "consumer-b")));
    }

    // --- Session lifecycle tests ---

    @Test
    public void testReconnectWithinGracePeriodPreservesAssignment() throws Exception {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        // consumer-1 drops
        coordinator.onConsumerDisconnect("consumer-1", cnx1);
        assertEquals(coordinator.getConsumers().size(), 2,
                "session should still be tracked during grace period");

        // Reconnect within the grace period with a new connection
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 99L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);
        assertEquals(findByName(result, "consumer-2").assignedSegments().size(), 2);

        // The session was not recreated — still 2 consumers, and consumer-1 is reconnected
        ConsumerSession reconnected = coordinator.getConsumers().stream()
                .filter(s -> s.getConsumerName().equals("consumer-1"))
                .findFirst().orElseThrow();
        assertTrue(reconnected.isConnected());
        assertEquals(reconnected.getConsumerId(), 99L);
    }

    @Test
    public void testExpiredSessionIsEvictedAfterGracePeriod() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).join();
        assertEquals(coordinator.getConsumers().size(), 2);

        coordinator.onConsumerDisconnect("consumer-1", cnx1);

        // Grace period is 200ms in tests — wait for eviction
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            Set<ConsumerSession> active = coordinator.getConsumers();
            assertEquals(active.size(), 1);
            assertEquals(active.iterator().next().getConsumerName(), "consumer-2");
        });
    }

    @Test
    public void testQueuedExpiryDoesNotEvictAReconnectedConsumerOnItsNextDisconnect() throws Exception {
        CompletableFuture<Supplier<CompletableFuture<Void>>> queued = new CompletableFuture<>();
        coordinator.setEvictionScheduler(queued::complete);
        TransportCnx first = openCnx();
        coordinator.registerConsumer("a", 1L, first).get();
        coordinator.onConsumerDisconnect("a", first);
        var expiry = queued.get(5, TimeUnit.SECONDS);

        TransportCnx second = openCnx();
        coordinator.registerConsumer("a", 2L, second).get();
        coordinator.onConsumerDisconnect("a", second);
        expiry.get().get(5, TimeUnit.SECONDS);

        assertThat(coordinator.getConsumers()).extracting(ConsumerSession::getConsumerId).containsExactly(2L);
        verify(resources, never()).unregisterConsumerAsync(any(), anyString(), anyString());
    }

    @Test
    public void testCloseOfPreviousConnectionAfterReconnectIsIgnored() throws Exception {
        TransportCnx previousCnx = openCnx();
        TransportCnx currentCnx = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, previousCnx).get();
        // The consumer registers again on a new connection, keeping its consumer id as the Java
        // client does, before the broker notices that the previous connection is gone.
        coordinator.registerConsumer("consumer-1", 1L, currentCnx).get();
        clearInvocations(currentCnx);

        // Only now does the previous connection close.
        coordinator.onConsumerDisconnect("consumer-1", previousCnx);

        ConsumerSession session = coordinator.getConsumers().iterator().next();
        assertThat(session.isConnected())
                .as("the session is attached to the new connection, which is still open")
                .isTrue();
        assertThat(session.getCnx()).as("the session's connection").isSameAs(currentCnx);
        assertThat((Object) session.getGraceTimer()).as("no grace period must start").isNull();

        // The consumer still gets the rebalance that a new consumer causes.
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();
        verify(currentCnx).sendScalableConsumerAssignment(eq(1L), any());

        // The close of the connection the session is attached to still starts the grace period.
        coordinator.onConsumerDisconnect("consumer-1", currentCnx);
        assertThat(session.isConnected()).as("the session once its own connection closed").isFalse();
        assertThat((Object) session.getGraceTimer()).as("the grace period timer").isNotNull();
    }

    @Test
    public void testClosedCoordinatorNeitherRegistersNorPushes() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        CompletableFuture<Void> persisted = new CompletableFuture<>();
        when(resources.registerConsumerAsync(any(), anyString(), eq("consumer-2"))).thenReturn(persisted);
        TransportCnx cnx2 = openCnx();
        CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> inFlight =
                coordinator.registerConsumer("consumer-2", 2L, cnx2);

        // The controller stops serving as the leader while consumer-2 registers.
        coordinator.close();
        clearInvocations(cnx1);
        persisted.complete(null);
        coordinator.onLayoutChange(initialLayout.splitSegment(0, System.currentTimeMillis()));

        assertTrue(inFlight.isCompletedExceptionally(), "the registration completing after close must fail");
        assertTrue(coordinator.registerConsumer("consumer-3", 3L, openCnx())
                .isCompletedExceptionally(), "a registration after close must fail");
        verify(cnx1, never()).sendScalableConsumerAssignment(anyLong(), any());
        verify(cnx2, never()).sendScalableConsumerAssignment(anyLong(), any());
    }

    @Test
    public void testClosedCoordinatorDoesNotEvictExpiredSession() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        coordinator.onConsumerDisconnect("consumer-1", cnx1);

        // The controller stops serving as the leader: the session is the next leader's to restore.
        coordinator.close();

        // Past the 200ms grace period, the persisted registration must still be there.
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).untilAsserted(() ->
                verify(resources, never()).unregisterConsumerAsync(topicName, "test-sub", "consumer-1"));
    }

    @Test
    public void testRestoreConsumersInstallsDisconnectedSessions() {
        Map<ConsumerSession, ConsumerAssignment> assignments =
                coordinator.restoreConsumers(List.of("consumer-1", "consumer-2"));

        assertEquals(assignments.size(), 2);
        assertEquals(coordinator.getConsumers().size(), 2);
        // Restored sessions start in the disconnected state
        for (ConsumerSession session : coordinator.getConsumers()) {
            assertFalse(session.isConnected());
            assertNotNull(session.getGraceTimer());
        }
    }

    @Test
    public void testRestoredConsumerResumesAssignmentOnReconnect() throws Exception {
        coordinator.restoreConsumers(List.of("consumer-1", "consumer-2"));

        // Reconnect consumer-1 — it should find its existing session and reuse the assignment
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 42L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);

        ConsumerSession reconnected = coordinator.getConsumers().stream()
                .filter(s -> s.getConsumerName().equals("consumer-1"))
                .findFirst().orElseThrow();
        assertTrue(reconnected.isConnected());
    }

    // --- PIP-486 entry-bucket assignment ---

    @Test
    public void testSingleBucketSegmentsHaveNoBucketRanges() throws Exception {
        // The default 4-segment layout is N=1 per segment: each whole segment is assigned to one
        // consumer with empty bucketRanges (single-active / Exclusive).
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        for (ConsumerAssignment.AssignedSegment seg : findByName(result, "consumer-1").assignedSegments()) {
            assertTrue(seg.bucketRanges().isEmpty());
        }
    }

    @Test
    public void testLoneConsumerOwnsBucketedSegmentWhole() throws Exception {
        // One segment with N=4 entry-buckets, one consumer: no surplus, so the segment stays whole
        // (empty bucketRanges -> Exclusive single-active dispatch).
        SubscriptionCoordinator c = bucketedCoordinator();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-1", 1L, openCnx()).get();

        ConsumerAssignment assignment = findByName(result, "consumer-1");
        assertEquals(assignment.assignedSegments().size(), 1);
        assertTrue(assignment.assignedSegments().get(0).bucketRanges().isEmpty());
    }

    @Test
    public void testSurplusConsumersFanOutBucketedSegment() throws Exception {
        // One segment with N=4 entry-buckets, two consumers: the surplus consumer shares the
        // segment. Every sharer carries the segment's FULL bucket boundary list (identical for
        // all) — which buckets each consumer owns is decided broker-side by the segment
        // dispatcher, and handoffs drain broker-side.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(result.size(), 2);
        for (ConsumerAssignment assignment : result.values()) {
            assertEquals(assignment.assignedSegments().size(), 1);
            ConsumerAssignment.AssignedSegment seg = assignment.assignedSegments().get(0);
            assertEquals(seg.segmentId(), 0);
            assertEquals(seg.bucketRanges(), List.of(
                HashRange.of(0x0000, 0x3FFF), HashRange.of(0x4000, 0x7FFF),
                HashRange.of(0x8000, 0xBFFF), HashRange.of(0xC000, 0xFFFF)));
        }
    }

    @Test
    public void testFanOutCapsAtBucketCountAndLeavesRestIdle() throws Exception {
        // One segment with N=4 entry-buckets, five consumers: four sharers (each carrying the full
        // boundary list); the fifth exceeds the segment's bucket capacity and stays idle.
        SubscriptionCoordinator c = bucketedCoordinator();
        for (int i = 1; i <= 4; i++) {
            c.registerConsumer("consumer-" + i, i, openCnx()).get();
        }
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-5", 5L, openCnx()).get();

        assertEquals(result.size(), 5);
        int idle = 0;
        int sharers = 0;
        for (ConsumerAssignment assignment : result.values()) {
            if (assignment.assignedSegments().isEmpty()) {
                idle++;
                continue;
            }
            sharers++;
            assertEquals(assignment.assignedSegments().get(0).bucketRanges(), List.of(
                HashRange.of(0x0000, 0x3FFF), HashRange.of(0x4000, 0x7FFF),
                HashRange.of(0x8000, 0xBFFF), HashRange.of(0xC000, 0xFFFF)));
        }
        assertEquals(idle, 1);
        assertEquals(sharers, 4);
    }

    @Test
    public void testCompactedMemberDisablesSharingUntilItLeaves() throws Exception {
        SubscriptionCoordinator c = bucketedCoordinator();
        c.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(true));
        c.restoreConsumers(List.of("a", "b", "c"));
        TransportCnx peer = mock(TransportCnx.class);
        c.registerConsumer("a", 1L, peer).get();
        c.registerConsumer("b", 2L, mock(TransportCnx.class)).get();
        clearInvocations(peer);

        // After controller failover the compacted member may reconnect last.
        var mixed = c.registerConsumer("c", 3L, mock(TransportCnx.class), true).get();
        verify(peer).sendScalableConsumerAssignment(eq(1L), any());
        assertFalse(c.canShareSegmentsByEntryBucket());
        assertTrue(findByName(mixed, "a").assignedSegments().get(0).bucketRanges().isEmpty());
        assertTrue(findByName(mixed, "b").assignedSegments().isEmpty());
        assertTrue(findByName(mixed, "c").assignedSegments().isEmpty());

        var shared = c.unregisterConsumer("c", 3L).get();
        assertTrue(c.canShareSegmentsByEntryBucket());
        assertFalse(findByName(shared, "a").assignedSegments().get(0).bucketRanges().isEmpty());
        assertFalse(findByName(shared, "b").assignedSegments().get(0).bucketRanges().isEmpty());
    }

    @Test
    public void testCheckpointGroupNeverSharesSegment() throws Exception {
        // One segment with N=4 entry-buckets and three members of a CHECKPOINT group. A member reads
        // the segment through its own Reader, so instead of fanning out by entry-bucket the segment
        // goes whole to one member and the surplus members stay idle.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.markCheckpointGroup();
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.registerConsumer("consumer-2", 2L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-3", 3L, openCnx()).get();

        assertEquals(result.size(), 3);
        ConsumerAssignment owner = findByName(result, "consumer-1");
        assertEquals(owner.assignedSegments().size(), 1);
        assertTrue(owner.assignedSegments().get(0).bucketRanges().isEmpty());
        assertTrue(findByName(result, "consumer-2").assignedSegments().isEmpty());
        assertTrue(findByName(result, "consumer-3").assignedSegments().isEmpty());
    }

    @Test
    public void testRestoredCheckpointGroupNeverSharesSegmentOnReconnect() throws Exception {
        // Controller failover: the restored coordinator doesn't know its consumer type. The
        // controller marks the CHECKPOINT group before the first member's reconnect computes the
        // assignment it sends.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.restoreConsumers(List.of("consumer-1", "consumer-2", "consumer-3"));
        c.markCheckpointGroup();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 1);
        assertTrue(findByName(result, "consumer-1").assignedSegments().get(0).bucketRanges().isEmpty());
        assertTrue(findByName(result, "consumer-2").assignedSegments().isEmpty());
        assertTrue(findByName(result, "consumer-3").assignedSegments().isEmpty());
    }

    @Test
    public void testOnlyAStreamSubscriptionCanShareSegmentsByEntryBucket() {
        // No drain checker: the consumer type is unknown (e.g. restored on failover), and the
        // subscription may be a checkpoint group.
        assertFalse(coordinator.canShareSegmentsByEntryBucket());
        // A STREAM register installs the drain checker.
        coordinator.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(true));
        assertTrue(coordinator.canShareSegmentsByEntryBucket());
        // Once marked as a checkpoint group, the subscription gets whole segments only.
        coordinator.markCheckpointGroup();
        assertFalse(coordinator.canShareSegmentsByEntryBucket());
    }

    @Test
    public void testLegacySegmentIsAssignedTheTopicItWraps() throws Exception {
        // A regular-to-scalable migration (PIP-475) keeps the old topic as a sealed legacy parent, which
        // has no segment:// topic of its own.
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub", topicName,
                SegmentLayout.fromMetadata(ScalableTopicController.createMigratedMetadata(
                        TopicName.get("persistent://tenant/ns/my-topic"), 0, 1)),
                resources, scheduler, Duration.ofMillis(200));

        ConsumerAssignment assignment = findByName(
                c.registerConsumer("consumer-1", 1L, openCnx()).get(), "consumer-1");

        assertEquals(assignment.assignedSegments().stream().collect(Collectors.toMap(
                        ConsumerAssignment.AssignedSegment::segmentId,
                        ConsumerAssignment.AssignedSegment::underlyingTopicName)),
                Map.of(0L, "persistent://tenant/ns/my-topic",
                        1L, "segment://tenant/ns/my-topic/0000-ffff-1"));
    }

    private SubscriptionCoordinator bucketedCoordinator() {
        // One segment carrying the whole default budget: N = 4 entry-buckets.
        return new SubscriptionCoordinator("test-sub", topicName,
                SegmentLayout.fromMetadata(ScalableTopicController.createInitialMetadata(1, 4, Map.of())),
                resources, scheduler, Duration.ofMillis(200));
    }

    // --- Helpers ---

    /**
     * PIP-486 review: a sealed parent must retire from the assignable set once drained.
     * Rollover topology (parent sealed with 4 buckets, same-range successor with 8), five
     * consumers: before the drain the parent's buckets cap the group at 4 owners (successor
     * gated, one consumer idle); after the drain every consumer moves to the successor and
     * none stays pinned to the dead parent.
     */
    @Test
    public void testDrainedParentRetiresFromAssignment() throws Exception {
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        SegmentDrainChecker checker = (segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId()));
        SegmentLayout base = SegmentLayout.fromMetadata(
                ScalableTopicController.createInitialMetadata(1, 4, Map.of()));
        SegmentLayout rolled = base.rebucketSegment(0, EntryBucketSplits.equalWidth(8), 0L);
        SubscriptionCoordinator coordinator = new SubscriptionCoordinator("test-sub",
                topicName, base, resources, scheduler, Duration.ofMillis(200),
                checker, Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            for (int i = 1; i <= 5; i++) {
                coordinator.registerConsumer("consumer-" + i, i, openCnx()).get();
            }
            Map<ConsumerSession, ConsumerAssignment> before = coordinator.onLayoutChange(rolled).get();
            assertEquals(countAssignedTo(before, 0L), 4,
                    "undrained parent caps the group at its 4 buckets");
            assertEquals(countAssignedTo(before, 1L), 0,
                    "successor must be gated while the parent is undrained");
            assertEquals(countIdle(before), 1, "one consumer beyond the parent's capacity idles");

            drained.add(0L);
            coordinator.markSegmentsDrained(Set.of(0L));
            Map<ConsumerSession, ConsumerAssignment> after = coordinator.onLayoutChange(rolled).get();
            assertEquals(countAssignedTo(after, 0L), 0,
                    "a drained parent must not be assigned to anyone");
            assertEquals(countAssignedTo(after, 1L), 5,
                    "every consumer moves to the successor");
            assertEquals(countIdle(after), 0);
        } finally {
            coordinator.close();
        }
    }

    private static int countAssignedTo(Map<ConsumerSession, ConsumerAssignment> m, long segmentId) {
        int count = 0;
        for (ConsumerAssignment a : m.values()) {
            for (var seg : a.assignedSegments()) {
                if (seg.segmentId() == segmentId) {
                    count++;
                    break;
                }
            }
        }
        return count;
    }

    private static int countIdle(Map<ConsumerSession, ConsumerAssignment> m) {
        int count = 0;
        for (ConsumerAssignment a : m.values()) {
            if (a.assignedSegments().isEmpty()) {
                count++;
            }
        }
        return count;
    }

    /**
     * PIP-486 review: the identity guard on explicit unregister. A same-name rejoin attaches
     * a new consumer id to the session; a leave carrying the OLD id (the departed consumer's)
     * must not remove the rejoined session, while a leave with the current id must.
     */
    @Test
    public void testUnregisterWithStaleConsumerIdKeepsRejoinedSession() throws Exception {
        coordinator.registerConsumer("c1", 1L, openCnx()).get();
        // Same-name rejoin: the reconnect branch attaches the new id to the existing session.
        coordinator.registerConsumer("c1", 2L, openCnx()).get();

        // The departed consumer's leave (id 1) arrives after the rejoin: no-op.
        coordinator.unregisterConsumer("c1", 1L).get();
        assertEquals(coordinator.getConsumers().size(), 1,
                "a stale-id leave must not remove the rejoined session");

        // A leave with the live id removes it.
        coordinator.unregisterConsumer("c1", 2L).get();
        assertEquals(coordinator.getConsumers().size(), 0);
    }

    /** A coordinator with parent-drain ordering, whose segments only drain through markSegmentsDrained. */
    private SubscriptionCoordinator coordinatorDrainedOnlyByTest() {
        return new SubscriptionCoordinator("test-sub", topicName, initialLayout, resources, scheduler,
                Duration.ofMillis(200), (segment, sub) -> CompletableFuture.completedFuture(false),
                Duration.ofMillis(50), Duration.ofSeconds(5));
    }

    private static Set<Long> assignedTo(SubscriptionCoordinator c, String consumerName) {
        return new HashSet<>(segmentIds(findByName(c.currentAssignment(), consumerName)));
    }

    private static ConsumerAssignment findByName(Map<ConsumerSession, ConsumerAssignment> m, String name) {
        return m.entrySet().stream()
                .filter(e -> name.equals(e.getKey().getConsumerName()))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElse(null);
    }

    private static List<Long> segmentIds(ConsumerAssignment assignment) {
        return assignment.assignedSegments().stream()
                .map(ConsumerAssignment.AssignedSegment::segmentId)
                .toList();
    }
}
