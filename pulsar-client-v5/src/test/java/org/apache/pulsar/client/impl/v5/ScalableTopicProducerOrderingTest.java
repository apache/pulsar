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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.NotFoundException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerFencedException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.v5.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The per-key ordering of {@link ScalableTopicProducer}'s async sends across layout changes, driven
 * step by step: the layouts are applied by the test, the segment producers are fakes whose sends
 * the test acknowledges or fails, and the dispatch executor runs its tasks on the test thread.
 *
 * <p>The layouts: segment 0 covers every key; it splits into segment 1 (the low half of the hash
 * space) and segment 2 (the high half); segment 1 then splits into segments 3 and 4. Or segments 1
 * and 2 merge into segment 5, which then splits into segments 6 (the low half) and 7 (the high half).
 */
public class ScalableTopicProducerOrderingTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/ordering-test");

    private static final ClientSegmentLayout L0 = layout(0);
    private static final ClientSegmentLayout L1 = layout(1);
    private static final ClientSegmentLayout L2 = layout(2);
    /** L2 with its segments 3, 4 and 2 merged into segment 9. */
    private static final ClientSegmentLayout ALL_MERGED = layout(3);
    private static final ClientSegmentLayout MERGED = mergedLayout(false);
    private static final ClientSegmentLayout MERGED_THEN_SPLIT = mergedLayout(true);

    /** A key of segments 3 and 6, and so of segments 1, 5 and 0. */
    private static final String KEY_A = keyIn(0x0000, 0x3fff);
    /** A key of segments 2 and 7, and so of segments 5 and 0. */
    private static final String KEY_B = keyIn(0x8000, 0xffff);

    /** A message handed to a segment producer, with the future its result is delivered on. */
    private record Sent(long segmentId, String key, String value, CompletableFuture<MessageId> result) {
    }

    private final List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
    private final Set<Long> closedSegments = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> segmentIds = new HashMap<>();
    private final List<TestTimeout> sendTimeouts = new ArrayList<>();
    /** What the segment producers' {@code getLastSequenceId} returns, -1 by default. */
    private final Map<Long, Long> lastSequenceIds = new ConcurrentHashMap<>();
    private TestExecutor dispatchExecutor;
    private ExecutorService completionExecutor;
    private ExecutorProvider external;
    /** What the segment producers' {@code closeAsync} returns. */
    private volatile CompletableFuture<Void> segmentCloseResult;
    private MemoryLimitController memory;
    private PulsarClientImpl v4;
    private PulsarClientV5 client;
    private DagWatchClient.LayoutChangeListener listener;
    private ScalableTopicProducer<String> producer;

    @BeforeMethod
    public void setup() {
        sent.clear();
        sendTimeouts.clear();
        closedSegments.clear();
        lastSequenceIds.clear();
        segmentCloseResult = CompletableFuture.completedFuture(null);
        for (var layout : List.of(L0, L1, L2, ALL_MERGED, MERGED, MERGED_THEN_SPLIT)) {
            for (var segment : layout.activeSegments()) {
                segmentIds.put(segment.attachTopicName(), segment.segmentId());
            }
        }
        dispatchExecutor = new TestExecutor();
        completionExecutor = MoreExecutors.newDirectExecutorService();
        memory = new MemoryLimitController(64 * 1024 * 1024);
        v4 = mock(PulsarClientImpl.class);
        external = mock(ExecutorProvider.class);
        Timer timer = mock(Timer.class);
        when(v4.timer()).thenReturn(timer);
        when(timer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            long delay = invocation.getArgument(1);
            TimeUnit unit = invocation.getArgument(2);
            TestTimeout timeout = new TestTimeout(timer, task, unit.toNanos(delay));
            sendTimeouts.add(timeout);
            return timeout;
        });
        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
        when(v4.getMemoryLimitController()).thenReturn(memory);
        when(v4.getInternalExecutorService()).thenReturn(dispatchExecutor);
        when(v4.eventLoopGroup()).thenReturn(eventLoopGroup);
        when(eventLoopGroup.iterator()).thenAnswer(__ -> Collections.emptyIterator());
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(completionExecutor);
        when(v4.createSegmentProducerAsync(any(), any())).thenAnswer(invocation -> {
            ProducerConfigurationData conf = invocation.getArgument(0);
            return CompletableFuture.completedFuture(segmentProducer(segmentIds.get(conf.getTopicName())));
        });
        when(v4.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        client = new PulsarClientV5(v4, "test", null);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (producer != null) {
            producer.closeAsync();
            dispatchExecutor.paused = false;
            dispatchExecutor.runAll();
        }
        completionExecutor.shutdown();
    }

    @Test
    public void resendsTheSendsOfASealedSegmentBeforeTheNewerOnes() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var b1 = send(KEY_B, "b1");
        assertThat(values(0)).containsExactly("a1", "b1");

        // The split: segment 0 retires, and the new sends of its keys, every key, are held.
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        var b2 = send(KEY_B, "b2");
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        assertThat(sent).hasSize(2);

        // Segment 0 is sealed: its sends fail, and are re-sent before the held ones.
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(1)).containsExactly("a1", "a2");
        assertThat(values(2)).containsExactly("b1", "b2");
        assertThat(producer.sendsParkedOrHeld.get()).isEqualTo(4);

        complete(1, null);
        complete(2, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(segmentOf(a2)).isEqualTo(1);
        assertThat(segmentOf(b1)).isEqualTo(2);
        assertThat(segmentOf(b2)).isEqualTo(2);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void retirementRetriesStayBoundedWhenTheConfiguredSendTimeoutIsLonger() {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);

        // A send timeout is an additional bound, not permission to retry indefinitely. Drive the
        // original retirement checks explicitly; no scheduler timing is needed for this contract.
        for (int check = 1; check < 10; check++) {
            producer.checkRetirement(0, check);
            dispatchExecutor.runAll();
            assertThat(a1).isNotDone();
            assertThat(producer.waitingSendCount()).isEqualTo(1);
        }
        producer.checkRetirement(0, 10);
        dispatchExecutor.runAll();
        assertThat(a1).isCompletedExceptionally();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(sendTimeouts).hasSize(1).allMatch(TestTimeout::isCancelled);

        // A layout arriving after exhaustion must not send the failed message again.
        applyLayout(L1, L0);
        assertThat(values(1)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aParkedSendExpiresWithATimeoutCausedByItsSegmentFailure() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        assertThat(sendTimeouts).hasSize(1);
        assertThat(sendTimeouts.get(0).delayNanos).isPositive().isLessThanOrEqualTo(TimeUnit.SECONDS.toNanos(1));

        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class)
                .withCause(terminated);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void reSendingDoesNotRestartTheLogicalSendTimeout() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);
        var a2 = send(KEY_A, "a2");
        TestTimeout originalTimeout = sendTimeouts.get(0);
        applyLayout(L1, L0);
        assertThat(values(1)).containsExactly("a1", "a2");
        assertThat(sendTimeouts).hasSize(2);
        assertThat(originalTimeout.isCancelled()).isFalse();

        // The original timer still owns a1's deadline after routing it to the successor. The
        // successor's eventual acknowledgement must not complete or release its reservation twice.
        originalTimeout.fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class)
                .withCause(terminated);
        assertThat(a2).isNotDone();
        complete(1, null);
        assertThat(segmentOf(a2)).isEqualTo(1);
        assertThat(sendTimeouts.get(1).isCancelled()).isTrue();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aHeldSendCanExpireWhileAnOlderSendStillBlocksItsKey() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        // Drive this timer independently: expiry of a held send must not remove the retiring
        // segment's older, unresolved send or release later sends of its key ahead of it.
        sendTimeouts.get(1).fire();
        dispatchExecutor.runAll();
        assertThat(a2).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class);
        assertThat(a1).isNotDone();
        var a3 = send(KEY_A, "a3");
        assertThat(values(1)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(1)).containsExactly("a1", "a3");
        complete(1, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(segmentOf(a3)).isEqualTo(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSendThatTimesOutBeforeProducerCreationIsNotDispatchedLater() throws Exception {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class);

        creation.complete(segmentProducer(0));
        dispatchExecutor.runAll();
        assertThat(values(0)).containsExactly("a2");
        complete(0, null);
        assertThat(segmentOf(a2)).isZero();
        assertThat(sendTimeouts.get(1).isCancelled()).isTrue();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void zeroDisablesTheLogicalSendTimeoutAndCloseStillFailsWaitingSends() {
        create(L0, 0);
        var a1 = send(KEY_A, "a1");
        complete(0, new TopicTerminatedException("sealed"));
        var a2 = send(KEY_A, "a2");
        assertThat(sendTimeouts).isEmpty();
        assertThat(a1).isNotDone();
        assertThat(a2).isNotDone();
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(a1);
        assertClosedFailure(a2);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closeCancelsTheTimeoutsOfParkedAndHeldSends() throws Exception {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        complete(0, new TopicTerminatedException("sealed"));
        var a2 = send(KEY_A, "a2");
        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(a1);
        assertClosedFailure(a2);
        assertThat(sendTimeouts).hasSize(2).allMatch(TestTimeout::isCancelled);
        for (var timeout : sendTimeouts) {
            timeout.fire();
        }
        dispatchExecutor.runAll();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aKnownDeletedTopicFailsImmediatelyAndCancelsTheSendTimeout() {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        complete(0, new NotFoundException("topic deleted"));
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(org.apache.pulsar.client.api.v5.PulsarClientException.NotFoundException.class);
        assertThat(sendTimeouts).hasSize(1).allMatch(TestTimeout::isCancelled);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** Failures that say nothing about the segment, although their text or their cause looks like it. */
    @DataProvider
    public static Object[][] misleadingFailures() {
        String text = "The producer %s can not send message to the topic %s within given timeout";
        List<Throwable> failures = new ArrayList<>();
        for (String name : List.of("AlreadyClosed", "TopicTerminated", "already terminated",
                "not found in active segments")) {
            var timeout = new org.apache.pulsar.client.api.PulsarClientException.TimeoutException(
                    String.format(text, name, "topic"));
            failures.add(timeout);
            // Their text repeats that of the cause
            failures.add(new CompletionException(timeout));
            failures.add(new org.apache.pulsar.client.api.PulsarClientException(timeout));
            // The type that the broker's unknown errors get
            failures.add(new org.apache.pulsar.client.api.PulsarClientException("Unknown error: " + name));
        }
        var closedLater = new org.apache.pulsar.client.api.PulsarClientException.TimeoutException("timed out");
        closedLater.initCause(new AlreadyClosedException("closed"));
        failures.add(closedLater);
        // Failures of their own that have such a cause, for example when a key reader uses a closed client
        for (var gone : List.of(new TopicTerminatedException("sealed"), new AlreadyClosedException("closed"))) {
            var plain = new org.apache.pulsar.client.api.PulsarClientException(gone);
            failures.add(plain);
            failures.add(new CompletionException(plain));
        }
        return failures.stream().map(failure -> new Object[]{failure}).toArray(Object[][]::new);
    }

    /**
     * The timeout of a segment producer fails all its pending messages, also those whose own timeout isn't over.
     * They can be stored: they must not be sent to another segment because of a name in the text.
     */
    @Test(dataProvider = "misleadingFailures")
    public void aFailureIsNotTakenForAGoneSegmentBecauseOfItsText(Throwable failure) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        complete(0, failure);
        applyLayout(L1, L0);

        assertThat(values(1)).isEmpty();
        assertThat(a1).isCompletedExceptionally();
        assertThat(a2).isCompletedExceptionally();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The first message ends with its own timeout, before the segment producer's timeout fails the second one. */
    @Test
    public void aMessageThatTheTimeoutOfAnOlderOneFailsIsNotSentToAnotherSegment() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertFailedWithTimeout(a1);
        assertThat(a2).isNotDone();

        complete(0, new org.apache.pulsar.client.api.PulsarClientException.TimeoutException(
                "The producer AlreadyClosed can not send message to the topic topic within given timeout"));
        applyLayout(L1, L0);
        dispatchExecutor.runAll();
        assertFailedWithTimeout(a2);
        assertThat(values(1)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    public static Object[][] creationFailures() {
        return new Object[][]{
                // The broker's unknown error, for example when a ledger is closed during a transfer
                {new org.apache.pulsar.client.api.PulsarClientException("org.apache.bookkeeper.mledger."
                        + "ManagedLedgerException$ManagedLedgerAlreadyClosedException: closed")},
                // A key reader that uses a closed client
                {new org.apache.pulsar.client.api.PulsarClientException(
                        new CompletionException(new AlreadyClosedException("closed")))}};
    }

    @Test(dataProvider = "creationFailures")
    public void aFailedProducerCreationIsNotTakenForAGoneSegment(Throwable failure) {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0);
        var a1 = send(KEY_A, "a1");
        creation.completeExceptionally(failure);
        dispatchExecutor.runAll();
        assertThat(a1).isCompletedExceptionally();

        applyLayout(L1, L0);
        dispatchExecutor.runAll();
        assertThat(sent).isEmpty();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    public static Object[][] segmentGoneFailures() {
        List<Throwable> failures = new ArrayList<>();
        for (var gone : List.of(new TopicTerminatedException("sealed"), new AlreadyClosedException("closed"))) {
            failures.add(gone);
            failures.add(new CompletionException(gone));
            failures.add(new ExecutionException(gone));
        }
        return failures.stream().map(failure -> new Object[]{failure}).toArray(Object[][]::new);
    }

    @Test(dataProvider = "segmentGoneFailures")
    public void aGoneSegmentIsRecognizedByTheTypeOfTheFailure(Throwable failure) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        complete(0, failure);
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        applyLayout(L1, L0);
        assertThat(values(1)).containsExactly("a1");
        complete(1, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(memory.currentUsage()).isZero();
    }

    /** The segment never had the message: its producer isn't created, since the layout doesn't have it any more. */
    @Test
    public void aSendRoutedBeforeALayoutDroppedItsSegmentGoesToTheSuccessor() {
        create(L0);
        producer.queuedDispatchHook = __ -> {
            producer.queuedDispatchHook = null;
            listener.onLayoutChange(L1, L0);
        };
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");

        assertThat(producer.sendsParkedOrHeld.get()).isPositive();
        assertThat(values(0)).isEmpty();
        assertThat(values(1)).containsExactly("a1", "a2");
        complete(1, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(segmentOf(a2)).isEqualTo(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void holdsOnlyTheSendsOfTheKeysOfTheRetiringSegment() {
        create(L1);
        var a1 = send(KEY_A, "a1");
        var b1 = send(KEY_B, "b1");

        // Segment 1 is terminated underneath the layout: a1 waits for the next layout, and so does
        // a2 behind it.
        complete(1, new TopicTerminatedException("terminated"));
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        // The sends of segment 2's keys, and those without a key, go out meanwhile.
        var b2 = send(KEY_B, "b2");
        assertThat(values(2)).containsExactly("b1", "b2");
        var keyless = send(null, "k");
        assertThat(sent).anyMatch(s -> s.value().equals("k"));
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        complete(2, null);
        assertThat(b1).isCompleted();
        assertThat(b2).isCompleted();
        // The keyless send, if it went to segment 1, waits for the layout too.
        complete(1, new TopicTerminatedException("terminated"));

        // Segment 1 splits: its keys' sends go to its children, in order.
        applyLayout(L2, L1);
        assertThat(valuesOfKey(3, KEY_A)).containsExactly("a1", "a2");
        completeAll();
        assertThat(segmentOf(a1)).isEqualTo(3);
        assertThat(segmentOf(a2)).isEqualTo(3);
        assertThat(keyless).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aLayoutAppliedWhileReleasingStopsTheRestOfTheBatch() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        applyLayout(L1, L0);
        // Sends without a key are not held: they start the dispatch chains of segments 1 and 2, so
        // that the re-sent a1 is handed to segment 1's producer while the batch is released.
        send(null, "k1");
        send(null, "k2");
        complete(1, null);
        complete(2, null);
        var a3 = send(KEY_A, "a3");

        // Segment 1 splits right after a1 is re-sent to it, before a2 is: a2 must wait for a1 to be
        // re-sent again, rather than go to segment 3 ahead of it.
        AtomicBoolean split = new AtomicBoolean();
        producer.afterV4EnqueueHook = __ -> {
            Sent last = sent.get(sent.size() - 1);
            if (last.segmentId() == 1 && last.value().equals("a1") && split.compareAndSet(false, true)) {
                listener.onLayoutChange(L2, L1);
            }
        };
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(split).isTrue();
        assertThat(valuesOfKey(1, KEY_A)).containsExactly("a1");
        assertThat(values(3)).isEmpty();

        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(3)).containsExactly("a1", "a2", "a3");
        completeAll();
        assertThat(segmentOf(a1)).isEqualTo(3);
        assertThat(segmentOf(a2)).isEqualTo(3);
        assertThat(segmentOf(a3)).isEqualTo(3);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closingTheClientFailsTheWaitingSendsWhenTheirReleaseIsDropped() throws Exception {
        create(L0);
        client.registerProducer(producer);
        // Shutting the v4 client down drops the dispatch executor's queued tasks.
        doAnswer(__ -> {
            dispatchExecutor.shutdownNow();
            return null;
        }).when(v4).close();

        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        // a1 fails on the sealed segment while the dispatch executor is behind: the release of a1
        // and a2 is queued when the client closes.
        dispatchExecutor.paused = true;
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(dispatchExecutor.tasks).isNotEmpty();

        client.close();
        Class<?> alreadyClosed = org.apache.pulsar.client.api.v5.PulsarClientException.AlreadyClosedException.class;
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
        assertThat(a2).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closingTheClientFailsTheSendsBehindAQueuedChainHop() {
        create(L0);
        client.registerProducer(producer);
        // The send's dispatch chain starts with a hop to the dispatch executor, which is behind.
        dispatchExecutor.paused = true;
        var a1 = send(KEY_A, "a1");
        assertThat(sent).isEmpty();

        // Closing the v4 client would drop the hop: closing the producer fails the send without it.
        var closed = client.closeAsync();
        assertThat(closed).isCompleted();
        verify(v4).closeAsync();
        assertClosedFailure(a1);
        assertThat(memory.currentUsage()).isZero();

        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        assertThat(sent).isEmpty();
    }

    @Test
    public void closingTheClientCompletesTheWaitingSendsBeforeItsExecutorsShutDown() {
        // The completion executor is behind, and closing the v4 client drops its queued tasks.
        var completions = new TestExecutor();
        completions.paused = true;
        completionExecutor = completions;
        when(external.getExecutor()).thenReturn(completionExecutor);
        when(v4.closeAsync()).thenAnswer(__ -> {
            completions.shutdownNow();
            dispatchExecutor.shutdownNow();
            return CompletableFuture.completedFuture(null);
        });
        create(L0);
        client.registerProducer(producer);

        send(KEY_A, "a1");
        applyLayout(L1, L0);
        // Held behind a1, which is in flight on the retiring segment 0.
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        assertThat(client.closeAsync()).isCompleted();
        assertClosedFailure(a2);
    }

    @Test
    public void closingTheClientWaitsForAProducerThatIsAlreadyClosing() {
        create(L0);
        client.registerProducer(producer);
        var a1 = send(KEY_A, "a1");
        assertThat(values(0)).containsExactly("a1");

        // The segment producer takes its time to close.
        var segmentClosed = new CompletableFuture<Void>();
        segmentCloseResult = segmentClosed;
        var producerClosed = producer.closeAsync();
        assertThat(producerClosed).isNotDone();

        var clientClosed = client.closeAsync();
        assertThat(clientClosed).isNotDone();
        verify(v4, never()).closeAsync();

        complete(0, new AlreadyClosedException("closed"));
        segmentClosed.complete(null);
        assertThat(producerClosed).isCompleted();
        assertThat(clientClosed).isCompleted();
        verify(v4).closeAsync();
        assertThat(a1).isCompletedExceptionally();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void lastSequenceIdDoesNotFallBackWhenALayoutDropsItsSegment() {
        segmentCloseResult = new CompletableFuture<>();
        create(L0);
        lastSequenceIds.put(0L, 41L);
        send(KEY_A, "a");
        assertThat(producer.lastSequenceId()).isEqualTo(41);

        // Dropped, but not closed yet. An acknowledgement that still arrives counts once it is closed.
        applyLayout(L1, L0);
        assertThat(closedSegments).containsExactly(0L);
        assertThat(producer.lastSequenceId()).isEqualTo(41);
        lastSequenceIds.put(0L, 42L);
        completeAll();
        assertThat(producer.lastSequenceId()).isEqualTo(41);
        segmentCloseResult.complete(null);
        assertThat(producer.lastSequenceId()).isEqualTo(42);

        lastSequenceIds.put(1L, 43L);
        send(KEY_A, "b");
        completeAll();
        assertThat(producer.lastSequenceId()).isEqualTo(43);

        assertThat(producer.closeAsync()).isCompleted();
        assertThat(producer.lastSequenceId()).isEqualTo(43);
    }

    @Test
    public void lastSequenceIdSurvivesADropWhenFirstReadAfterTheSegmentWasRemoved() {
        // The close stays pending, so that only the drop itself can have kept the ID.
        segmentCloseResult = new CompletableFuture<>();
        create(L0);
        lastSequenceIds.put(0L, 41L);
        send(KEY_A, "a");

        applyLayout(L1, L0);
        assertThat(closedSegments).containsExactly(0L);
        assertThat(producer.lastSequenceId()).isEqualTo(41);
    }

    @Test
    public void exclusiveCreateAwaitsAnExistingClaimEvenWhenTheDispatchExecutorIsBusy() {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L1, 30_000, ProducerAccessMode.WaitForExclusive);
        dispatchExecutor.paused = true;

        // A layout update reaches the producer before the builder starts the initial attach.
        applyLayout(MERGED, L1);
        int claimsAfterMerge = producer.segmentProducersCreated.get();
        var attached = producer.eagerAttachInitialAsync();
        assertThat(attached).isNotDone();
        creation.complete(segmentProducer(5));

        assertThat(claimsAfterMerge).isEqualTo(1);
        assertThat(attached).isCompleted();
        assertThat(producer.segmentProducersCreated.get()).isEqualTo(1);
    }

    @Test
    public void closingTheClientFailsAnExclusiveCreateRegisteredDuringShutdown() {
        var v4Closed = new CompletableFuture<Void>();
        when(v4.closeAsync()).thenReturn(v4Closed);
        create(L0, 30_000, ProducerAccessMode.WaitForExclusive);

        // The initial layout callback has constructed the producer, but close visits the
        // registered producers before the callback can register this one.
        var closing = client.closeAsync();
        assertThat(closing).isNotDone();
        client.registerProducer(producer);
        var attached = producer.eagerAttachInitialAsync();
        v4Closed.complete(null);

        assertThat(closing).isCompleted();
        assertClosedFailure(attached);
        verify(v4, never()).createSegmentProducerAsync(any(), any());
    }

    @Test
    public void closingTheClientDoesNotWaitForASegmentProducerThatIsNotCreatedYet() {
        // The segment producer waits for exclusive access, which another client holds.
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0);
        client.registerProducer(producer);
        var a1 = send(KEY_A, "a1");
        assertThat(a1).isNotDone();

        assertThat(client.closeAsync()).isCompleted();
        verify(v4).closeAsync();
        assertClosedFailure(a1);
        assertThat(memory.currentUsage()).isZero();

        // Created after all: it is closed, and nothing is sent to it.
        creation.complete(segmentProducer(0));
        dispatchExecutor.runAll();
        assertThat(closedSegments).contains(0L);
        assertThat(sent).isEmpty();
    }

    /** An older layout that arrives late drops segment 3, and the next one brings it back. */
    @Test
    public void theSendsOfASegmentThatALaterLayoutBringsBackDoNotWaitWithoutAnEnd() {
        create(L2, 0);
        List<Runnable> checks = new ArrayList<>();
        producer.retirementCheckExecutor = __ -> checks::add;
        var a1 = send(KEY_A, 1);
        applyLayout(L1, L2);
        applyLayout(L2, L1);
        var a2 = send(KEY_A, 2);

        // The producer that had a1 was closed.
        complete(3, new AlreadyClosedException("closed"));
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        int ran = 0;
        while (!checks.isEmpty()) {
            checks.remove(0).run();
            ran++;
        }
        dispatchExecutor.runAll();
        assertThat(ran).isEqualTo(10);
        assertThat(a1).isCompletedExceptionally();
        completeAll();
        assertThat(segmentOf(a2)).isEqualTo(3);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** IDs are set for the first time while sends are held for one without. */
    @Test
    public void theFirstSequenceIdsWaitForAHoldThatBeganBeforeThem() {
        create(L1);
        send(KEY_B, "b");
        applyLayout(MERGED, L1);
        applyLayout(MERGED_THEN_SPLIT, MERGED);
        // No key of segment 6 was in segment 2, which retires, but segment 5 had both.
        send(KEY_A, 7);
        send(KEY_A, 8);
        assertThat(values(6)).isEmpty();
        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(6)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsAreSentInCallOrderToTheSegmentOfAMerge() {
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);

        // Segment 1, which owned this key, had nothing in flight. But segment 5 would take 7 for a
        // duplicate once it has stored 10.
        var s10 = send(KEY_A, 10);
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("7", "10");
        // Nothing is held any more.
        var s11 = send(KEY_A, 11);
        assertThat(values(5)).containsExactly("7", "10", "11");
        completeAll();
        assertThat(List.of(s7, s10, s11)).allMatch(send -> segmentOf(send) == 5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSynchronousSequenceIdWaitsForAMergeToo() throws Exception {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = CompletableFuture.supplyAsync(() -> {
            try {
                return producer.sendInternal(KEY_A, "8", null, null, 8L, null, null, null, null);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        Awaitility.await().until(() -> producer.waitingSendCount() == 1);
        send(KEY_A, 9);
        assertThat(values(5)).isEmpty();

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("7", "8", "9");
        completeAll();
        assertThat(s8.get(10, TimeUnit.SECONDS).segmentId()).isEqualTo(5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void parkedSequenceIdsWaitForEveryRetiringSegment() {
        create(L1);
        send(KEY_B, 5);
        send(KEY_A, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);

        // Segment 1 has retired, but 5 can still come back from segment 2.
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("5", "7", "8");
        completeAll();
        assertThat(segmentOf(s8)).isEqualTo(5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdWithoutAKeyIsReSentToASuccessorOfItsSegment() {
        create(L1);
        long low = sequenceIdIn(0, 0x0000, 0x7fff);
        long high = sequenceIdIn(low + 1, 0x8000, 0xffff);
        var lowSend = send(null, low);
        send(null, high);
        assertThat(values(1)).containsExactly(String.valueOf(low));
        assertThat(values(2)).containsExactly(String.valueOf(high));
        complete(2, null);

        // Segment 2 has stored the higher ID and stays: it would take the lower one for a duplicate.
        applyLayout(L2, L1);
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(2)).containsExactly(String.valueOf(high));
        completeAll();
        assertThat(segmentOf(lowSend)).isIn(3L, 4L);
    }

    @Test
    public void aCancelledSequenceIdWithoutAKeyThatIsSentAgainGoesBehindTheFirstOne() {
        create(L1);
        long low = sequenceIdIn(0, 0x0000, 0x7fff);
        long high = sequenceIdIn(low + 1, 0x8000, 0xffff);
        var first = send(null, low);
        send(null, high);
        complete(2, null);

        // Segment 2 has stored the higher ID. It would confirm the lower one as a duplicate, which would be
        // lost if the first one then fails.
        first.cancel(false);
        var again = send(null, low);
        assertThat(values(2)).containsExactly(String.valueOf(high));
        assertThat(values(1)).containsExactly(String.valueOf(low), String.valueOf(low));
        AtomicBoolean failed = new AtomicBoolean();
        complete(s -> s.segmentId() == 1 && failed.compareAndSet(false, true),
                new org.apache.pulsar.client.api.PulsarClientException.TimeoutException("expired"));
        assertThat(again).isNotDone();
        completeAll();
        assertThat(segmentOf(again)).isEqualTo(1);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aMergeAppliedWhileReleasingKeepsTheSequenceIdsInOrder() {
        create(L1);
        send(KEY_A, 7);
        applyLayout(L2, L1);
        send(KEY_A, 8);

        // Segment 1 has retired. Right after 7 is routed to segment 3, before 8 is, all segments merge,
        // and the application sends 10, with a key that segment 1 didn't own.
        AtomicBoolean merged = new AtomicBoolean();
        producer.queuedDispatchHook = __ -> {
            if (merged.compareAndSet(false, true)) {
                listener.onLayoutChange(ALL_MERGED, L2);
                send(KEY_B, 10);
            }
        };
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(merged).isTrue();
        assertThat(values(3)).isEmpty();
        assertThat(values(9)).containsExactly("7", "8", "10");
        completeAll();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsStayInOrderWhenAMergedSegmentSplitsWhileItsParentRetires() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 15);
        applyLayout(MERGED_THEN_SPLIT, MERGED);
        // In this layout, no key of segment 6 overlaps segment 2, which still retires.
        send(KEY_A, 20);
        assertThat(sent).hasSize(1);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).isEmpty();
        assertThat(values(6)).containsExactly("15", "20");
        assertThat(values(7)).containsExactly("7");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsGoToOtherSegmentsWhileASegmentDoesNotAnswer() {
        create(L1);
        var s7 = send(KEY_A, 7);
        applyLayout(L2, L1);

        // Segment 2 can't get anything that is waiting for segment 1.
        var s8 = send(KEY_B, 8);
        long high = sequenceIdIn(9, 0x8000, 0xffff);
        var keyless = send(null, high);
        assertThat(values(2)).containsExactly("8", String.valueOf(high));
        complete(2, null);
        assertThat(s8).isCompleted();
        assertThat(keyless).isCompleted();

        long low = sequenceIdIn(high + 1, 0x0000, 0x3fff);
        send(null, low);
        send(KEY_A, low + 1);
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        assertThat(s7).isNotDone();

        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(3)).containsExactly("7", String.valueOf(low), String.valueOf(low + 1));
        completeAll();
        assertThat(segmentOf(s7)).isEqualTo(3);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsOfAHealthySegmentWaitOnceItMergesWithARetiringOne() {
        create(L2);
        send(KEY_A, 7);
        complete(3, new TopicTerminatedException("sealed"));
        send(KEY_B, 8);
        assertThat(values(2)).containsExactly("8");

        applyLayout(ALL_MERGED, L2);
        send(KEY_B, 9);
        assertThat(values(9)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(9)).containsExactly("7", "8", "9");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /** A synthetic layout routes by the hash modulo the number of segments, not by their ranges. */
    @Test
    public void allSequenceIdsWaitWhenASyntheticLayoutIsInvolved() {
        var synthetic = layoutOf(0, legacy(0, 0x0000, 0x7fff), legacy(1, 0x8000, 0xffff));
        var migrated = layoutOf(0, active(2, 0x0000, 0x7fff), active(3, 0x8000, 0xffff));
        // The producer's configuration has this default.
        SegmentRouter router = new SegmentRouter(HashingScheme.JavaStringHash);
        String low = null;
        String high = null;
        for (int i = 0; low == null || high == null; i++) {
            String key = "key-" + i;
            if (router.route(key, synthetic.activeSegments()) == 0) {
                if (SegmentRouter.hash(key) <= 0x7fff) {
                    low = key;
                } else {
                    high = key;
                }
            }
        }

        // The synthetic layout arrives late, and has both keys in segment 0.
        create(migrated);
        send(low, 7);
        applyLayout(synthetic, migrated);
        send(high, 10);
        assertThat(values(0)).isEmpty();
        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(0)).containsExactly("7", "10");

        // Segment 0's range has only one of the keys, but it had sends of both.
        applyLayout(migrated, synthetic);
        send(high, 11);
        assertThat(values(3)).isEmpty();
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(3)).containsExactly("10", "11");
        completeAll();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** No other send fails with one that fails: they are sent once no segment is retiring any more. */
    @Test
    public void heldSequenceIdsAreSentAfterAnEarlierOneTimedOut() throws Exception {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        var s9 = send(KEY_B, 9);
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertFailedWithTimeout(s7);
        assertThat(values(5)).containsExactly("8", "9");
        completeAll();
        assertThat(segmentOf(s8)).isEqualTo(5);
        assertThat(segmentOf(s9)).isEqualTo(5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void flushWaitsForASequenceIdThatIsSentAfterItsFutureWasCancelled() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 8).cancel(false);
        complete(2, null);
        assertThat(values(5)).containsExactly("8");
        var flushed = producer.flushAsync();
        assertThat(flushed).isNotDone();
        complete(5, null);
        assertThat(flushed).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdWhoseFutureTheCallerCompletedIsStillSentInItsPlace() {
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 8);
        // The caller may send 7 again: segment 5 must have stored it before 8, or not at all.
        s7.cancel(false);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closeAndFlushCoverHeldSequenceIds() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        var flushed = producer.flushAsync();
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        assertThat(flushed).isNotDone();

        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(s8);
        complete(2, new AlreadyClosedException("closed"));
        assertThat(flushed).isDone();
        assertThat(sent).hasSize(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void flushFailsWithASequenceIdWhoseFutureTheCallerCompletesMeanwhile() {
        TestExecutor completions = new TestExecutor();
        completions.testThread = Thread.currentThread();
        completions.paused = true;
        when(external.getExecutor()).thenReturn(completions);
        create(L1);
        var s7 = send(KEY_B, 7);
        var flushed = producer.flushAsync();
        complete(2, new ProducerFencedException("fenced"));
        // The failure is on its way to the caller.
        assertThat(s7.complete(null)).isTrue();
        completions.paused = false;
        completions.runAll();
        assertThat(flushed).isCompletedExceptionally();
        assertThat(memory.currentUsage()).isZero();
    }

    private static void assertClosedFailure(CompletableFuture<?> result) {
        Class<?> alreadyClosed = org.apache.pulsar.client.api.v5.PulsarClientException.AlreadyClosedException.class;
        assertThat(result).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
    }

    private static void assertFailedWithTimeout(CompletableFuture<?> send) {
        assertThat(send).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(org.apache.pulsar.client.api.v5.PulsarClientException.TimeoutException.class);
    }

    private void create(ClientSegmentLayout initial) {
        create(initial, 30_000);
    }

    private void create(ClientSegmentLayout initial, long sendTimeoutMs) {
        create(initial, sendTimeoutMs, ProducerAccessMode.Shared);
    }

    private void create(ClientSegmentLayout initial, long sendTimeoutMs, ProducerAccessMode accessMode) {
        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(TOPIC);
        doAnswer(invocation -> {
            listener = invocation.getArgument(0);
            return null;
        }).when(watch).setListener(any());
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setTopicName(TOPIC.toString());
        conf.setAccessMode(accessMode);
        conf.setSendTimeoutMs(sendTimeoutMs);
        dispatchExecutor.testThread = Thread.currentThread();
        producer = new ScalableTopicProducer<>(client, Schema.string(), conf, watch, initial);
    }

    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, String value) {
        var future = producer.sendInternalAsync(key, value, null, null, null, null, null, null, null);
        dispatchExecutor.runAll();
        return future;
    }

    /** Send a message with a sequence ID set by the application, which is its value too. */
    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, long sequenceId) {
        var future = producer.sendInternalAsync(key, String.valueOf(sequenceId), null, null, sequenceId,
                null, null, null, null);
        dispatchExecutor.runAll();
        return future;
    }

    private void applyLayout(ClientSegmentLayout layout, ClientSegmentLayout previous) {
        listener.onLayoutChange(layout, previous);
        dispatchExecutor.runAll();
    }

    /** Deliver the result of the sends pending on a segment: acknowledge them, or fail them. */
    private void complete(long segmentId, Throwable failure) {
        complete(s -> s.segmentId() == segmentId, failure);
    }

    private void completeAll() {
        complete(__ -> true, null);
    }

    private void complete(Predicate<Sent> which, Throwable failure) {
        List<Sent> pending;
        synchronized (sent) {
            pending = sent.stream().filter(s -> !s.result().isDone() && which.test(s)).toList();
        }
        for (Sent s : pending) {
            if (failure == null) {
                s.result().complete(MessageId.earliest);
            } else {
                s.result().completeExceptionally(failure);
            }
        }
        dispatchExecutor.runAll();
    }

    /** The values handed to a segment's producer, in the order it was given them. */
    private List<String> values(long segmentId) {
        return valuesOfKey(segmentId, null);
    }

    private List<String> valuesOfKey(long segmentId, String key) {
        synchronized (sent) {
            return sent.stream()
                    .filter(s -> s.segmentId() == segmentId && (key == null || key.equals(s.key())))
                    .map(Sent::value)
                    .toList();
        }
    }

    private static long segmentOf(CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send) {
        return ((MessageIdV5) send.join()).segmentId();
    }

    /** A segment producer that records the messages it is given, for the test to complete. */
    @SuppressWarnings("unchecked")
    private Producer<String> segmentProducer(long segmentId) {
        // An older layout can bring back a segment, which then gets a new producer.
        AtomicBoolean closed = new AtomicBoolean();
        Producer<String> producer = mock(Producer.class);
        when(producer.newMessage()).thenAnswer(__ -> {
            TypedMessageBuilderImpl<String> builder = mock(TypedMessageBuilderImpl.class, RETURNS_SELF);
            String[] key = new String[1];
            String[] value = new String[1];
            when(builder.key(anyString())).thenAnswer(invocation -> {
                key[0] = invocation.getArgument(0);
                return builder;
            });
            when(builder.encodedValue(any())).thenAnswer(invocation -> {
                value[0] = new String(((EncodeData) invocation.getArgument(0)).data(), StandardCharsets.UTF_8);
                return builder;
            });
            when(builder.sendAsync()).thenAnswer(invocation -> {
                if (closed.get()) {
                    return CompletableFuture.failedFuture(new AlreadyClosedException("closed"));
                }
                CompletableFuture<MessageId> result = new CompletableFuture<>();
                sent.add(new Sent(segmentId, key[0], value[0], result));
                return result;
            });
            return builder;
        });
        when(producer.getLastSequenceId()).thenAnswer(__ -> lastSequenceIds.getOrDefault(segmentId, -1L));
        when(producer.closeAsync()).thenAnswer(__ -> {
            closed.set(true);
            closedSegments.add(segmentId);
            return segmentCloseResult;
        });
        return producer;
    }

    /** A key whose segment-routing hash is in {@code [start, end]}. */
    private static String keyIn(int start, int end) {
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            int hash = SegmentRouter.hash(key);
            if (hash >= start && hash <= end) {
                return key;
            }
        }
    }

    /** The first ID from {@code first} on whose segment-routing hash is in {@code [start, end]}. */
    private static long sequenceIdIn(long first, int start, int end) {
        for (long id = first; ; id++) {
            int hash = SegmentRouter.hash(String.valueOf(id));
            if (hash >= start && hash <= end) {
                return id;
            }
        }
    }

    private record TestSegment(long id, int start, int end, boolean legacy) {
    }

    private static TestSegment active(long id, int start, int end) {
        return new TestSegment(id, start, end, false);
    }

    private static TestSegment legacy(long id, int start, int end) {
        return new TestSegment(id, start, end, true);
    }

    private ClientSegmentLayout layoutOf(long epoch, TestSegment... segments) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
        for (var segment : segments) {
            var proto = dag.addSegment().setSegmentId(segment.id()).setHashStart(segment.start())
                    .setHashEnd(segment.end()).setState(SegmentState.ACTIVE).setCreatedAtEpoch(epoch);
            if (segment.legacy()) {
                proto.setLegacyTopicName("persistent://public/default/ordering-test-partition-" + segment.id());
            }
        }
        ClientSegmentLayout layout = ClientSegmentLayout.fromProto(dag, TOPIC);
        layout.activeSegments().forEach(s -> segmentIds.put(s.attachTopicName(), s.segmentId()));
        return layout;
    }

    /** Segments 1 and 2 merged into segment 5, and that one split into segments 6 and 7 if {@code split}. */
    private static ClientSegmentLayout mergedLayout(boolean split) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(split ? 3 : 2);
        dag.addSegment().setSegmentId(1).setHashStart(0).setHashEnd(0x7fff)
                .setState(SegmentState.SEALED).setCreatedAtEpoch(1);
        dag.addSegment().setSegmentId(2).setHashStart(0x8000).setHashEnd(0xffff)
                .setState(SegmentState.SEALED).setCreatedAtEpoch(1);
        var merged = dag.addSegment().setSegmentId(5).setHashStart(0).setHashEnd(0xffff)
                .setState(split ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(2);
        merged.addParentId(1);
        merged.addParentId(2);
        if (split) {
            dag.addSegment().setSegmentId(6).setHashStart(0).setHashEnd(0x7fff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3).addParentId(5);
            dag.addSegment().setSegmentId(7).setHashStart(0x8000).setHashEnd(0xffff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3).addParentId(5);
        }
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }

    private static ClientSegmentLayout layout(long epoch) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
        SegmentState last = epoch >= 3 ? SegmentState.SEALED : SegmentState.ACTIVE;
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(epoch >= 1 ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(0);
        if (epoch >= 1) {
            dag.addSegment().setSegmentId(1).setHashStart(0).setHashEnd(0x7fff)
                    .setState(epoch >= 2 ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(1)
                    .addParentId(0);
            dag.addSegment().setSegmentId(2).setHashStart(0x8000).setHashEnd(0xffff)
                    .setState(last).setCreatedAtEpoch(1).addParentId(0);
        }
        if (epoch >= 2) {
            dag.addSegment().setSegmentId(3).setHashStart(0).setHashEnd(0x3fff)
                    .setState(last).setCreatedAtEpoch(2).addParentId(1);
            dag.addSegment().setSegmentId(4).setHashStart(0x4000).setHashEnd(0x7fff)
                    .setState(last).setCreatedAtEpoch(2).addParentId(1);
        }
        if (epoch >= 3) {
            var merged = dag.addSegment().setSegmentId(9).setHashStart(0).setHashEnd(0xffff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3);
            merged.addParentId(3);
            merged.addParentId(4);
            merged.addParentId(2);
        }
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }

    /** A manually fired client timer; no scheduler thread or wall-clock wait for timeout tests. */
    private static final class TestTimeout implements Timeout {
        private final Timer timer;
        private final TimerTask task;
        final long delayNanos;
        private boolean cancelled;
        private boolean expired;

        TestTimeout(Timer timer, TimerTask task, long delayNanos) {
            this.timer = timer;
            this.task = task;
            this.delayNanos = delayNanos;
        }

        void fire() throws Exception {
            if (!cancelled && !expired) {
                expired = true;
                task.run(this);
            }
        }

        @Override
        public Timer timer() {
            return timer;
        }

        @Override
        public TimerTask task() {
            return task;
        }

        @Override
        public boolean isExpired() {
            return expired;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean cancel() {
            if (cancelled || expired) {
                return false;
            }
            cancelled = true;
            return true;
        }
    }

    /**
     * The dispatch executor: runs its tasks in order on the test thread, one at a time, as the
     * client's single dispatch thread would. A task submitted on the test thread runs right away,
     * unless another is running, or the executor is paused, as one that is behind; then it waits for
     * the next {@link #runAll}. Tasks from other threads, such as the retirement check's timer, wait
     * for it too.
     */
    private static final class TestExecutor extends AbstractExecutorService {
        /** The thread running the test: the one that created the producer. */
        volatile Thread testThread;
        final ConcurrentLinkedQueue<Runnable> tasks = new ConcurrentLinkedQueue<>();
        private boolean running;
        volatile boolean paused;
        private volatile boolean shutdown;

        @Override
        public void execute(Runnable task) {
            if (shutdown) {
                throw new RejectedExecutionException("shut down");
            }
            tasks.add(task);
            runAll();
        }

        void runAll() {
            if (running || paused || Thread.currentThread() != testThread) {
                return;
            }
            running = true;
            try {
                Runnable task;
                while ((task = tasks.poll()) != null) {
                    task.run();
                }
            } finally {
                running = false;
            }
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            List<Runnable> dropped = new ArrayList<>(tasks);
            tasks.clear();
            return dropped;
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown && tasks.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }
}
