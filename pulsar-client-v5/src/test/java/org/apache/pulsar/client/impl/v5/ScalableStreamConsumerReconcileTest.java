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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.ConsumerAssignException;
import org.apache.pulsar.client.api.PulsarClientException.ConsumerBusyException;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ScalableStreamConsumerReconcileTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/reconcile-test");

    /** Segment subscribe attempts per segment. */
    private final Map<Long, Integer> attempts = new HashMap<>();
    /** Scheduled reconcile retries, run by the test. */
    private final ArrayDeque<Runnable> retries = new ArrayDeque<>();
    /** The delay of each reconcile retry scheduled, in milliseconds. */
    private final List<Long> retryDelays = new ArrayList<>();
    /** Scheduled release drain polls, run by the test. */
    private final ArrayDeque<Runnable> drainPolls = new ArrayDeque<>();
    /** Messages handed to the application. */
    private final List<MessageV5<byte[]>> delivered = new ArrayList<>();
    private ExecutorService externalExecutor;
    private PulsarClientImpl v4;
    private PulsarClientV5 client;
    private ScalableConsumerClient session;
    private ScalableConsumerClient.AssignmentChangeListener listener;

    @BeforeMethod
    public void setup() {
        attempts.clear();
        retries.clear();
        retryDelays.clear();
        drainPolls.clear();
        delivered.clear();
        externalExecutor = MoreExecutors.newDirectExecutorService();
        v4 = mock(PulsarClientImpl.class);
        client = new PulsarClientV5(v4, "test", null);
        ExecutorProvider external = mock(ExecutorProvider.class);
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(v4.getScheduledExecutorProvider()).thenReturn(scheduledProvider);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
        // The reconcile retries are scheduled as Runnables, the release drain polls as Callables.
        when(scheduler.schedule(any(Runnable.class), anyLong(), any())).thenAnswer(invocation -> {
            retries.add(invocation.getArgument(0));
            retryDelays.add(invocation.getArgument(1));
            return null;
        });
        when(scheduler.schedule(ArgumentMatchers.<Callable<Object>>any(), anyLong(), any())).thenAnswer(invocation -> {
            Callable<?> task = invocation.getArgument(0);
            drainPolls.add(() -> {
                try {
                    task.call();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            return null;
        });
        session = mock(ScalableConsumerClient.class);
        doAnswer(invocation -> {
            listener = invocation.getArgument(0);
            return null;
        }).when(session).setListener(any());
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        externalExecutor.shutdown();
    }

    @DataProvider
    public Object[][] closeModes() {
        return new Object[][]{{"close"}, {"closeAsync"}, {"shutdown"}};
    }

    @Test(dataProvider = "closeModes")
    public void failsInitialSubscribeWhenClientClosesDuringBackoff(String closeMode) throws Exception {
        AtomicBoolean closed = new AtomicBoolean();
        subscribeSegments((segmentId, attempt) -> segmentId == 1
                ? CompletableFuture.failedFuture(new ConsumerBusyException("busy"))
                : CompletableFuture.completedFuture(consumer(new CompletableFuture<>(), () -> closed.set(true))));
        var creating = subscribe(List.of(segment(0), segment(1)));
        assertThat(retries).hasSize(1);
        assertThat(creating).isNotDone();

        // The v4 scheduler can discard the queued retry when the client closes.
        switch (closeMode) {
            case "close" -> client.close();
            case "closeAsync" -> {
                when(v4.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
                client.closeAsync().get(10, TimeUnit.SECONDS);
            }
            case "shutdown" -> client.shutdown();
            default -> throw new AssertionError(closeMode);
        }
        assertThat(creating).isCompletedExceptionally();
        assertThat(creating).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(PulsarClientException.AlreadyClosedException.class);
        verify(session).close();
        assertThat(closed).isTrue();

        // A retry already taken off the scheduler's queue must not subscribe again either.
        retries.remove().run();
        assertThat(attempts).containsEntry(1L, 1);
    }

    @Test
    public void failsInitialSubscribeWhenRejectionArrivesAfterClientClose() throws Exception {
        var subscribing = new CompletableFuture<Consumer<byte[]>>();
        subscribeSegments((segmentId, attempt) -> subscribing);
        var creating = subscribe(List.of(segment(0)));

        client.close();
        externalExecutor.shutdown();
        subscribing.completeExceptionally(new ConsumerAssignException("overlapping ranges"));

        assertThat(creating).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(PulsarClientException.AlreadyClosedException.class);
        assertThat(retries).isEmpty();
        verify(session).close();
    }

    private CompletableFuture<StreamConsumer<byte[]>> subscribe(List<ActiveSegment> assignment) {
        when(session.currentAssignment()).thenReturn(assignment);
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        return ScalableStreamConsumer.createAsync(client, Schema.bytes(), conf, session, TOPIC.toString(), assignment);
    }

    @Test
    public void keepsAtMostOneRetryScheduled() throws Exception {
        // Segment 1's subscribe keeps being rejected, as while its previous owner still holds it.
        subscribeSegments((segmentId, attempt) -> segmentId == 1
                ? CompletableFuture.failedFuture(new ConsumerBusyException("busy"))
                : CompletableFuture.completedFuture(consumer(new CompletableFuture<>())));
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        try {
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0)));
            assertEquals(attempts.get(1L), 1);
            assertEquals(retries.size(), 1, "the rejected subscribe must be retried");

            // The assignment is pushed again while the retry waits: each push retries segment 1
            // right away, which fails again, without scheduling a second retry.
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0), segment(1)));
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0), segment(1)));
            assertEquals(attempts.get(1L), 3);
            assertEquals(retries.size(), 1, "at most one retry must be scheduled");

            retries.poll().run();
            assertEquals(attempts.get(1L), 4);
            assertEquals(retries.size(), 1, "the retry must be rescheduled while the subscribe keeps failing");
        } finally {
            consumer.close();
        }
    }

    @Test
    public void retriesANewFailureWithoutWaitingOutAnEarlierBackoff() throws Exception {
        // Segment 1's subscribe is rejected three times, then accepted; segment 2's is always rejected.
        subscribeSegments((segmentId, attempt) -> segmentId == 2 || (segmentId == 1 && attempt <= 3)
                ? CompletableFuture.failedFuture(new ConsumerBusyException("busy"))
                : CompletableFuture.completedFuture(consumer(new CompletableFuture<>())));
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        try {
            // Each failed retry doubles the backoff.
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0)));
            retries.poll().run();
            retries.poll().run();
            assertEquals(attempts.get(1L), 3);
            assertTrue(retryDelays.get(2) >= 300, "the backoff must have grown: " + retryDelays);

            // The assignment is pushed again while that retry waits, and segment 1 is accepted. Then
            // segment 2 is assigned and rejected: it's retried after the initial delay, not after the
            // longer one of the retry still pending.
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0), segment(1)));
            assertEquals(attempts.get(1L), 4);
            listener.onAssignmentChange(List.of(segment(0), segment(1), segment(2)),
                    List.of(segment(0), segment(1)));
            assertEquals(retries.size(), 2);
            assertTrue(retryDelays.get(3) < 200, "a new failure must be retried soon: " + retryDelays);

            retries.poll().run();
            assertEquals(attempts.get(2L), 1, "a replaced retry must do nothing");
            retries.poll().run();
            assertEquals(attempts.get(2L), 2);
            assertEquals(retries.size(), 1);
        } finally {
            consumer.close();
        }
    }

    @Test
    public void keepsTheRetryThatFiresWhileASegmentDrains() throws Exception {
        // Segment 1's subscribe keeps being rejected; segment 0's consumer hands the application a message.
        CompletableFuture<Message<byte[]>> segment0Receive = new CompletableFuture<>();
        subscribeSegments((segmentId, attempt) -> segmentId == 1
                ? CompletableFuture.failedFuture(new ConsumerBusyException("busy"))
                : CompletableFuture.completedFuture(consumer(segmentId == 0 ? segment0Receive
                        : new CompletableFuture<>())));
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        try {
            segment0Receive.complete(message());
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(0)));
            assertEquals(retries.size(), 1);

            // Segment 0 moves to another member while the application holds its message, so the
            // reconcile releasing it waits for the ack: the retry fires meanwhile, and does nothing.
            listener.onAssignmentChange(List.of(segment(1)), List.of(segment(0), segment(1)));
            retries.poll().run();
            assertEquals(attempts.get(1L), 2);
            assertEquals(retries.size(), 0);

            // Once the release drained, the reconcile's own failure schedules the next retry.
            consumer.acknowledgeCumulative(delivered.get(0).id());
            runDrainPolls();
            assertEquals(retries.size(), 1, "the rejected subscribe must still be retried");
        } finally {
            consumer.close();
        }
    }

    @Test
    public void appliesAnAssignmentThatArrivedDuringAFailedReconcileRightAway() throws Exception {
        // Segment 1's subscribe keeps being rejected; segment 0's consumer hands the application a message.
        CompletableFuture<Message<byte[]>> segment0Receive = new CompletableFuture<>();
        subscribeSegments((segmentId, attempt) -> segmentId == 1
                ? CompletableFuture.failedFuture(new ConsumerBusyException("busy"))
                : CompletableFuture.completedFuture(consumer(segmentId == 0 ? segment0Receive
                        : new CompletableFuture<>())));
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        try {
            segment0Receive.complete(message());

            // Segment 0 moves to another member while the application holds its message, and segment 1,
            // assigned instead, is rejected: the reconcile completes once the release drained. Segment 2
            // is assigned meanwhile.
            listener.onAssignmentChange(List.of(segment(1)), List.of(segment(0)));
            listener.onAssignmentChange(List.of(segment(1), segment(2)), List.of(segment(1)));
            consumer.acknowledgeCumulative(delivered.get(0).id());
            runDrainPolls();
            assertEquals(attempts.get(2L), 1, "a newer assignment must be applied right after a failed reconcile");
            assertEquals(retries.size(), 1, "the rejected subscribe must still be retried");
        } finally {
            consumer.close();
        }
    }

    @Test
    public void resubscribesASegmentOnlyAfterItsReleaseDrained() throws Exception {
        // Segment 0's first consumer hands the application a message; its next one, another.
        CompletableFuture<Message<byte[]>> firstReceive = new CompletableFuture<>();
        CompletableFuture<Message<byte[]>> secondReceive = new CompletableFuture<>();
        subscribeSegments((segmentId, attempt) -> CompletableFuture.completedFuture(consumer(
                segmentId != 0 ? new CompletableFuture<>() : attempt == 1 ? firstReceive : secondReceive)));
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        try {
            firstReceive.complete(message());
            assertEquals(delivered.size(), 1);

            // Segment 0 moves to another member and back while the application holds its message:
            // the assignment that gives it back is applied once the release has drained.
            listener.onAssignmentChange(List.of(segment(1)), List.of(segment(0)));
            listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(1)));
            assertEquals(attempts.get(0L), 1, "a segment must not be subscribed again while it drains");

            consumer.acknowledgeCumulative(delivered.get(0).id());
            runDrainPolls();
            assertEquals(attempts.get(0L), 2, "the segment must be subscribed again once its release drained");
            secondReceive.complete(message());
            assertEquals(delivered.size(), 2, "the new consumer of the segment must deliver");
        } finally {
            consumer.close();
        }
    }

    /**
     * A segment consumer that a concurrent reconcile creates after {@code closeAsync()} has taken
     * its snapshot of {@code segmentConsumers} must still be closed, or it keeps its connection
     * and its broker-side subscription until the client itself is closed.
     */
    @Test
    public void closesSegmentConsumerCreatedAfterCloseAsyncTookItsSnapshot() throws Exception {
        // Segment 1's subscribe is held inside the mapping function of
        // segmentConsumers.computeIfAbsent: reconcile() has passed its closed check, but the new
        // segment is not in the map yet.
        CountDownLatch segment1SubscribeStarted = new CountDownLatch(1);
        CountDownLatch releaseSegment1Subscribe = new CountDownLatch(1);
        CountDownLatch segment0Closed = new CountDownLatch(1);
        AtomicBoolean segment1Closed = new AtomicBoolean();
        subscribeSegments((segmentId, attempt) -> {
            if (segmentId == 1) {
                segment1SubscribeStarted.countDown();
                try {
                    releaseSegment1Subscribe.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.completedFuture(
                        consumer(new CompletableFuture<>(), () -> segment1Closed.set(true)));
            }
            return CompletableFuture.completedFuture(
                    consumer(new CompletableFuture<>(), segment0Closed::countDown));
        });
        ScalableStreamConsumer<byte[]> consumer = create(List.of(segment(0)));
        ExecutorService closer = Executors.newSingleThreadExecutor();
        Thread reconciler = new Thread(() -> listener.onAssignmentChange(
                List.of(segment(0), segment(1)), List.of(segment(0))), "reconcile-test-thread");
        reconciler.setDaemon(true);
        try {
            reconciler.start();
            assertTrue(segment1SubscribeStarted.await(30, TimeUnit.SECONDS), "segment 1's subscribe must start");
            // closeAsync() runs completely, snapshot and map clear included, while the reconcile
            // thread sits between its closed check and the put into segmentConsumers.
            Future<CompletableFuture<Void>> closing = closer.submit(consumer::closeAsync);
            // The snapshot closes segment 0, the only map entry at that point.
            boolean snapshotTaken = segment0Closed.await(10, TimeUnit.SECONDS);
            releaseSegment1Subscribe.countDown();
            reconciler.join(30_000);
            assertFalse(reconciler.isAlive(), "the reconcile must finish after segment 1's subscribe");
            closing.get(30, TimeUnit.SECONDS).get(30, TimeUnit.SECONDS);
            assertTrue(segment1Closed.get(),
                    "a segment consumer created after closeAsync took its snapshot"
                            + " must still be closed (snapshotTaken=" + snapshotTaken + ")");
        } finally {
            releaseSegment1Subscribe.countDown();
            closer.shutdownNow();
            consumer.close();
        }
    }

    @DataProvider
    public Object[][] transactionalAcks() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "transactionalAcks")
    public void acknowledgesFirstMessageWhileAttachingNamespaceTopic(boolean transactional) throws Exception {
        var subscription = new CompletableFuture<Consumer<byte[]>>();
        subscribeSegments((segmentId, attempt) -> subscription);
        MessageId position = new MessageIdImpl(1, 0, -1);
        var segmentConsumer = segmentWithMessage(position);
        Transaction txn = mock(Transaction.class);
        when(txn.getTxnID()).thenReturn(new TxnID(1, 2));
        when(segmentConsumer.acknowledgeCumulativeAsync(position, txn))
                .thenReturn(CompletableFuture.completedFuture(null));

        withAttachingTopic((consumer, topics) -> {
            // The first message is ready when delivery starts. The direct executor runs the application's
            // ack inline, before the call that starts delivery can return.
            var ack = consumer.async().receive().thenAccept(msg -> {
                if (transactional) {
                    consumer.acknowledgeCumulative(msg.id(), new TransactionV5(txn));
                } else {
                    consumer.acknowledgeCumulative(msg.id());
                }
            });
            subscription.complete(segmentConsumer);
            ack.get(10, TimeUnit.SECONDS);
            if (transactional) {
                verify(segmentConsumer).acknowledgeCumulativeAsync(position, txn);
            } else {
                verify(segmentConsumer).acknowledgeCumulativeAsync(position);
            }
        });
    }

    @Test
    public void skipsDeliveryIfNamespaceTopicLeavesWhileAttaching() throws Exception {
        verifyCancelledAttach((consumer, topics) -> topics.onDiff(List.of(), List.of(TOPIC.toString())));
    }

    @Test
    public void skipsDeliveryIfNamespaceClosesWhileAttaching() throws Exception {
        verifyCancelledAttach((consumer, topics) -> consumer.close());
    }

    @SuppressWarnings("unchecked")
    private void verifyCancelledAttach(TopicAction cancel) throws Exception {
        var subscription = new CompletableFuture<Consumer<byte[]>>();
        subscribeSegments((segmentId, attempt) -> subscription);
        Consumer<byte[]> segmentConsumer = mock(Consumer.class);
        when(segmentConsumer.receiveAsync()).thenReturn(new CompletableFuture<>());
        when(segmentConsumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        withAttachingTopic((consumer, topics) -> {
            cancel.run(consumer, topics);
            subscription.complete(segmentConsumer);
            verify(segmentConsumer).closeAsync();
            verify(segmentConsumer, never()).receiveAsync();
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void retriesNamespaceTopicIfStartingDeliveryFails() throws Exception {
        Consumer<byte[]> failed = mock(Consumer.class);
        when(failed.receiveAsync()).thenThrow(new RejectedExecutionException());
        when(failed.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        MessageId position = new MessageIdImpl(1, 0, -1);
        var retried = segmentWithMessage(position);
        subscribeSegments((segmentId, attempt) -> CompletableFuture.completedFuture(attempt == 1 ? failed : retried));
        withAttachingTopic((consumer, topics) -> {
            verify(failed).closeAsync();
            var retry = ArgumentCaptor.forClass(TimerTask.class);
            verify(v4.timer()).newTimeout(retry.capture(), anyLong(), any());
            var ack = consumer.async().receive().thenAccept(msg -> consumer.acknowledgeCumulative(msg.id()));
            retry.getValue().run(mock(Timeout.class));
            ack.get(10, TimeUnit.SECONDS);
            verify(retried).acknowledgeCumulativeAsync(position);
        });
    }

    @Test
    public void acknowledgesRejoinedTopicAfterPreviousAttachFails() throws Exception {
        var first = new CompletableFuture<Consumer<byte[]>>();
        MessageId position = new MessageIdImpl(1, 0, -1);
        var rejoined = segmentWithMessage(position);
        subscribeSegments((segmentId, attempt) -> attempt == 1 ? first : CompletableFuture.completedFuture(rejoined));
        withAttachingTopic((consumer, topics) -> {
            topics.onDiff(List.of(), List.of(TOPIC.toString()));
            topics.onDiff(List.of(TOPIC.toString()), List.of());
            var msg = consumer.async().receive().get(10, TimeUnit.SECONDS);

            // The old attempt must not replace the consumer that delivered this message with a pending retry.
            first.completeExceptionally(new AlreadyClosedException("topic removed"));
            consumer.acknowledgeCumulative(msg.id());
            verify(rejoined).acknowledgeCumulativeAsync(position);
            verify(v4.timer(), never()).newTimeout(any(), anyLong(), any());
        });
    }

    @SuppressWarnings("unchecked")
    private static Consumer<byte[]> segmentWithMessage(MessageId position) {
        Consumer<byte[]> segmentConsumer = mock(Consumer.class);
        Message<byte[]> first = mock(Message.class);
        when(first.getMessageId()).thenReturn(position);
        when(segmentConsumer.receiveAsync()).thenReturn(CompletableFuture.completedFuture(first))
                .thenReturn(new CompletableFuture<>());
        when(segmentConsumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(segmentConsumer.acknowledgeCumulativeAsync(position))
                .thenReturn(CompletableFuture.completedFuture(null));
        return segmentConsumer;
    }

    @FunctionalInterface
    private interface TopicAction {
        void run(StreamConsumer<byte[]> consumer, ScalableTopicsWatcher.Listener topics) throws Exception;
    }

    /** Keep session construction mocked while the test drives retries or re-adds the topic. */
    private void withAttachingTopic(TopicAction action) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        try (var watchers = mockConstruction(ScalableTopicsWatcher.class, (watcher, context) ->
                     when(watcher.start()).thenReturn(CompletableFuture.completedFuture(List.of())));
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) ->
                     when(session.start()).thenReturn(CompletableFuture.completedFuture(List.of(segment(0)))));
             var consumer = MultiTopicStreamConsumer.createAsync(client, Schema.bytes(), conf,
                     NamespaceName.get("public/default"), Map.of()).join()) {
            var captor = ArgumentCaptor.forClass(ScalableTopicsWatcher.Listener.class);
            verify(watchers.constructed().get(0)).setListener(captor.capture());
            captor.getValue().onDiff(List.of(TOPIC.toString()), List.of());
            action.run(consumer, captor.getValue());
        }
    }

    /** Run the release drain polls, including those they schedule, until none is left. */
    private void runDrainPolls() {
        for (int i = 0; i < 100 && !drainPolls.isEmpty(); i++) {
            drainPolls.poll().run();
        }
        assertEquals(drainPolls.size(), 0);
    }

    /** Answer each segment subscribe with {@code subscribe}, given the segment and its attempt number. */
    private void subscribeSegments(BiFunction<Long, Integer, CompletableFuture<Consumer<byte[]>>> subscribe) {
        when(v4.<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            ConsumerConfigurationData<byte[]> conf = invocation.getArgument(0);
            String topic = conf.getTopicNames().iterator().next();
            long segmentId = Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1));
            return subscribe.apply(segmentId, attempts.merge(segmentId, 1, Integer::sum));
        });
    }

    private ScalableStreamConsumer<byte[]> create(List<ActiveSegment> initialAssignment) {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        return ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf, session, TOPIC.toString(),
                initialAssignment, new StreamMessageSink<byte[]>() {
                    @Override
                    public boolean enqueueToBuffer(org.apache.pulsar.client.api.v5.Message<byte[]> msg) {
                        return delivered.add((MessageV5<byte[]>) msg);
                    }

                    @Override
                    public CompletableFuture<Void> afterEnqueue() {
                        return CompletableFuture.completedFuture(null);
                    }
                }).join();
    }

    /** A segment this consumer owns whole. */
    private static ActiveSegment segment(long segmentId) {
        HashRange range = HashRange.of(0, 0xffff);
        return new ActiveSegment(segmentId, range,
                SegmentTopicName.fromParent(TOPIC, range, segmentId).toString(), null, List.of(), List.of());
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message() {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(MessageId.earliest);
        return message;
    }

    /** A segment consumer whose first receive is {@code firstReceive}; later receives never complete. */
    private static Consumer<byte[]> consumer(CompletableFuture<Message<byte[]>> firstReceive) {
        return consumer(firstReceive, () -> {
        });
    }

    /** Like {@link #consumer(CompletableFuture)}, and runs {@code onClose} when it is closed. */
    @SuppressWarnings("unchecked")
    private static Consumer<byte[]> consumer(CompletableFuture<Message<byte[]>> firstReceive, Runnable onClose) {
        List<CompletableFuture<Message<byte[]>>> receives = new ArrayList<>();
        return (Consumer<byte[]>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "receiveAsync" -> {
                        CompletableFuture<Message<byte[]>> receive =
                                receives.isEmpty() ? firstReceive : new CompletableFuture<>();
                        receives.add(receive);
                        yield receive;
                    }
                    case "acknowledgeCumulativeAsync" -> CompletableFuture.completedFuture(null);
                    case "closeAsync" -> {
                        onClose.run();
                        receives.forEach(receive -> receive.completeExceptionally(
                                new AlreadyClosedException("closed")));
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "consumer";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }
}
