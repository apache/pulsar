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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.TimedCompletableFuture;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.mockito.stubbing.Answer;
import org.testng.ITestResult;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AcknowledgementsGroupingTrackerTest {

    private ClientCnx cnx;
    private ConsumerImpl<?> consumer;
    private EventLoopGroup eventLoopGroup;
    private AtomicBoolean returnCnx;
    private ChannelHandlerContext successCtx;
    private AtomicBoolean failAckCommandSend;

    @BeforeClass
    public void setup() {
        eventLoopGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    }

    @BeforeMethod
    public void setupMocks() {
        returnCnx = new AtomicBoolean(true);
        failAckCommandSend = new AtomicBoolean(false);
        consumer = mock(ConsumerImpl.class);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        cnx = spy(new ClientCnxTest(new ClientConfigurationData(), eventLoopGroup));
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        doReturn(client).when(consumer).getClient();
        doReturn(new ConsumerStatsRecorderImpl()).when(consumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(consumer).getUnAckedMessageTracker();
        successCtx = ClientTestFixtures.mockChannelHandlerContext();
        doAnswer(invocation -> returnCnx.get() ? cnx : null).when(consumer).getClientCnx();
        doReturn(successCtx).when(cnx).ctx();
    }

    @DataProvider(name = "isNeedReceipt")
    public Object[][] isNeedReceipt() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    @AfterMethod(alwaysRun = true)
    public void drainEventLoopAfterTest(ITestResult result) {
        // Ensure tasks scheduled during close() (such as failUnsentAckReceipts) finish before the next test starts.
        String testName = result != null ? result.getName() : "unknown";
        drainEventLoop("after test " + testName);
    }

    private void drainEventLoop(String context) {
        drainEventLoop(eventLoopGroup, context, 10, TimeUnit.SECONDS);
    }

    private static void drainEventLoop(EventLoopGroup group, String context, long timeout, TimeUnit unit) {
        List<Future<?>> barriers = new ArrayList<>();
        for (EventExecutor loop : group) {
            barriers.add(loop.submit(() -> { }));
        }
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        for (Future<?> barrier : barriers) {
            long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
            try {
                barrier.get(remainingNanos, TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError("The event loop did not drain within " + timeout + " "
                        + unit.toString().toLowerCase() + " (" + context + "); a task queued by close() or "
                        + "periodic flush is still pending, so subsequent cleanup or test stubbing could race "
                        + "with the event loop", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for event loop to drain (" + context + ")", e);
            } catch (ExecutionException e) {
                throw new AssertionError("Event loop drain barrier failed (" + context + ")", e.getCause());
            }
        }
    }

    @AfterClass(alwaysRun = true)
    public void teardown() throws Exception {
        eventLoopGroup.shutdownGracefully().get();
    }

    @DataProvider
    public Object[][] resetWhileNotSubscribed() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "resetWhileNotSubscribed")
    public void testFlushAndCleanDiscardsAllAckTypes(boolean receiptEnabled, boolean connecting) {
        ConsumerImpl<?> resettingConsumer = mock(ConsumerImpl.class);
        resettingConsumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        doReturn(new ConsumerStatsRecorderImpl()).when(resettingConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(resettingConsumer).getUnAckedMessageTracker();
        doReturn(receiptEnabled).when(resettingConsumer).isAckReceiptEnabled();
        doReturn(connecting ? cnx : null).when(resettingConsumer).getClientCnx();
        doReturn(HandlerState.State.Connecting).when(resettingConsumer).getState();
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        conf.setBatchIndexAckEnabled(true);
        conf.setAckReceiptEnabled(receiptEnabled);
        MessageIdImpl cumulative = new MessageIdImpl(5, 1, 0);
        MessageIdImpl individual = new MessageIdImpl(5, 2, 0);
        BitSet ackSet = BatchMessageIdImpl.newAckSet(2);
        BatchMessageIdImpl batch0 = new BatchMessageIdImpl(5, 3, 0, 0, 2, ackSet);
        BatchMessageIdImpl batch1 = new BatchMessageIdImpl(5, 3, 0, 1, 2, ackSet);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(resettingConsumer, conf, eventLoopGroup)) {
            tracker.addAcknowledgment(cumulative, AckType.Cumulative, Collections.emptyMap());
            tracker.addAcknowledgment(individual, AckType.Individual, Collections.emptyMap());
            tracker.addAcknowledgment(batch0, AckType.Individual, Collections.emptyMap());

            // An ordinary disconnected flush must retain acknowledgments for retry.
            tracker.flush();
            assertThat(tracker.isDuplicate(cumulative)).isTrue();
            assertThat(tracker.isDuplicate(individual)).isTrue();
            assertThat(tracker.isDuplicate(batch0)).isTrue();
            assertThat(tracker.isDuplicate(batch1)).isFalse();

            // Seek cleanup is repeated before the new connection is installed.
            tracker.flushAndClean();
            tracker.flushAndClean();
            assertThat(tracker.isDuplicate(cumulative)).isFalse();
            assertThat(tracker.isDuplicate(individual)).isFalse();
            assertThat(tracker.isDuplicate(batch0)).as("seek must allow replay of the acknowledged batch index")
                    .isFalse();
            assertThat(tracker.isDuplicate(batch1)).isFalse();
        }
    }

    /** A cumulative ack that the last one includes isn't sent. It gets the result of the last one. */
    @Test(dataProvider = "isNeedReceipt")
    public void testReceiptOfCumulativeAckBelowLastOne(boolean accepted) {
        try (var tracker = newTrackerWithReceipts(true)) {
            cumulativeAck(tracker, 2);
            CompletableFuture<Void> queued = cumulativeAck(tracker, 1);
            clearInvocations(cnx);
            tracker.flush();
            verify(cnx).newAckForReceiptWithFuture(any(), anyLong(), same((TimedCompletableFuture<Void>) queued));
            CompletableFuture<Void> inFlight = cumulativeAck(tracker, 1);
            assertThat(queued).isNotDone();
            assertThat(inFlight).isNotDone();

            // The response of the broker to the last ack
            if (accepted) {
                queued.complete(null);
            } else {
                queued.completeExceptionally(new RuntimeException("ack failed"));
            }
            assertThat(List.of(inFlight, cumulativeAck(tracker, 1)))
                    .allMatch(receipt -> receipt.isDone() && receipt.isCompletedExceptionally() != accepted);
        }
    }

    /** The write of the last ack fails at once, and the application acknowledges a lower message in its callback. */
    @Test
    public void testCumulativeAckInCallbackOfFailedWrite() {
        try (var tracker = newTrackerWithReceipts(true)) {
            cumulativeAck(tracker, 3);
            CompletableFuture<CompletableFuture<Void>> inCallback = new CompletableFuture<>();
            cumulativeAck(tracker, 2).whenComplete((__, e) -> inCallback.complete(cumulativeAck(tracker, 1)));
            failAckCommandSend.set(true);
            tracker.flush();
            assertThat(inCallback).isCompleted();
            assertThat(inCallback.join()).isCompletedExceptionally();
        }
    }

    /**
     * Another thread acknowledges a lower and a higher message after a flush has taken the last cumulative ack. Without
     * a connection, its acks don't wait for the flush or for a receipt.
     */
    @Test(dataProvider = "isNeedReceipt", timeOut = 30000)
    public void testCumulativeAcksDuringFlush(boolean connected) throws Exception {
        List<Long> sent = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<CompletableFuture<Void>> receiptOfFirst = new AtomicReference<>();
        doAnswer(invocation -> {
            sent.add(readAckedEntryId(invocation.getArgument(0)));
            receiptOfFirst.compareAndSet(null, invocation.getArgument(2));
            return null;
        }).when(cnx).newAckForReceiptWithFuture(any(), anyLong(), any());
        try (var tracker = newTrackerWithReceipts(true)) {
            doReturn(connected).when(consumer).isAckReceiptEnabled();
            cumulativeAck(tracker, 2);
            AtomicReference<CompletableFuture<CompletableFuture<Void>>> lower = new AtomicReference<>();
            AtomicReference<CompletableFuture<Void>> otherThread = new AtomicReference<>();
            AtomicBoolean finishedDuringFlush = new AtomicBoolean();
            // The flush looks for chunks right after it has taken the last ack
            consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>() {
                @Override
                public MessageIdImpl[] remove(Object key) {
                    if (otherThread.get() == null) {
                        lower.set(CompletableFuture.supplyAsync(() -> cumulativeAck(tracker, 1)));
                        otherThread.set(lower.get().thenRunAsync(() -> cumulativeAck(tracker, 3)));
                        try {
                            otherThread.get().get(connected ? 200 : 10_000, TimeUnit.MILLISECONDS);
                            finishedDuringFlush.set(true);
                        } catch (Exception e) {
                            // The acks wait for the flush
                        }
                    }
                    return super.remove(key);
                }
            };
            tracker.flush();
            otherThread.get().get(10, TimeUnit.SECONDS);
            assertThat(finishedDuringFlush.get()).isEqualTo(!connected);
            assertThat(sent).containsExactly(2L);

            tracker.flush();
            tracker.flush();
            assertThat(sent).as("the higher ack is sent once, by the next flush").containsExactly(2L, 3L);
            CompletableFuture<Void> lowerReceipt = lower.get().join();
            if (connected) {
                assertThat(lowerReceipt).isNotDone();
                receiptOfFirst.get().completeExceptionally(new RuntimeException("ack failed"));
                assertThat(lowerReceipt).isCompletedExceptionally();
            } else {
                assertThat(lowerReceipt).isCompleted();
            }
        }
    }

    private static long readAckedEntryId(ByteBuf command) {
        ByteBuf view = command.duplicate();
        view.skipBytes(4);
        int commandSize = view.readInt();
        BaseCommand parsed = new BaseCommand();
        parsed.parseFrom(view, commandSize);
        command.release();
        assertEquals(parsed.getAck().getAckType(), AckType.Cumulative);
        assertEquals(parsed.getAck().getMessageIdsCount(), 1);
        return parsed.getAck().getMessageIdAt(0).getEntryId();
    }

    /** The connection is lost after the ack took the lock for receipts. */
    @Test
    public void testCumulativeAcksWhileConnectionIsLost() {
        try (var tracker = newTrackerWithReceipts(true)) {
            cumulativeAck(tracker, 2);
            CompletableFuture<Void> last = cumulativeAck(tracker, 1);
            tracker.flush();
            last.complete(null);
            doReturn(true).doReturn(false).when(consumer).isAckReceiptEnabled();
            assertThat(cumulativeAck(tracker, 1)).as("included in the last ack").isCompleted();
            doReturn(true).doReturn(false).when(consumer).isAckReceiptEnabled();
            assertThat(cumulativeAck(tracker, 3)).as("not sent yet").isNotDone();
        }
    }

    @Test
    public void testReceiptOfListThatQueuesNothing() {
        try (var tracker = newTrackerWithReceipts(false)) {
            CompletableFuture<Void> other = individualAcks(tracker, new MessageIdImpl(5, 1, 0));
            BitSet ackSet = BatchMessageIdImpl.newAckSet(2);
            assertThat(individualAcks(tracker)).as("empty list").isCompleted();
            assertThat(individualAcks(tracker, new BatchMessageIdImpl(5, 2, 0, 0, 2, ackSet))).as("part of a batch")
                    .isCompleted();
            assertThat(individualAcks(tracker, new BatchMessageIdImpl(5, 2, 0, 1, 2, ackSet))).as("rest of the batch")
                    .isSameAs(other).isNotDone();
        }
    }

    /** Another thread acknowledges the rest of a batch, which replaces the ack that the list has queued. */
    @Test(timeOut = 30000)
    public void testReceiptOfListWhileAnotherThreadCompletesBatch() {
        try (var tracker = newTrackerWithReceipts(true)) {
            BitSet ackSet = BatchMessageIdImpl.newAckSet(2);
            BatchMessageIdImpl first = new BatchMessageIdImpl(5, 1, 0, 0, 2, ackSet);
            BatchMessageIdImpl second = new BatchMessageIdImpl(5, 1, 0, 1, 2, ackSet);
            AtomicReference<CompletableFuture<Void>> otherThread = new AtomicReference<>();
            // The list is processed in order, so the ack of the first message is queued before this one is read
            BatchMessageIdImpl otherBatch = new BatchMessageIdImpl(5, 2, 0, 0, 2, BatchMessageIdImpl.newAckSet(2)) {
                @Override
                public BitSet getAckSet() {
                    if (otherThread.get() == null) {
                        otherThread.set(CompletableFuture.supplyAsync(() -> individualAcks(tracker, second)).join());
                    }
                    return super.getAckSet();
                }
            };
            CompletableFuture<Void> receipt = individualAcks(tracker, first, otherBatch);
            assertEquals(tracker.getPendingIndividualAcksSize(), 1);
            assertThat(receipt).isSameAs(otherThread.get()).isNotDone();
            clearInvocations(cnx);
            tracker.flush();
            verify(cnx).newAckForReceiptWithFuture(any(), anyLong(), same((TimedCompletableFuture<Void>) receipt));
        }
    }

    private PersistentAcknowledgmentsGroupingTracker newTrackerWithReceipts(boolean batchIndexAcks) {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        conf.setAckReceiptEnabled(true);
        conf.setBatchIndexAckEnabled(batchIndexAcks);
        doReturn(true).when(consumer).isAckReceiptEnabled();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        return new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);
    }

    private static CompletableFuture<Void> cumulativeAck(PersistentAcknowledgmentsGroupingTracker tracker,
                                                         long entryId) {
        return tracker.addAcknowledgment(new MessageIdImpl(5, entryId, 0), AckType.Cumulative,
                Collections.emptyMap());
    }

    private static CompletableFuture<Void> individualAcks(PersistentAcknowledgmentsGroupingTracker tracker,
                                                          MessageId... ids) {
        return tracker.addListAcknowledgment(List.of(ids), AckType.Individual, Collections.emptyMap());
    }

    @DataProvider
    public Object[][] delayedAckFailure() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "delayedAckFailure")
    public void testFailedWriteCannotRestoreAcksAcrossCleanup(boolean clean, boolean legacyBroker) throws Exception {
        ConsumerImpl<?> resettingConsumer = mock(ConsumerImpl.class);
        resettingConsumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        doReturn(new ConsumerStatsRecorderImpl()).when(resettingConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(resettingConsumer).getUnAckedMessageTracker();
        doReturn(HandlerState.State.Ready).when(resettingConsumer).getState();
        ClientCnx connection = mock(ClientCnx.class);
        doReturn(connection).when(resettingConsumer).getClientCnx();
        doReturn(legacyBroker ? ProtocolVersion.v11_VALUE : ProtocolVersion.v12_VALUE)
                .when(connection).getRemoteEndpointProtocolVersion();
        ChannelHandlerContext delayedContext = mock(ChannelHandlerContext.class);
        doReturn(ImmediateEventExecutor.INSTANCE).when(delayedContext).executor();
        ChannelFuture pendingWrite = mock(ChannelFuture.class);
        List<GenericFutureListener<Future<Void>>> failureListeners = new ArrayList<>();
        doAnswer(invocation -> {
            failureListeners.add(invocation.getArgument(0));
            return pendingWrite;
        }).when(pendingWrite).addListener(any());
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return pendingWrite;
        }).when(delayedContext).write(any());
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return pendingWrite;
        }).when(delayedContext).writeAndFlush(any());
        doReturn(delayedContext).when(connection).ctx();

        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        conf.setBatchIndexAckEnabled(true);
        MessageIdImpl individual = new MessageIdImpl(5, 1, 0);
        BatchMessageIdImpl oldBatch0 = new BatchMessageIdImpl(5, 2, 0, 0, 2, BatchMessageIdImpl.newAckSet(2));
        BitSet replayAckSet = BatchMessageIdImpl.newAckSet(2);
        BatchMessageIdImpl replayBatch0 = new BatchMessageIdImpl(5, 2, 0, 0, 2, replayAckSet);
        BatchMessageIdImpl replayBatch1 = new BatchMessageIdImpl(5, 2, 0, 1, 2, replayAckSet);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(resettingConsumer, conf, eventLoopGroup)) {
            tracker.addAcknowledgment(individual, AckType.Individual, Collections.emptyMap());
            tracker.addAcknowledgment(oldBatch0, AckType.Individual, Collections.emptyMap());
            tracker.flush();
            assertThat(failureListeners).hasSize(legacyBroker ? 2 : 1);
            assertThat(tracker.isDuplicate(individual)).isFalse();
            assertThat(tracker.isDuplicate(oldBatch0)).isFalse();

            doReturn(null).when(resettingConsumer).getClientCnx();
            if (clean) {
                tracker.flushAndClean();
            }
            // The replay creates a fresh batch ack set, and the application acknowledges index 1.
            tracker.addAcknowledgment(replayBatch1, AckType.Individual, Collections.emptyMap());
            assertThat(tracker.isDuplicate(replayBatch0)).isFalse();
            assertThat(tracker.isDuplicate(replayBatch1)).isTrue();

            ChannelFuture failedWrite = mock(ChannelFuture.class);
            doReturn(false).when(failedWrite).isSuccess();
            for (GenericFutureListener<Future<Void>> listener : failureListeners) {
                listener.operationComplete(failedWrite);
            }
            assertThat(tracker.isDuplicate(individual)).as("only ordinary reconnects retry the old ACK")
                    .isEqualTo(!clean);
            assertThat(tracker.isDuplicate(replayBatch0)).as("old partial ACK must not cross seek cleanup")
                    .isEqualTo(!clean);
            assertThat(tracker.isDuplicate(replayBatch1)).isTrue();

            doReturn(connection).when(resettingConsumer).getClientCnx();
            doReturn(successCtx).when(connection).ctx();
            tracker.flush();
            assertThat(tracker.isDuplicate(individual)).isFalse();
            assertThat(tracker.isDuplicate(replayBatch0)).isFalse();
            assertThat(tracker.isDuplicate(replayBatch1)).isFalse();
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testAckTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            MessageIdImpl msg3 = new MessageIdImpl(5, 3, 0);
            MessageIdImpl msg4 = new MessageIdImpl(5, 4, 0);
            MessageIdImpl msg5 = new MessageIdImpl(5, 5, 0);
            MessageIdImpl msg6 = new MessageIdImpl(5, 6, 0);

            assertFalse(tracker.isDuplicate(msg1));

            tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));

            assertFalse(tracker.isDuplicate(msg2));

            tracker.addAcknowledgment(msg5, AckType.Cumulative, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            // Flush while disconnected. the internal tracking will not change
            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            tracker.addAcknowledgment(msg6, AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg6));

            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));
        }
    }

    // Mockito.clearInvocations(T...) is not @SafeVarargs.
    @SuppressWarnings("unchecked")
    @Test
    public void testPeriodicFlushSkipsTrackerWithoutNewAcks() throws Exception {
        ConsumerImpl<?> periodicConsumer = mock(ConsumerImpl.class);
        periodicConsumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        doReturn(new ConsumerStatsRecorderImpl()).when(periodicConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(periodicConsumer).getUnAckedMessageTracker();
        AtomicBoolean connected = new AtomicBoolean(true);
        doAnswer(invocation -> connected.get() ? cnx : null).when(periodicConsumer).getClientCnx();
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.MILLISECONDS.toMicros(10));
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(periodicConsumer, conf, eventLoopGroup)) {
            // runs in the tracker's shared periodic flush task (the group has one event loop), requesting itself again,
            // to count its runs
            AtomicInteger periodicRuns = new AtomicInteger();
            AtomicReference<AcknowledgmentsGroupingFlushes.Registration> probeRef = new AtomicReference<>();
            try (AcknowledgmentsGroupingFlushes.Registration probe = AcknowledgmentsGroupingFlushes.register(
                    eventLoopGroup.next(), conf.getAcknowledgementsGroupTimeMicros(), () -> {
                        periodicRuns.incrementAndGet();
                        probeRef.get().requestFlush();
                    })) {
                probeRef.set(probe);
                probe.requestFlush();

                // without acks, the periodic flushes don't look up the connection
                waitForPeriodicRuns(periodicRuns, 3);
                verify(periodicConsumer, never()).getClientCnx();

                // an ack added while disconnected stays pending, and the periodic flushes retry it
                connected.set(false);
                tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Individual, Collections.emptyMap());
                Awaitility.await().untilAsserted(() -> verify(periodicConsumer, atLeast(2)).getClientCnx());
                assertEquals(tracker.getPendingIndividualAcksSize(), 1);
                // until the connection is back
                connected.set(true);
                Awaitility.await().until(() -> tracker.getPendingIndividualAcksSize() == 0);

                // once flushed, the tracker is skipped again
                clearInvocations(periodicConsumer);
                waitForPeriodicRuns(periodicRuns, 3);
                verify(periodicConsumer, never()).getClientCnx();
            }
        }
    }

    private static void waitForPeriodicRuns(AtomicInteger periodicRuns, int runs) {
        int start = periodicRuns.get();
        Awaitility.await().until(() -> periodicRuns.get() >= start + runs);
    }

    @Test
    public void testPeriodicFlushRetriesAfterAFailure() throws Exception {
        ConsumerImpl<?> failingConsumer = mock(ConsumerImpl.class);
        failingConsumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        doReturn(new ConsumerStatsRecorderImpl()).when(failingConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(failingConsumer).getUnAckedMessageTracker();
        AtomicInteger lookups = new AtomicInteger();
        doAnswer(invocation -> {
            if (lookups.incrementAndGet() == 1) {
                throw new IllegalStateException("failing connection lookup");
            }
            return cnx;
        }).when(failingConsumer).getClientCnx();
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.MILLISECONDS.toMicros(10));
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(failingConsumer, conf, eventLoopGroup)) {
            // the first periodic flush fails, and a later one sends the ack without another ack being added
            tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Individual, Collections.emptyMap());
            Awaitility.await().until(() -> tracker.getPendingIndividualAcksSize() == 0);
            assertTrue(lookups.get() >= 2);
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testFlushWithoutPendingAcksWritesNothing(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            clearInvocations(successCtx);
            tracker.flush();
            verify(successCtx, never()).write(any(), any());
            verify(successCtx, never()).writeAndFlush(any(), any());
            verify(successCtx, never()).flush();

            // a cumulative ack, flushed once, and not again by the next flush
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            tracker.addAcknowledgment(msg1, AckType.Cumulative, Collections.emptyMap());
            tracker.flush();
            verify(successCtx, times(1)).flush();
            clearInvocations(successCtx);
            tracker.flush();
            verify(successCtx, never()).flush();
            // the cumulative ack still counts for the duplicate check
            assertTrue(tracker.isDuplicate(msg1));

            // an individual ack after an empty flush is sent by the next one
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            tracker.addAcknowledgment(msg2, AckType.Individual, Collections.emptyMap());
            tracker.flush();
            verify(successCtx, times(1)).flush();
            assertFalse(tracker.isDuplicate(msg2));
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testBatchAckTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            MessageIdImpl msg3 = new MessageIdImpl(5, 3, 0);
            MessageIdImpl msg4 = new MessageIdImpl(5, 4, 0);
            MessageIdImpl msg5 = new MessageIdImpl(5, 5, 0);
            MessageIdImpl msg6 = new MessageIdImpl(5, 6, 0);

            assertFalse(tracker.isDuplicate(msg1));

            tracker.addListAcknowledgment(Collections.singletonList(msg1), AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));

            assertFalse(tracker.isDuplicate(msg2));

            tracker.addListAcknowledgment(Collections.singletonList(msg5), AckType.Cumulative, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            // Flush while disconnected. the internal tracking will not change
            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            tracker.addListAcknowledgment(Collections.singletonList(msg6), AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg6));

            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateAckingTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);

            assertFalse(tracker.isDuplicate(msg1));

            returnCnx.set(false);
            try {
                CompletableFuture<Void> ackFuture =
                        tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
                // Without a connection, the ack waits for the next flush instead of failing
                assertFalse(ackFuture.isCompletedExceptionally());
                assertTrue(tracker.isDuplicate(msg1));
            } finally {
                returnCnx.set(true);
            }

            tracker.flush();
            assertFalse(tracker.isDuplicate(msg1));

            tracker.addAcknowledgment(msg2, AckType.Individual, Collections.emptyMap());
            // Since we were connected, the ack went out immediately
            assertFalse(tracker.isDuplicate(msg2));
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateAcksWaitForTheSubscription(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            MessageIdImpl msg3 = new MessageIdImpl(5, 3, 0);
            MessageIdImpl msg4 = new MessageIdImpl(5, 4, 0);

            // Reconnected but not subscribed yet: the broker would drop the acks sent on the new connection
            doReturn(HandlerState.State.Connecting).when(consumer).getState();
            clearInvocations(cnx);
            try {
                assertFalse(tracker.addAcknowledgment(msg2, AckType.Cumulative, Collections.emptyMap())
                        .isCompletedExceptionally());
                assertFalse(tracker.addAcknowledgment(msg4, AckType.Individual, Collections.emptyMap())
                        .isCompletedExceptionally());
                assertTrue(tracker.isDuplicate(msg1));
                assertFalse(tracker.isDuplicate(msg3));
                assertTrue(tracker.isDuplicate(msg4));
                assertEquals(tracker.getPendingIndividualAcksSize(), 1);
                verifyNoInteractions(cnx);
            } finally {
                doReturn(HandlerState.State.Ready).when(consumer).getState();
            }

            // The flush that follows the subscription sends them
            tracker.flush();
            assertFalse(tracker.isDuplicate(msg4));
            assertEquals(tracker.getPendingIndividualAcksSize(), 0);
        }
    }

    @Test
    public void testIndividualAckPropertiesAreCheckedAfterInterceptor() {
        ConsumerImpl<?> disconnectedConsumer = mock(ConsumerImpl.class);
        doReturn(new ConsumerStatsRecorderImpl()).when(disconnectedConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(disconnectedConsumer).getUnAckedMessageTracker();
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(disconnectedConsumer, conf, eventLoopGroup)) {
            MessageIdImpl messageId = new MessageIdImpl(5, 1, 0);
            Map<String, Long> properties = new HashMap<>();
            doAnswer(invocation -> {
                properties.put("interceptor-property", 1L);
                return null;
            }).when(disconnectedConsumer).onAcknowledge(messageId, null);
            // Adding properties in the interceptor must force the immediate path. With no connection it fails,
            // whereas incorrectly checking the initially empty map would queue a successful grouped ACK.
            CompletableFuture<Void> result = tracker.addAcknowledgment(messageId, AckType.Individual, properties);
            assertTrue(result.isCompletedExceptionally());
            assertEquals(tracker.getPendingIndividualAcksSize(), 0);
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateBatchAckingTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);

            assertFalse(tracker.isDuplicate(msg1));

            returnCnx.set(false);
            try {
                tracker.addListAcknowledgment(
                        Collections.singletonList(msg1), AckType.Individual, Collections.emptyMap());
                assertTrue(tracker.isDuplicate(msg1));
            } finally {
                returnCnx.set(true);
            }

            tracker.flush();
            assertFalse(tracker.isDuplicate(msg1));

            tracker.addListAcknowledgment(Collections.singletonList(msg2), AckType.Individual, Collections.emptyMap());

            tracker.flush();
            // Since we were connected, the ack went out immediately
            assertFalse(tracker.isDuplicate(msg2));
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testAckTrackerMultiAck(boolean isNeedReceipt) {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(ProtocolVersion.v12_VALUE);

            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            MessageIdImpl msg3 = new MessageIdImpl(5, 3, 0);
            MessageIdImpl msg4 = new MessageIdImpl(5, 4, 0);
            MessageIdImpl msg5 = new MessageIdImpl(5, 5, 0);
            MessageIdImpl msg6 = new MessageIdImpl(5, 6, 0);

            assertFalse(tracker.isDuplicate(msg1));

            tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));

            assertFalse(tracker.isDuplicate(msg2));

            tracker.addAcknowledgment(msg5, AckType.Cumulative, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            // Flush while disconnected. the internal tracking will not change
            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            tracker.addAcknowledgment(msg6, AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg6));

            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));
        }
    }

    @Test
    public void testFlushRetainsPendingIndividualAckOnSendFailureWithoutAckReceipt() throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(false);
        doReturn(false).when(consumer).isAckReceiptEnabled();
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
            assertEquals(tracker.getPendingIndividualAcksSize(), 1);

            doReturn(createFailedChannelHandlerContext()).when(cnx).ctx();

            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertEquals(tracker.getPendingIndividualAcksSize(), 1);

            doReturn(successCtx).when(cnx).ctx();

            tracker.flush();

            assertFalse(tracker.isDuplicate(msg1));
            assertEquals(tracker.getPendingIndividualAcksSize(), 0);
        }
    }

    /** A failed flush of the connection completes the futures of its other writes, whose callbacks are user code. */
    @Test(timeOut = 30000)
    public void testFlushesConnectionWithoutLock() {
        ChannelHandlerContext ctx = ClientTestFixtures.mockChannelHandlerContext();
        AtomicBoolean flushed = new AtomicBoolean();
        try (var tracker = newTracker(false)) {
            doAnswer(invocation -> {
                CompletableFuture.runAsync(tracker::flush).get(10, TimeUnit.SECONDS);
                flushed.set(true);
                return ctx;
            }).when(ctx).flush();
            doReturn(ctx).when(cnx).ctx();
            tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Individual, Collections.emptyMap());
            tracker.flush();
            assertTrue(flushed.get());
        }
    }

    /** The flush completes the receipts itself when the connection no longer supports them. */
    @Test(timeOut = 30000)
    public void testCompletesReceiptsWithoutLock() throws Exception {
        try (var tracker = newTracker(true)) {
            doReturn(true).when(consumer).isAckReceiptEnabled();
            CompletableFuture<Void> receipt =
                    tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Individual, Collections.emptyMap());
            CompletableFuture<Void> callback = receipt.thenRun(() ->
                    CompletableFuture.runAsync(tracker::flush).orTimeout(10, TimeUnit.SECONDS).join());
            assertFalse(receipt.isDone());
            doReturn(false).when(consumer).isAckReceiptEnabled();
            tracker.flush();
            assertTrue(callback.isDone());
            callback.get();
        }
    }

    /** The consumer closes before the event loop has written the acks of its last flush. */
    @Test(dataProvider = "isNeedReceipt", timeOut = 30000)
    public void testCloseKeepsReceiptsOfQueuedAcks(boolean supportsReceipts) throws Exception {
        try (var tracker = newTracker(true)) {
            doReturn(true).when(consumer).isAckReceiptEnabled();
            doReturn(supportsReceipts ? Commands.getCurrentProtocolVersion() : ProtocolVersion.v12_VALUE)
                    .when(cnx).getRemoteEndpointProtocolVersion();
            ChannelHandlerContext ctx = ClientTestFixtures.mockChannelHandlerContext();
            EventExecutor connectionEventLoop = mock(EventExecutor.class);
            doReturn(connectionEventLoop).when(ctx).executor();
            AtomicReference<Runnable> queued = new AtomicReference<>();
            doAnswer(invocation -> {
                queued.set(invocation.getArgument(0));
                return null;
            }).when(connectionEventLoop).execute(any());
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                invocation.getArgument(2, TimedCompletableFuture.class).complete(null);
                return null;
            }).when(cnx).newAckForReceiptWithFuture(any(), anyLong(), any());
            doReturn(ctx).when(cnx).ctx();
            CompletableFuture<Void> receipt =
                    tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Individual, Collections.emptyMap());
            tracker.close();
            // Drain all event loop executors so unsent ack receipt failure callbacks finish deterministically
            drainEventLoop("after tracker.close() in testCloseKeepsReceiptsOfQueuedAcks");
            assertFalse(receipt.isDone());
            queued.get().run();
            receipt.get(10, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] receiptsAndRejected() {
        return new Object[][]{{false, false}, {false, true}, {true, false}, {true, true}};
    }

    /** The event loop rejects the commands, or the first write throws. */
    @Test(dataProvider = "receiptsAndRejected")
    public void testFlushFailsToSend(boolean receipts, boolean rejected) {
        try (var tracker = newTracker(receipts)) {
            doReturn(receipts).when(consumer).isAckReceiptEnabled();
            doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
            ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
            EventExecutor eventLoop = mock(EventExecutor.class);
            doReturn(eventLoop).when(ctx).executor();
            List<ByteBuf> buffers = new ArrayList<>();
            doAnswer(invocation -> {
                ((PersistentAcknowledgmentsGroupingTracker.AckWrites) invocation.getArgument(0)).commands
                        .forEach(command -> buffers.add(command.buffer()));
                if (rejected) {
                    throw new RejectedExecutionException("shut down");
                }
                invocation.getArgument(0, Runnable.class).run();
                return null;
            }).when(eventLoop).execute(any());
            Answer<Object> failingWrite = invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                throw new IllegalStateException("failed write");
            };
            doAnswer(failingWrite).when(ctx).write(any());
            doAnswer(failingWrite).when(ctx).write(any(), any());
            doAnswer(failingWrite).when(cnx).newAckForReceiptWithFuture(any(), anyLong(), any());
            doReturn(ctx).when(cnx).ctx();
            tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Cumulative, Collections.emptyMap());
            CompletableFuture<Void> individual =
                    tracker.addAcknowledgment(new MessageIdImpl(5, 3, 0), AckType.Individual, Collections.emptyMap());
            tracker.flush();
            assertThat(buffers).hasSize(2).allMatch(buffer -> buffer.refCnt() == 0);
            assertEquals(individual.isCompletedExceptionally(), receipts);
            // With a receipt, the application learns that the ack failed
            assertEquals(tracker.getPendingIndividualAcksSize(), receipts ? 0 : 1);
            verify(ctx, never()).flush();
        }
    }

    private PersistentAcknowledgmentsGroupingTracker newTracker(boolean receipts) {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        conf.setAckReceiptEnabled(receipts);
        doReturn(false).when(consumer).isAckReceiptEnabled();
        return new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);
    }

    @Test
    public void testMixedChunkAndBatchAcksRestoreAfterWriteFailure() {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        doReturn(false).when(consumer).isAckReceiptEnabled();
        doReturn(ProtocolVersion.v12_VALUE).when(cnx).getRemoteEndpointProtocolVersion();
        MessageIdImpl individual = new MessageIdImpl(5, 1, 0);
        MessageIdImpl firstChunk = new MessageIdImpl(5, 2, 0);
        MessageIdImpl lastChunk = new MessageIdImpl(5, 3, 0);
        ChunkMessageIdImpl chunked = new ChunkMessageIdImpl(firstChunk, lastChunk);
        MessageIdImpl[] chunks = {firstChunk, null, lastChunk};
        MessageIdImpl batchPosition = new MessageIdImpl(5, 4, 0);
        List<BaseCommand> written = new ArrayList<>();
        ChannelHandlerContext failed = createFailedChannelHandlerContext();
        ChannelHandlerContext capturing = mock(ChannelHandlerContext.class);
        doReturn(ImmediateEventExecutor.INSTANCE).when(capturing).executor();
        doAnswer(invocation -> {
            ByteBuf command = invocation.getArgument(0);
            ByteBuf view = command.duplicate();
            view.skipBytes(4);
            int commandSize = view.readInt();
            BaseCommand parsed = new BaseCommand();
            parsed.parseFrom(view, commandSize);
            parsed.materialize();
            written.add(parsed);
            return failed.write(command);
        }).when(capturing).write(any());
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            consumer.unAckedChunkedMessageIdSequenceMap.put(chunked, chunks);
            tracker.addAcknowledgment(individual, AckType.Individual, Collections.emptyMap());
            tracker.addAcknowledgment(chunked, AckType.Individual, Collections.emptyMap());
            tracker.doIndividualBatchAckAsync(new BatchMessageIdImpl(5, 4, 0, 3, 10, null));
            doReturn(capturing).when(cnx).ctx();
            tracker.flush();

            assertEquals(written.size(), 1);
            var ack = written.get(0).getAck();
            assertEquals(ack.getMessageIdsCount(), 4);
            for (int i = 0; i < 4; i++) {
                assertEquals(ack.getMessageIdAt(i).getLedgerId(), 5L);
                assertEquals(ack.getMessageIdAt(i).getEntryId(), i + 1L);
            }
            assertEquals(ack.getMessageIdAt(3).getAckSetAt(0), 1015L);
            assertEquals(tracker.getPendingIndividualAcksSize(), 2);
            assertEquals(consumer.unAckedChunkedMessageIdSequenceMap.get(chunked), chunks);
            assertFalse(tracker.pendingIndividualBatchIndexAcks.get(batchPosition).get(3));

            doReturn(successCtx).when(cnx).ctx();
            tracker.flush();
            assertEquals(tracker.getPendingIndividualAcksSize(), 0);
            assertFalse(consumer.unAckedChunkedMessageIdSequenceMap.containsKey(chunked));
            assertTrue(tracker.pendingIndividualBatchIndexAcks.isEmpty());
        }
    }

    @Test
    public void testCloseWhileDisconnectedFailsAckReceipts() throws Exception {
        ConsumerImpl<?> closingConsumer = mock(ConsumerImpl.class);
        doReturn(new ConsumerStatsRecorderImpl()).when(closingConsumer).getStats();
        doReturn(UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED)
                .when(closingConsumer).getUnAckedMessageTracker();
        doReturn(HandlerState.State.Ready).when(closingConsumer).getState();
        doReturn(cnx).when(closingConsumer).getClientCnx();
        doReturn(true).when(closingConsumer).isAckReceiptEnabled();
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        conf.setAckReceiptEnabled(true);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(closingConsumer, conf, eventLoopGroup)) {
            CompletableFuture<Void> individual =
                    tracker.addAcknowledgment(new MessageIdImpl(5, 9, 0), AckType.Individual, Collections.emptyMap());
            tracker.addAcknowledgment(new MessageIdImpl(5, 2, 0), AckType.Cumulative, Collections.emptyMap());
            CompletableFuture<Void> cumulative =
                    tracker.addAcknowledgment(new MessageIdImpl(5, 1, 0), AckType.Cumulative, Collections.emptyMap());
            assertThat(individual).isNotDone();
            assertThat(cumulative).isNotDone();
            CompletableFuture<Thread> callbackThread = individual.handle((ignore, ex) -> Thread.currentThread());

            // The connection is lost before the acks are flushed, and the consumer closes before it reconnects
            doReturn(null).when(closingConsumer).getClientCnx();
            doReturn(false).when(closingConsumer).isAckReceiptEnabled();
            tracker.close();

            // The consumer closes the tracker under its lock. Waiting for the receipt itself could run the callback
            // here
            assertThat(callbackThread).succeedsWithin(10, TimeUnit.SECONDS)
                    .as("callbacks must not run on the closing thread")
                    .isNotSameAs(Thread.currentThread());
            assertFailsWithAlreadyClosed(individual);
            assertFailsWithAlreadyClosed(cumulative);

            // Drain failUnsentAckReceipts() before re-stubbing closingConsumer on the test thread.
            drainEventLoop("after tracker.close() in testCloseWhileDisconnectedFailsAckReceipts");

            // An ack that passed the consumer's state check before the close
            doReturn(cnx).when(closingConsumer).getClientCnx();
            doReturn(true).when(closingConsumer).isAckReceiptEnabled();
            assertFailsWithAlreadyClosed(
                    tracker.addAcknowledgment(new MessageIdImpl(5, 10, 0), AckType.Individual, Collections.emptyMap()));
        }
    }

    private static void assertFailsWithAlreadyClosed(CompletableFuture<Void> receipt) {
        assertThat(receipt).failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @Test
    public void testFlushFailsAckFutureOnSendFailureWithAckReceipt() throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(true);
        doReturn(true).when(consumer).isAckReceiptEnabled();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            CompletableFuture<Void> ackFuture =
                    tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
            assertEquals(tracker.getPendingIndividualAcksSize(), 1);

            failAckCommandSend.set(true);
            tracker.flush();

            assertTrue(ackFuture.isCompletedExceptionally());
            assertFalse(tracker.isDuplicate(msg1));
            assertEquals(tracker.getPendingIndividualAcksSize(), 0);
        }
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testBatchAckTrackerMultiAck(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(ProtocolVersion.v12_VALUE);

            MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);
            MessageIdImpl msg3 = new MessageIdImpl(5, 3, 0);
            MessageIdImpl msg4 = new MessageIdImpl(5, 4, 0);
            MessageIdImpl msg5 = new MessageIdImpl(5, 5, 0);
            MessageIdImpl msg6 = new MessageIdImpl(5, 6, 0);

            assertFalse(tracker.isDuplicate(msg1));

            tracker.addListAcknowledgment(Collections.singletonList(msg1), AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));

            assertFalse(tracker.isDuplicate(msg2));

            tracker.addListAcknowledgment(Collections.singletonList(msg5), AckType.Cumulative, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            // Flush while disconnected. the internal tracking will not change
            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));

            tracker.addListAcknowledgment(Collections.singletonList(msg6), AckType.Individual, Collections.emptyMap());
            assertTrue(tracker.isDuplicate(msg6));

            tracker.flush();

            assertTrue(tracker.isDuplicate(msg1));
            assertTrue(tracker.isDuplicate(msg2));
            assertTrue(tracker.isDuplicate(msg3));

            assertTrue(tracker.isDuplicate(msg4));
            assertTrue(tracker.isDuplicate(msg5));
            assertFalse(tracker.isDuplicate(msg6));
        }
    }

    @Test
    public void testDoIndividualBatchAckAsync() {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            var messageId1 = new BatchMessageIdImpl(5, 1, 0, 3, 10, null);
            BitSet bitSet = new BitSet(20);
            for (int i = 0; i < 20; i++) {
                bitSet.set(i, true);
            }
            var messageId2 = new BatchMessageIdImpl(3, 2, 0, 5, 20, bitSet);
            tracker.doIndividualBatchAckAsync(messageId1);
            tracker.doIndividualBatchAckAsync(messageId2);
            var batchIndexAcks = tracker.pendingIndividualBatchIndexAcks;
            MessageIdImpl position1 = new MessageIdImpl(5, 1, 0);
            MessageIdImpl position2 = new MessageIdImpl(3, 2, 0);
            assertTrue(batchIndexAcks.containsKey(position1));
            assertNotNull(batchIndexAcks.get(position1));
            assertEquals(batchIndexAcks.get(position1).cardinality(), 9);
            assertTrue(batchIndexAcks.containsKey(position2));
            assertNotNull(batchIndexAcks.get(position2));
            assertEquals(batchIndexAcks.get(position2).cardinality(), 19);
        }
    }

    @Test
    public void testDoIndividualBatchAckNeverAffectIsDuplicate() throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setMaxAcknowledgmentGroupSize(1);
        try (var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup)) {
            BatchMessageIdImpl batchMessageId0 = new BatchMessageIdImpl(5, 1, 0, 0, 10, null);
            BatchMessageIdImpl batchMessageId1 = new BatchMessageIdImpl(5, 1, 0, 1, 10, null);

            int loops = 10000;
            int addAcknowledgmentThreadCount = 10;
            List<Thread> addAcknowledgmentThreads = new ArrayList<>(addAcknowledgmentThreadCount);
            for (int i = 0; i < addAcknowledgmentThreadCount; i++) {
                Thread addAcknowledgmentThread = new Thread(() -> {
                    for (int j = 0; j < loops; j++) {
                        tracker.addAcknowledgment(batchMessageId0, AckType.Individual, Collections.emptyMap());
                    }
                }, "doIndividualBatchAck-thread-" + i);
                addAcknowledgmentThread.start();
                addAcknowledgmentThreads.add(addAcknowledgmentThread);
            }

            int isDuplicateThreadCount = 10;
            AtomicBoolean assertResult = new AtomicBoolean();
            List<Thread> isDuplicateThreads = new ArrayList<>(isDuplicateThreadCount);
            for (int i = 0; i < isDuplicateThreadCount; i++) {
                Thread isDuplicateThread = new Thread(() -> {
                    for (int j = 0; j < loops; j++) {
                        boolean duplicate = tracker.isDuplicate(batchMessageId1);
                        assertResult.compareAndSet(false, duplicate);
                    }
                }, "isDuplicate-thread-" + i);
                isDuplicateThread.start();
                isDuplicateThreads.add(isDuplicateThread);
            }

            for (Thread addAcknowledgmentThread : addAcknowledgmentThreads) {
                addAcknowledgmentThread.join();
            }

            for (Thread isDuplicateThread : isDuplicateThreads) {
                isDuplicateThread.join();
            }

            assertFalse(assertResult.get());
        }
    }

    @Test(timeOut = 30000)
    public void testCloseWithAckReceiptsDrainsEventLoopBeforeMockStubbing() throws Exception {
        doReturn("persistent://public/default/topic").when(consumer).getTopic();
        doReturn("sub").when(consumer).getSubscription();
        try (var tracker = newTrackerWithReceipts(true)) {
            CountDownLatch eventLoopBlocked = new CountDownLatch(1);
            CountDownLatch releaseEventLoop = new CountDownLatch(1);
            CompletableFuture<Void> blocker = CompletableFuture.runAsync(() -> {
                eventLoopBlocked.countDown();
                try {
                    assertTrue(releaseEventLoop.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, eventLoopGroup.next());
            assertTrue(eventLoopBlocked.await(10, TimeUnit.SECONDS));

            // close() queues failUnsentAckReceipts() onto eventLoop behind the blocker task.
            tracker.close();
            releaseEventLoop.countDown();
            blocker.get(10, TimeUnit.SECONDS);

            // Draining ensures failUnsentAckReceipts() finishes reading getTopic()/getSubscription() before stubbing.
            drainEventLoop("after tracker.close() in testCloseWithAckReceiptsDrainsEventLoopBeforeMockStubbing");
            verify(consumer).getTopic();
            verify(consumer).getSubscription();
            doReturn(false).when(consumer).isAckReceiptEnabled();
            assertFalse(consumer.isAckReceiptEnabled());
        }
    }

    @Test(timeOut = 30000)
    public void testDrainEventLoopCoversAllExecutorsInMultiThreadGroup() throws Exception {
        MultiThreadIoEventLoopGroup multiThreadGroup =
                new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
        try {
            List<EventExecutor> executors = new ArrayList<>();
            for (EventExecutor executor : multiThreadGroup) {
                executors.add(executor);
            }
            assertEquals(executors.size(), 2);

            // Check [0, 1, 1] so a single-executor drain fails regardless of fixed index or round-robin parity.
            int[] targetIndices = new int[] { 0, 1, 1 };
            for (int attempt = 0; attempt < targetIndices.length; attempt++) {
                int idx = targetIndices[attempt];
                EventExecutor targetLoop = executors.get(idx);
                EventExecutor otherLoop = executors.get((idx + 1) % executors.size());

                CountDownLatch blocked = new CountDownLatch(1);
                CountDownLatch release = new CountDownLatch(1);
                AtomicBoolean followUpCompleted = new AtomicBoolean(false);
                try {
                    targetLoop.execute(() -> {
                        blocked.countDown();
                        try {
                            assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    assertTrue(blocked.await(10, TimeUnit.SECONDS));
                    targetLoop.execute(() -> followUpCompleted.set(true));

                    String context = "multi-executor test attempt " + attempt + " loop " + idx;
                    CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                            drainEventLoop(multiThreadGroup, context, 10, TimeUnit.SECONDS));
                    // Other loop can finish immediately while targetLoop stays blocked, so drain must wait.
                    otherLoop.submit(() -> { }).get(10, TimeUnit.SECONDS);
                    expectThrows(TimeoutException.class, () -> drainFuture.get(100, TimeUnit.MILLISECONDS));
                    assertFalse(followUpCompleted.get());

                    release.countDown();
                    drainFuture.get(10, TimeUnit.SECONDS);
                    assertTrue(followUpCompleted.get());
                } finally {
                    release.countDown();
                }
            }
        } finally {
            multiThreadGroup.shutdownGracefully().get(10, TimeUnit.SECONDS);
        }
    }

    @Test(timeOut = 30000)
    public void testDrainEventLoopTimeoutIncludesContext() throws Exception {
        MultiThreadIoEventLoopGroup blockedGroup =
                new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            blockedGroup.next().execute(() -> {
                blocked.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blocked.await(10, TimeUnit.SECONDS));

            AssertionError error = expectThrows(AssertionError.class, () ->
                    drainEventLoop(blockedGroup, "after test sampleTest", 50, TimeUnit.MILLISECONDS));
            assertThat(error.getMessage())
                    .contains("after test sampleTest")
                    .contains("50 milliseconds")
                    .contains("still pending");
        } finally {
            release.countDown();
            blockedGroup.shutdownGracefully().get(10, TimeUnit.SECONDS);
        }
    }

    public class ClientCnxTest extends ClientCnx {

        public ClientCnxTest(ClientConfigurationData conf, EventLoopGroup eventLoopGroup) {
            super(InstrumentProvider.NOOP, conf, eventLoopGroup);
        }

        @Override
        public CompletableFuture<Void> newAckForReceipt(ByteBuf request, long requestId) {
            if (failAckCommandSend.get()) {
                return CompletableFuture.failedFuture(new RuntimeException("ack send failed"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void newAckForReceiptWithFuture(ByteBuf request, long requestId,
                                               TimedCompletableFuture<Void> future) {
            if (failAckCommandSend.get()) {
                future.completeExceptionally(new RuntimeException("ack send failed"));
            }
        }
    }

    private ChannelHandlerContext createFailedChannelHandlerContext() {
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        doReturn(ImmediateEventExecutor.INSTANCE).when(ctx).executor();
        ChannelFuture listenerFuture = mock(ChannelFuture.class);
        ChannelFuture failedFuture = mock(ChannelFuture.class);
        when(failedFuture.isSuccess()).thenReturn(false);
        when(failedFuture.cause()).thenReturn(new RuntimeException("ack send failed"));
        doAnswer(invocation -> {
            GenericFutureListener<Future<Void>> listener = invocation.getArgument(0);
            listener.operationComplete(failedFuture);
            return listenerFuture;
        }).when(listenerFuture).addListener(any());
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return listenerFuture;
        }).when(ctx).write(any());
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return listenerFuture;
        }).when(ctx).writeAndFlush(any());
        return ctx;
    }
}
