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
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.var;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.TimedCompletableFuture;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AcknowledgementsGroupingTrackerTest {

    private ClientCnx cnx;
    private ConsumerImpl<?> consumer;
    private EventLoopGroup eventLoopGroup;
    private AtomicBoolean returnCnx = new AtomicBoolean(true);
    private ChannelHandlerContext successCtx;
    private AtomicBoolean failAckCommandSend = new AtomicBoolean(false);

    @BeforeClass
    public void setup() throws NoSuchFieldException, IllegalAccessException {
        eventLoopGroup = new NioEventLoopGroup(1);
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
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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

        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testBatchAckTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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

        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateAckingTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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
        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateAcksWaitForTheSubscription(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        PersistentAcknowledgmentsGroupingTracker tracker =
                new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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
        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testImmediateBatchAckingTracker(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setAckReceiptEnabled(isNeedReceipt);
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

        MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
        MessageIdImpl msg2 = new MessageIdImpl(5, 2, 0);

        assertFalse(tracker.isDuplicate(msg1));

        returnCnx.set(false);
        try {
            tracker.addListAcknowledgment(Collections.singletonList(msg1), AckType.Individual, Collections.emptyMap());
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
        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testAckTrackerMultiAck(boolean isNeedReceipt) {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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

        tracker.close();
    }

    @Test
    public void testFlushRetainsPendingIndividualAckOnSendFailureWithoutAckReceipt() throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(false);
        doReturn(false).when(consumer).isAckReceiptEnabled();
        PersistentAcknowledgmentsGroupingTracker tracker =
                new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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
        tracker.close();
    }

    @Test
    public void testCloseWhileDisconnectedFailsAckReceipts() {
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
        PersistentAcknowledgmentsGroupingTracker tracker =
                new PersistentAcknowledgmentsGroupingTracker(closingConsumer, conf, eventLoopGroup);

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

        assertFailsWithAlreadyClosed(individual);
        assertFailsWithAlreadyClosed(cumulative);
        // The consumer closes the tracker under its lock
        assertThat(callbackThread.join()).as("callbacks must not run on the closing thread")
                .isNotSameAs(Thread.currentThread());

        // An ack that passed the consumer's state check before the close
        doReturn(cnx).when(closingConsumer).getClientCnx();
        doReturn(true).when(closingConsumer).isAckReceiptEnabled();
        assertFailsWithAlreadyClosed(
                tracker.addAcknowledgment(new MessageIdImpl(5, 10, 0), AckType.Individual, Collections.emptyMap()));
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
        PersistentAcknowledgmentsGroupingTracker tracker =
                new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

        MessageIdImpl msg1 = new MessageIdImpl(5, 1, 0);
        CompletableFuture<Void> ackFuture =
                tracker.addAcknowledgment(msg1, AckType.Individual, Collections.emptyMap());
        assertEquals(tracker.getPendingIndividualAcksSize(), 1);

        failAckCommandSend.set(true);
        tracker.flush();

        assertTrue(ackFuture.isCompletedExceptionally());
        assertFalse(tracker.isDuplicate(msg1));
        assertEquals(tracker.getPendingIndividualAcksSize(), 0);

        failAckCommandSend.set(false);
        tracker.close();
    }

    @Test(dataProvider = "isNeedReceipt")
    public void testBatchAckTrackerMultiAck(boolean isNeedReceipt) throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.SECONDS.toMicros(10));
        conf.setAckReceiptEnabled(isNeedReceipt);
        AcknowledgmentsGroupingTracker tracker;
        tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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

        tracker.close();
    }

    @Test
    public void testDoIndividualBatchAckAsync() {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        var tracker = new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);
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
        tracker.close();
    }

    @Test
    public void testDoIndividualBatchAckNeverAffectIsDuplicate() throws Exception {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setMaxAcknowledgmentGroupSize(1);
        PersistentAcknowledgmentsGroupingTracker tracker =
                new PersistentAcknowledgmentsGroupingTracker(consumer, conf, eventLoopGroup);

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
                    assertResult.set(assertResult.get() || duplicate);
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

    public class ClientCnxTest extends ClientCnx {

        public ClientCnxTest(ClientConfigurationData conf, EventLoopGroup eventLoopGroup) {
            super(InstrumentProvider.NOOP, conf, eventLoopGroup);
        }

        @Override
        public CompletableFuture<Void> newAckForReceipt(ByteBuf request, long requestId) {
            if (failAckCommandSend.get()) {
                return FutureUtil.failedFuture(new RuntimeException("ack send failed"));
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
