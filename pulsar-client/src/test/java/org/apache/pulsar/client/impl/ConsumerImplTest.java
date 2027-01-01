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

import static org.apache.pulsar.client.impl.ClientTestFixtures.assertConsumerRegistered;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Cleanup;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessagePayload;
import org.apache.pulsar.client.api.MessagePayloadContext;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.TopicConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionBuilderImpl;
import org.apache.pulsar.client.impl.transaction.TransactionCoordinatorClientImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandAck.ValidationError;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.Backoff;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ConsumerImplTest {
    private final String topic = "non-persistent://tenant/ns1/my-topic";

    private ExecutorProvider executorProvider;
    private ExecutorService internalExecutor;
    private ConsumerImpl<byte[]> consumer;
    private ConsumerConfigurationData<byte[]> consumerConf;

    @BeforeMethod(alwaysRun = true)
    public void setUp() {
        consumerConf = new ConsumerConfigurationData<>();
        createConsumer(consumerConf);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void createConsumer(ConsumerConfigurationData consumerConf) {
        createConsumer(consumerConf, topic);
    }

    private void createConsumer(ConsumerConfigurationData consumerConf, String topicName) {
        createConsumer(consumerConf, topicName, null);
    }

    private void createConsumer(ConsumerConfigurationData consumerConf, String topicName,
                                ConsumerInterceptor<byte[]> interceptor) {
        createConsumer(consumerConf, topicName, interceptor, null);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void createConsumer(ConsumerConfigurationData consumerConf, String topicName,
                                ConsumerInterceptor<byte[]> interceptor, Schema<byte[]> schema) {
        cleanup();
        executorProvider = new ExecutorProvider(1, "ConsumerImplTest");
        internalExecutor = Executors.newSingleThreadScheduledExecutor();

        PulsarClientImpl client = ClientTestFixtures.createPulsarClientMock(executorProvider, internalExecutor);
        ClientConfigurationData clientConf = client.getConfiguration();
        clientConf.setOperationTimeoutMs(100);
        clientConf.setStatsIntervalSeconds(0);
        CompletableFuture<Consumer<byte[]>> subscribeFuture = new CompletableFuture<>();

        consumerConf.setSubscriptionName("test-sub");
        ConsumerInterceptors<byte[]> interceptors =
                interceptor == null ? null : new ConsumerInterceptors<>(Collections.singletonList(interceptor));
        consumer = ConsumerImpl.newConsumerImpl(client, topicName, consumerConf,
                executorProvider, -1, false, subscribeFuture, null, schema, interceptors,
                true);
        consumer.setState(HandlerState.State.Ready);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (executorProvider != null) {
            executorProvider.shutdownNow();
            executorProvider = null;
        }
        if (internalExecutor != null) {
            internalExecutor.shutdownNow();
            internalExecutor = null;
        }
    }

    /**
     * Reproduces the chunked-message bookkeeping data race in {@link ConsumerImpl}, using the real
     * production cross-thread pair.
     * <ul>
     *   <li>{@code processMessageChunk(...)} on the Netty IO event-loop thread (here: the "receiver" thread);</li>
     *   <li>{@code removeExpireIncompleteChunkedMessages()} on the internalPinnedExecutor (here: the "expirer"
     *       thread).</li>
     * </ul>
     *
     * <p>The faithful scenario is "a late chunk arrives for a uuid that is concurrently being expired": for each uuid
     * the receiver delivers chunk 0, marks the ctx as already expired (receivedTime = 0), then delivers a late chunk 1
     * that writes into the same {@code chunkedMsgBuffer} — exactly when the expiry task may release/recycle that ctx.
     * Without serialization this races (use-after-free / double-recycle). With the fix, both paths take
     * chunkedMessageLock, so it passes and pendingChunkedMessageCount stays equal to chunkedMessagesMap.size().
     */
    @Test(timeOut = 60000)
    public void testChunkedMessageCountRaceBetweenReceiveAndExpiry() throws Exception {
        // No max-pending eviction on the receive thread, so only the expiry path removes entries
        consumerConf.setMaxPendingChunkedMessage(0);
        createConsumer(consumerConf);
        // Enable the expiry path (so removeExpireIncompleteChunkedMessages actually works) but skip its lazy
        // self-scheduling so the test doesn't need a scheduled-executor mock.
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 1L;
        consumer.expireChunkMessageTaskScheduled.set(true);

        final int rounds = 5;
        final int iterations = 50000;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        // The workers use this consumer rather than the field, which the next test's setup reassigns, and they stop
        // on this flag: if the test is interrupted (TestNG's timeout) the finally below stops them before teardown.
        final ConsumerImpl<byte[]> target = consumer;
        final AtomicBoolean stop = new AtomicBoolean();
        final List<Thread> workers = new ArrayList<>();

        try {
            for (int round = 0; round < rounds && error.get() == null; round++) {
                final int currentRound = round;
                final CountDownLatch start = new CountDownLatch(1);
                Thread receiver = new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < iterations && error.get() == null && !stop.get(); i++) {
                            String uuid = "uuid-" + currentRound + "-" + i;
                            sendChunk(target, uuid, 0, 3);
                            ConsumerImpl.ChunkedMessageCtx ctx = target.chunkedMessagesMap.get(uuid);
                            if (ctx != null) {
                                // Make it eligible for removeExpireIncompleteChunkedMessages right away.
                                ctx.receivedTime = 0;
                            }
                            // Late chunk for the now-expiring uuid -> writes into the same ctx buffer.
                            sendChunk(target, uuid, 1, 3);
                        }
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                }, "receiver-netty-sim");

                Thread expirer = new Thread(() -> {
                    try {
                        start.await();
                        // also stop on a failure: corrupted state may never drain the map
                        while (!stop.get() && error.get() == null
                                && (receiver.isAlive() || !target.chunkedMessagesMap.isEmpty())) {
                            target.removeExpireIncompleteChunkedMessages();
                        }
                    } catch (Throwable t) {
                        error.compareAndSet(null, t);
                    }
                }, "expirer-pinned");

                workers.add(receiver);
                workers.add(expirer);
                receiver.start();
                expirer.start();
                start.countDown();
                receiver.join();
                expirer.join();
            }

            if (error.get() != null) {
                throw new AssertionError(
                        "chunked-message bookkeeping race: concurrent ctx/buffer access corrupted state", error.get());
            }
            int count = target.pendingChunkedMessageCount;
            int mapSize = target.chunkedMessagesMap.size();
            Assert.assertEquals(count, mapSize, "pendingChunkedMessageCount (" + count
                    + ") drifted from chunkedMessagesMap.size() (" + mapSize + ")");
        } finally {
            // Partial buffers can be released only once no worker can touch them any more; if one is still running
            // after the bounded wait, leaking them is preferable to a use-after-free.
            if (stopWorkers(stop, workers, 10_000)) {
                releasePendingChunkedMessages(target);
            }
        }
    }

    /**
     * Asks the workers to stop and waits for them, in total at most {@code timeoutMillis}; returns whether all of them
     * have exited. An interrupt ends the wait early and is preserved for the caller.
     */
    private static boolean stopWorkers(AtomicBoolean stop, List<Thread> workers, long timeoutMillis) {
        stop.set(true);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        for (Thread worker : workers) {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMillis <= 0) {
                break;
            }
            try {
                worker.join(remainingMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return workers.stream().noneMatch(Thread::isAlive);
    }

    private void sendChunk(String uuid, int chunkId, int numChunks) {
        sendChunk(consumer, uuid, chunkId, numChunks);
    }

    private static void sendChunk(ConsumerImpl<byte[]> target, String uuid, int chunkId, int numChunks) {
        sendChunk(target, uuid, chunkId, numChunks, chunkId, new byte[] {1, 2, 3, 4});
    }

    /**
     * Delivers one chunk through {@code processMessageChunk} with an explicit entry id, so a test can redeliver a
     * chunk id under a different message id.
     */
    private void sendChunk(String uuid, int chunkId, int numChunks, long entryId) {
        sendChunk(uuid, chunkId, numChunks, entryId, new byte[] {1, 2, 3, 4});
    }

    /** Every chunk advertises a total message size of 64 bytes, so a larger payload is a malformed chunk. */
    private static final int CHUNK_TOTAL_MSG_SIZE = 64;

    private void sendChunk(String uuid, int chunkId, int numChunks, long entryId, byte[] payload) {
        sendChunk(consumer, uuid, chunkId, numChunks, entryId, payload);
    }

    private static void sendChunk(ConsumerImpl<byte[]> target, String uuid, int chunkId, int numChunks, long entryId,
                                  byte[] payload) {
        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(0).setPublishTime(System.currentTimeMillis())
                .setUuid(uuid).setChunkId(chunkId).setNumChunksFromMsg(numChunks)
                .setTotalChunkMsgSize(CHUNK_TOTAL_MSG_SIZE);
        md.setCompression(CompressionType.NONE);
        MessageIdData idData = new MessageIdData().setLedgerId(1L).setEntryId(entryId);
        MessageIdImpl msgId = new MessageIdImpl(1L, entryId, -1);
        ByteBuf chunk = Unpooled.wrappedBuffer(payload);
        target.processMessageChunk(chunk, md, msgId, idData, null);
    }

    /**
     * When a duplicated first chunk (chunkId == 0, redelivered) arrives for a uuid that already has an
     * in-progress ctx, the old ctx is replaced: removing/recycling it must be paired with decrementing
     * pendingChunkedMessageCount before the unconditional increment for the new ctx, so the counter stays
     * equal to the real number of in-progress chunked messages (chunkedMessagesMap.size()).
     */
    @Test
    public void testDuplicateFirstChunkOvercountsPendingChunkedMessageCount() throws Exception {
        // Disable the lazy expiry self-scheduling so this test doesn't need a scheduled-executor mock.
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;

        final String uuid = "uuid-dup";
        try {
            // Deliver the first chunk (chunkId == 0) twice for the SAME uuid and SAME (ledgerId, entryId): a
            // redelivered first chunk of a 2-chunk message. The message never completes, so only the ++/--
            // bookkeeping is exercised.
            for (int call = 0; call < 2; call++) {
                sendChunk(uuid, 0, 2);
            }

            int count = consumer.pendingChunkedMessageCount;
            int mapSize = consumer.chunkedMessagesMap.size();
            Assert.assertEquals(count, mapSize,
                    "a redelivered first chunk over-counted pendingChunkedMessageCount (" + count
                            + ") vs chunkedMessagesMap.size() (" + mapSize + ")");

            // Only this single uuid is ever enqueued, so the queue size equals its occurrence count. After a
            // redelivered first chunk it must be exactly 1 (stale entry removed, re-added once) — not 2 as the old
            // double-enqueue did. (GrowableArrayBlockingQueue intentionally doesn't support iteration, so assert on
            // size().)
            Assert.assertEquals(consumer.pendingChunkedMessageUuidQueue.size(), 1,
                    "uuid should appear exactly once in pendingChunkedMessageUuidQueue but queue size was "
                            + consumer.pendingChunkedMessageUuidQueue.size());
        } finally {
            // The message is never completed, so its partial buffer is still live: release it even if an assertion
            // above failed.
            releasePendingChunkedMessages();
        }
    }

    /**
     * Releases every partial chunked message still held by the consumer, for tests that intentionally leave one.
     */
    private void releasePendingChunkedMessages() {
        releasePendingChunkedMessages(consumer);
    }

    private static void releasePendingChunkedMessages(ConsumerImpl<byte[]> target) {
        for (ConsumerImpl.ChunkedMessageCtx ctx : target.chunkedMessagesMap.values()) {
            if (ctx.chunkedMsgBuffer != null) {
                ctx.chunkedMsgBuffer.release();
            }
        }
        target.chunkedMessagesMap.clear();
    }

    /**
     * A uuid whose ctx is no longer in {@code chunkedMessagesMap} but still sits at the head of
     * {@code pendingChunkedMessageUuidQueue} is a "ghost" head. Every removal path now drops the queue entry along
     * with the map entry, so this is a defensive invariant of {@code removeExpireIncompleteChunkedMessages}: it must
     * drop such null-ctx heads and keep scanning (as {@code removeOldestPendingChunkedMessage} does), because a ghost
     * that stopped the scan would leave every genuinely-expired incomplete chunk behind it uncleaned (its
     * {@code chunkedMsgBuffer} leaked and its chunks never acked), which is what happened before this invariant was
     * enforced.
     */
    @Test
    public void testExpiryDrainsPastGhostQueueEntries() throws Exception {
        // No max-pending eviction, so only the expiry path consumes the queue.
        consumerConf.setMaxPendingChunkedMessage(0);
        createConsumer(consumerConf);
        // Enable expiry but skip the lazy self-scheduling so the test doesn't need a scheduled-executor mock.
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 1L;
        consumer.expireChunkMessageTaskScheduled.set(true);

        // uuid-A: first chunk of a 3-chunk message -> in-progress. Enqueued first (queue head).
        sendChunk("uuid-A", 0, 3);
        // uuid-B: first chunk of a 2-chunk message -> in-progress, enqueued after A. Never completed.
        sendChunk("uuid-B", 0, 2);

        // Plant a ghost head by hand: take uuid-A's ctx out of the map and recycle it while leaving its uuid in
        // pendingChunkedMessageUuidQueue. (Releasing the buffer mirrors the assembled-payload release that a real
        // completion performs.)
        ConsumerImpl.ChunkedMessageCtx ctxA = consumer.chunkedMessagesMap.remove("uuid-A");
        assertThat(ctxA).isNotNull();
        if (ctxA.chunkedMsgBuffer != null) {
            ctxA.chunkedMsgBuffer.release();
        }
        ctxA.recycle();

        // Make uuid-B eligible for expiry right away.
        ConsumerImpl.ChunkedMessageCtx ctxB = consumer.chunkedMessagesMap.get("uuid-B");
        assertThat(ctxB).isNotNull();
        ctxB.receivedTime = 0;
        ByteBuf bufB = ctxB.chunkedMsgBuffer;

        consumer.removeExpireIncompleteChunkedMessages();

        // With the bug, the ghost head (uuid-A) makes expiry return before reaching the expired uuid-B.
        assertThat(consumer.chunkedMessagesMap.containsKey("uuid-B"))
                .as("expired incomplete chunked message behind a ghost queue head must be cleaned")
                .isFalse();
        assertThat(bufB.refCnt()).as("expired chunk buffer must be released").isZero();
        assertThat(consumer.pendingChunkedMessageUuidQueue)
                .as("ghost and expired entries must both be drained from the queue").isEmpty();
    }

    /**
     * The "lost first chunk" / forward-gap discard path in {@code processMessageChunk} removes an in-progress ctx from
     * {@code chunkedMessagesMap}, but must also keep the other bookkeeping in sync: decrement
     * {@code pendingChunkedMessageCount} (the ctx was counted when its first chunk created it) and drop the uuid from
     * {@code pendingChunkedMessageUuidQueue} (otherwise a ghost lingers). Without the decrement the count drifts upward
     * and prematurely triggers {@code removeOldestPendingChunkedMessage}.
     */
    @Test
    public void testForwardGapDiscardKeepsCountAndQueueConsistent() throws Exception {
        // Disable the lazy expiry self-scheduling so this test doesn't need a scheduled-executor mock.
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;

        final String uuid = "uuid-gap";
        // First chunk (chunkId 0) of a 3-chunk message -> in-progress: count=1, map={uuid}, queue=[uuid].
        sendChunk(uuid, 0, 3);
        // A chunk that skips chunkId 1 (forward gap): chunkId 2 != lastChunkedMessageId(0)+1 and > lastChunkedMessageId
        // -> hits the "lost first chunk" discard path that removes the ctx from chunkedMessagesMap.
        sendChunk(uuid, 2, 3);

        int count = consumer.pendingChunkedMessageCount;
        int mapSize = consumer.chunkedMessagesMap.size();
        Assert.assertEquals(count, mapSize,
                "forward-gap discard over-counted pendingChunkedMessageCount (" + count
                        + ") vs chunkedMessagesMap.size() (" + mapSize + ")");

        Assert.assertEquals(consumer.pendingChunkedMessageUuidQueue.size(), mapSize,
                "discarded uuid must be removed from pendingChunkedMessageUuidQueue (no ghost), queue size was "
                        + consumer.pendingChunkedMessageUuidQueue.size());
    }

    @Test(invocationTimeOut = 1000)
    public void testNotifyPendingReceivedCallback_EmptyQueueNotThrowsException() {
        consumer.notifyPendingReceivedCallback(null, null);
    }

    @Test(invocationTimeOut = 500)
    public void testCorrectBackoffConfiguration() {
        final Backoff backoff = consumer.getConnectionHandler().backoff;
        ClientConfigurationData clientConfigurationData = new ClientConfigurationData();
        Assert.assertEquals(backoff.getMax().toMillis(),
                TimeUnit.NANOSECONDS.toMillis(clientConfigurationData.getMaxBackoffIntervalNanos()));
        Assert.assertEquals(backoff.getInitial().toMillis(),
                TimeUnit.NANOSECONDS.toMillis(clientConfigurationData.getInitialBackoffIntervalNanos()));
    }

    @Test(invocationTimeOut = 1000)
    public void testNotifyPendingReceivedCallback_CompleteWithException() {
        CompletableFuture<Message<byte[]>> receiveFuture = new CompletableFuture<>();
        consumer.pendingReceives.add(receiveFuture);
        Exception exception = new PulsarClientException.InvalidMessageException("some random exception");
        consumer.notifyPendingReceivedCallback(null, exception);

        try {
            receiveFuture.join();
        } catch (CompletionException e) {
            // Completion exception must be the same we provided at calling time
            Assert.assertEquals(e.getCause(), exception);
        }

        Assert.assertTrue(receiveFuture.isCompletedExceptionally());
    }

    @Test(invocationTimeOut = 1000)
    public void testNotifyPendingReceivedCallback_CompleteWithExceptionWhenMessageIsNull() {
        CompletableFuture<Message<byte[]>> receiveFuture = new CompletableFuture<>();
        consumer.pendingReceives.add(receiveFuture);
        consumer.notifyPendingReceivedCallback(null, null);

        try {
            receiveFuture.join();
        } catch (CompletionException e) {
            Assert.assertEquals("received message can't be null", e.getCause().getMessage());
        }

        Assert.assertTrue(receiveFuture.isCompletedExceptionally());
    }

    @Test(invocationTimeOut = 1000)
    @SuppressWarnings("unchecked")
    public void testNotifyPendingReceivedCallback_InterceptorsWorksWithPrefetchDisabled() {
        CompletableFuture<Message<byte[]>> receiveFuture = new CompletableFuture<>();
        @SuppressWarnings("rawtypes")
        MessageImpl message = mock(MessageImpl.class);
        ConsumerImpl<byte[]> spy = spy(consumer);

        consumer.pendingReceives.add(receiveFuture);
        consumerConf.setReceiverQueueSize(0);
        doReturn(message).when(spy).beforeConsume(any());
        spy.notifyPendingReceivedCallback(message, null);
        Message<byte[]> receivedMessage = receiveFuture.join();

        verify(spy, times(1)).beforeConsume(message);
        Assert.assertTrue(receiveFuture.isDone());
        Assert.assertFalse(receiveFuture.isCompletedExceptionally());
        Assert.assertEquals(receivedMessage, message);
    }

    @Test(invocationTimeOut = 1000)
    @SuppressWarnings("unchecked")
    public void testNotifyPendingReceivedCallback_WorkNormally() {
        CompletableFuture<Message<byte[]>> receiveFuture = new CompletableFuture<>();
        @SuppressWarnings("rawtypes")
        MessageImpl message = mock(MessageImpl.class);
        ConsumerImpl<byte[]> spy = spy(consumer);

        consumer.pendingReceives.add(receiveFuture);
        doReturn(message).when(spy).beforeConsume(any());
        doNothing().when(spy).messageProcessed(message);
        spy.notifyPendingReceivedCallback(message, null);
        Message<byte[]> receivedMessage = receiveFuture.join();

        verify(spy, times(1)).beforeConsume(message);
        verify(spy, times(1)).messageProcessed(message);
        Assert.assertTrue(receiveFuture.isDone());
        Assert.assertFalse(receiveFuture.isCompletedExceptionally());
        Assert.assertEquals(receivedMessage, message);
    }

    @Test
    public void testReceiveAsyncCanBeCancelled() {
        // given
        CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
        Awaitility.await().untilAsserted(() -> Assert.assertTrue(consumer.hasNextPendingReceive()));
        // when
        future.cancel(true);
        // then
        Assert.assertTrue(consumer.pendingReceives.isEmpty());
    }

    @Test
    public void testBatchReceiveAsyncCanBeCancelled() {
        // given
        CompletableFuture<Messages<byte[]>> future = consumer.batchReceiveAsync();
        Awaitility.await().untilAsserted(() -> Assert.assertTrue(consumer.hasPendingBatchReceive()));
        // when
        future.cancel(true);
        // then
        Assert.assertFalse(consumer.hasPendingBatchReceive());
    }

    @Test(timeOut = 30000)
    public void testUnsubscribeFailsPendingReceive() throws Exception {
        // given a receive future pending on the ready consumer
        CompletableFuture<Message<byte[]>> pending = consumer.receiveAsync();
        Awaitility.await().untilAsserted(() -> assertThat(consumer.hasNextPendingReceive()).isTrue());

        // and a connection whose UNSUBSCRIBE reply we control
        ClientCnx cnx = mock(ClientCnx.class);
        CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return unsubscribeResponse;
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(cnx);

        // when the broker accepts the unsubscribe
        CompletableFuture<Void> unsubscribe = consumer.unsubscribeAsync(false);
        assertThat(unsubscribe).isNotDone();
        unsubscribeResponse.complete(null);
        unsubscribe.get(5, TimeUnit.SECONDS);
        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);

        // then the pending receive future must be failed with AlreadyClosedException, as the close paths do
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(pending)
                .as("pending receive future must be failed when unsubscribe completes").isDone());
        assertThatThrownBy(pending::join)
                .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @DataProvider
    public static Object[][] unsubscribeAccepted() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "unsubscribeAccepted", timeOut = 30000)
    public void testCloseWaitsForUnsubscribeInFlight(boolean accepted) throws Exception {
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        // Hold the broker's answer to the unsubscribe, and record the requests
        CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
        List<BaseCommand.Type> requests = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            ByteBuf request = invocation.getArgument(0);
            BaseCommand.Type type = commandType(request);
            request.release();
            requests.add(type);
            return type == BaseCommand.Type.UNSUBSCRIBE
                    ? unsubscribeResponse : CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());
        // A failed unsubscribe returns this permit to the broker if the consumer stays open
        consumer.increaseAvailablePermits(1);

        CompletableFuture<Void> unsubscribe = consumer.unsubscribeAsync(false);
        CompletableFuture<Void> close = consumer.closeAsync();
        CompletableFuture<Void> secondClose = consumer.closeAsync();
        consumer.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(close).as("close before the broker's answer").isNotDone();
        assertThat(secondClose).as("second close before the broker's answer").isNotDone();

        if (accepted) {
            unsubscribeResponse.complete(null);
            unsubscribe.get(5, TimeUnit.SECONDS);
        } else {
            unsubscribeResponse.completeExceptionally(
                    new PulsarClientException.BrokerMetadataException("Unsubscribe rejected"));
            assertThatThrownBy(() -> unsubscribe.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.BrokerMetadataException.class);
        }

        close.get(5, TimeUnit.SECONDS);
        secondClose.get(5, TimeUnit.SECONDS);
        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
        if (accepted) {
            assertThat(requests).containsExactly(BaseCommand.Type.UNSUBSCRIBE);
        } else {
            assertThat(requests).containsExactly(BaseCommand.Type.UNSUBSCRIBE, BaseCommand.Type.CLOSE_CONSUMER);
        }
        // No permits for a consumer that is being closed
        verify(cnx.ctx(), never()).writeAndFlush(any(), any());
    }

    @Test(timeOut = 30000)
    public void testCloseRunsBeforeCallbackThatRetriesFailedUnsubscribe() throws Exception {
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
        List<BaseCommand.Type> requests = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            ByteBuf request = invocation.getArgument(0);
            BaseCommand.Type type = commandType(request);
            request.release();
            requests.add(type);
            return requests.size() == 1 ? unsubscribeResponse
                    // The broker doesn't answer a second unsubscribe
                    : type == BaseCommand.Type.UNSUBSCRIBE ? new CompletableFuture<>()
                    : CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());

        CompletableFuture<Void> retry = consumer.unsubscribeAsync(false)
                .exceptionallyCompose(ex -> consumer.unsubscribeAsync(false));
        CompletableFuture<Void> close = consumer.closeAsync();
        unsubscribeResponse.completeExceptionally(
                new PulsarClientException.BrokerMetadataException("Unsubscribe rejected"));

        close.get(5, TimeUnit.SECONDS);
        assertThat(requests).containsExactly(BaseCommand.Type.UNSUBSCRIBE, BaseCommand.Type.CLOSE_CONSUMER);
        assertThatThrownBy(() -> retry.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @Test(timeOut = 30000)
    public void testBlockingCloseInCallbackOfUnsubscribe() throws Exception {
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return unsubscribeResponse;
        }).when(cnx).sendRequestWithId(any(), anyLong());
        // Without this executor, the callback always runs on the thread that handles the broker's answer
        internalExecutor.shutdown();

        CompletableFuture<Void> closed = consumer.unsubscribeAsync(false)
                .thenRun(() -> consumer.closeAsync().join());
        runInDaemonThread("answer", () -> unsubscribeResponse.complete(null)).get(5, TimeUnit.SECONDS);

        closed.get(5, TimeUnit.SECONDS);
        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
    }

    @Test
    public void testClose() {
        Exception checkException = null;
        try {
            if (consumer != null) {
                consumer.negativeAcknowledge(new MessageIdImpl(0, 0, -1));
                consumer.close();
            }
        } catch (Exception e) {
            checkException = e;
        }
        Assert.assertNull(checkException);
    }

    /**
     * Closing the consumer while another thread is blocked in {@code receive()} must not leave the interrupt flag set
     * on that thread. The queue termination that wakes the blocked taker is not a real interrupt, so {@code receive()}
     * must fail with a {@link PulsarClientException} while the thread's interrupt flag stays clear; otherwise the next
     * interruptible blocking call on that thread (Thread.sleep, BlockingQueue.take, Future.get, ...) fails at once.
     *
     * @see <a href="https://github.com/apache/pulsar/issues/27962">pulsar#27962</a>
     */
    @Test(timeOut = 30000)
    public void testCloseDoesNotLeaveInterruptFlagOnThreadBlockedInReceive() throws Exception {
        final ConsumerImpl<byte[]> target = consumer;
        final AtomicReference<Throwable> receiveError = new AtomicReference<>();
        final AtomicBoolean interruptFlagAfterReceive = new AtomicBoolean(false);

        Thread receiver = new Thread(() -> {
            try {
                target.receive();
            } catch (Throwable t) {
                receiveError.set(t);
                interruptFlagAfterReceive.set(Thread.currentThread().isInterrupted());
            }
        }, "receive-thread");
        receiver.start();
        // Wait until the thread is really blocked in the queue's take(), before closing the consumer.
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(() -> receiver.getState() == Thread.State.WAITING);

        // Close from this thread while the receiver is blocked.
        consumer.close();

        receiver.join(10_000);
        assertThat(receiver.isAlive()).isFalse();

        // receive() must fail with a PulsarClientException ...
        assertThat(receiveError.get()).isInstanceOf(PulsarClientException.class);
        // ... and the blocked thread must not be left with the interrupt flag set.
        assertThat(interruptFlagAfterReceive.get())
                .as("interrupt flag must stay clear after close() woke up a blocked receive()")
                .isFalse();
    }

    @Test
    public void testUnrecoverableErrorKeepsConsumerClosed() throws Exception {
        consumer.subscribeFuture().complete(consumer);
        consumer.closeWhenReceivedUnrecoverableError(new PulsarClientException.TopicDoesNotExistException(topic), null);

        // Observe the state after the close completion callback has run on the consumer executor.
        assertThat(internalExecutor.submit(consumer::getState).get(5, TimeUnit.SECONDS))
                .isEqualTo(HandlerState.State.Closed);
        assertThatThrownBy(() -> consumer.receiveAsync().join())
                .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @Test
    public void testConnectionOpenedAfterConsumerCloseReleasesConnection() {
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(consumer.client.getCnxPool()).thenReturn(connectionPool);
        ClientCnx clientCnx = mock(ClientCnx.class);

        consumer.setState(HandlerState.State.Closed);
        consumer.connectionOpened(clientCnx).join();

        verify(connectionPool).releaseConnection(clientCnx);
    }

    /**
     * Acks that another thread has handed to the connection's event loop can still wait in its queue when the consumer
     * subscribes again after a seek, or closes, on that event loop.
     */
    @Test
    public void testSubscribeAndCloseOnEventLoopFollowQueuedAcks() {
        ConsumerImpl<byte[]> subscriber = ConsumerImpl.newConsumerImpl(consumer.client,
                "persistent://tenant/ns1/my-topic", consumerConf, executorProvider, -1, false,
                new CompletableFuture<>(), null, Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        ChannelHandlerContext ctx = cnx.ctx();
        EventExecutor eventLoop = mock(EventExecutor.class);
        Queue<Runnable> queue = new ArrayDeque<>();
        List<String> written = new ArrayList<>();
        doReturn(eventLoop).when(ctx).executor();
        doReturn(true).when(eventLoop).inEventLoop();
        doAnswer(invocation -> queue.add(invocation.getArgument(0))).when(eventLoop).execute(any());
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            written.add("request");
            return CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());

        for (Supplier<CompletableFuture<Void>> action : List.<Supplier<CompletableFuture<Void>>>of(
                () -> subscriber.connectionOpened(cnx), subscriber::closeAsync)) {
            queue.add(() -> written.add("acks"));
            CompletableFuture<Void> result = action.get();
            while (!queue.isEmpty()) {
                queue.remove().run();
            }
            assertThat(written).containsExactly("acks", "request");
            assertThat(result).succeedsWithin(10, TimeUnit.SECONDS);
            written.clear();
        }
    }

    @Test
    public void testCloseCompletesWhenItsRequestThrowsOnEventLoop() {
        ConsumerImpl<byte[]> subscriber = ConsumerImpl.newConsumerImpl(consumer.client,
                "persistent://tenant/ns1/my-topic", consumerConf, executorProvider, -1, false,
                new CompletableFuture<>(), null, Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        subscriber.connectionOpened(cnx).join();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            throw new IllegalStateException("can't be sent");
        }).when(cnx).sendRequestWithId(any(), anyLong());

        assertThat(subscriber.closeAsync()).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(subscriber.getState()).isEqualTo(HandlerState.State.Closed);
    }

    /**
     * The broker can close the consumer while a subscribe attempt is pending, and the consumer then subscribes again
     * on the same pooled connection. When the superseded attempt times out, the consumer must stay registered on the
     * connection, and must neither close its consumer on the broker nor reconnect.
     */
    @Test
    public void testSupersededSubscribeAttemptOnSameConnectionIsIgnored() {
        ConsumerImpl<byte[]> subscriber = ConsumerImpl.newConsumerImpl(consumer.client,
                "persistent://tenant/ns1/my-topic", consumerConf, executorProvider, -1, false,
                new CompletableFuture<>(), null, Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        AtomicInteger requests = new AtomicInteger();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return requests.getAndIncrement() == 0 ? firstSubscribe : CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());
        doCallRealMethod().when(cnx).handleCloseConsumer(any());

        CompletableFuture<Void> firstAttempt = subscriber.connectionOpened(cnx);
        assertConsumerRegistered(cnx, subscriber);
        cnx.handleCloseConsumer(new CommandCloseConsumer().setConsumerId(subscriber.consumerId));
        subscriber.connectionOpened(cnx).join();
        assertThat(subscriber.isConnected()).isTrue();

        firstSubscribe.completeExceptionally(new PulsarClientException.TimeoutException("subscribe timed out"));

        assertThat(firstAttempt).as("a failed attempt makes the connection handler reconnect")
                .isNotCompletedExceptionally();
        verify(cnx, never()).removeConsumer(anyLong());
        assertConsumerRegistered(cnx, subscriber);
        // Only the two subscribes: no close consumer request
        verify(cnx, times(2)).sendRequestWithId(any(), anyLong());
        assertThat(subscriber.isConnected()).isTrue();
    }

    /**
     * A subscribe timeout is handled on another thread than the connection's, so the broker can close the consumer
     * and a newer attempt can subscribe again on the same connection while the timeout is being handled. The
     * timeout's side effects must all happen before the newer attempt subscribes.
     */
    @Test(timeOut = 30000)
    public void testSubscribeTimeoutIsHandledBeforeNewerAttempt() throws Exception {
        ConsumerImpl<byte[]> subscriber = ConsumerImpl.newConsumerImpl(consumer.client, PERSISTENT_TOPIC,
                consumerConf, executorProvider, -1, false, new CompletableFuture<>(), null, Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        List<BaseCommand.Type> requests = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            ByteBuf cmd = invocation.getArgument(0);
            requests.add(commandType(cmd));
            cmd.release();
            return requests.size() == 1 ? firstSubscribe : CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());
        CountDownLatch timeoutPaused = new CountDownLatch(1);
        CountDownLatch resumeTimeout = new CountDownLatch(1);
        doAnswer(invocation -> {
            timeoutPaused.countDown();
            resumeTimeout.await();
            return invocation.callRealMethod();
        }).when(cnx).removeConsumer(anyLong());

        subscriber.connectionOpened(cnx);
        Thread timeout = new Thread(() -> firstSubscribe.completeExceptionally(
                new PulsarClientException.TimeoutException("subscribe timed out")));
        timeout.start();
        assertThat(timeoutPaused.await(10, TimeUnit.SECONDS)).isTrue();
        // While the timeout is being handled, the broker closes the consumer, and a newer attempt starts
        subscriber.connectionClosed(cnx, Optional.of(0L), Optional.empty());
        Thread newerAttempt = new Thread(() -> subscriber.connectionOpened(cnx).join());
        newerAttempt.start();
        Awaitility.await().until(() -> newerAttempt.getState() == Thread.State.BLOCKED || requests.size() > 1);
        resumeTimeout.countDown();
        timeout.join();
        newerAttempt.join();

        assertThat(requests).containsExactly(BaseCommand.Type.SUBSCRIBE, BaseCommand.Type.CLOSE_CONSUMER,
                BaseCommand.Type.SUBSCRIBE);
        assertThat(cnx.consumers.size()).as("only the newer attempt's registration").isOne();
        assertConsumerRegistered(cnx, subscriber);
        assertThat(subscriber.isConnected()).isTrue();
    }

    @Test
    public void testReconnectSendsPendingAcksBeforeFlowPermits() {
        // The acks grouped before the reconnection must reach the broker before the permits. The broker dispatches
        // as soon as it has permits, and the flush empties the pending acks that the duplicate check uses, so the
        // messages it would redeliver before the acks arrive would reach the application again.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);

        assertThat(reconnectWithPendingAck()).containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.FLOW);
    }

    @Test
    public void testReconnectSendsPendingAcksWhileSeekWaitsForConnection() {
        // A seek that has not been sent can still fail, and the consumer then continues at its previous position. The
        // acks grouped before the reconnection must not be dropped, or the broker redelivers the acked messages.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        when(consumer.getClient().getScheduledExecutorProvider().getExecutor())
                .thenReturn(mock(ScheduledExecutorService.class));
        CompletableFuture<Void> seek = consumer.seekAsync(new MessageIdImpl(9, 3, -1));

        assertThat(reconnectWithPendingAck()).containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.FLOW);
        assertThat(seek).isNotDone();
    }

    @Test
    public void testZeroQueueReconnectSendsPendingAcksBeforeFlowPermits() {
        // A zero-queue consumer sends the permit for a pending receive while it switches to Ready: the acks must
        // go out before that permit too.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        consumerConf.setReceiverQueueSize(0);
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        consumer.pendingReceives.add(new CompletableFuture<>());

        assertThat(reconnectWithPendingAck()).containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.FLOW);
    }

    @Test
    public void testReconnectFlushDoesNotWaitForListAckInterceptors() throws Exception {
        // With ack receipts, recording a list ack takes the tracker's receipt lock, and the reconnection flushes the
        // acks under the consumer's lock. The interceptors must run outside the receipt lock: one that takes the
        // consumer's lock, here by asking for redelivery, would otherwise deadlock with the flush.
        CountDownLatch interceptorEntered = new CountDownLatch(1);
        CountDownLatch interceptorRelease = new CountDownLatch(1);
        ConsumerInterceptor<byte[]> interceptor = mock();
        doAnswer(invocation -> {
            interceptorEntered.countDown();
            interceptorRelease.await();
            invocation.<Consumer<byte[]>>getArgument(0).redeliverUnacknowledgedMessages();
            return null;
        }).when(interceptor).onAcknowledge(any(), any(), any());
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        consumerConf.setAckReceiptEnabled(true);
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        // Reconnecting, with the subscribe in flight on the new connection.
        consumer.setState(HandlerState.State.Connecting);
        consumer.setClientCnx(cnx);

        CompletableFuture<Void> acknowledged = runInDaemonThread("list-ack",
                () -> consumer.acknowledgeAsync(List.of(new MessageIdImpl(1, 1, -1))));
        assertThat(interceptorEntered.await(10, TimeUnit.SECONDS)).isTrue();
        try {
            // The subscription completes while the interceptor runs: the flush must not wait for it.
            assertThat(runInDaemonThread("reconnect", () -> consumer.connectionOpened(cnx).join()))
                    .succeedsWithin(10, TimeUnit.SECONDS);
        } finally {
            interceptorRelease.countDown();
        }
        // The interceptor then takes the consumer's lock to redeliver, and the acknowledgment completes.
        assertThat(acknowledged).succeedsWithin(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public static Object[][] receipts() {
        return new Object[][]{{false}, {true}};
    }

    /** Writing the acks can run callbacks of the application, for example those of other writes that fail with it. */
    @Test(dataProvider = "receipts", timeOut = 60000)
    public void testCallbackInWriteOfAcksDuringClose(boolean receipts) {
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAcknowledgementsGroupTimeMicros(TimeUnit.HOURS.toMicros(1));
        consumerConf.setAckReceiptEnabled(receipts);
        createConsumer(consumerConf, PERSISTENT_TOPIC);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.acknowledgeAsync(new MessageIdImpl(1, 1, -1));

        AtomicReference<CompletableFuture<Void>> closed = new AtomicReference<>();
        AtomicReference<Thread> closeThread = new AtomicReference<>();
        Runnable callback = () -> {
            closed.set(runInDaemonThread("close", () -> {
                closeThread.set(Thread.currentThread());
                consumer.closeAsync();
            }));
            // The close has got as far as it can during the write
            Awaitility.await().until(() -> closed.get().isDone() || (closeThread.get() != null
                    && EnumSet.of(Thread.State.WAITING, Thread.State.BLOCKED).contains(closeThread.get().getState())));
            // Takes the lock of the consumer
            consumer.resume();
        };
        ChannelHandlerContext ctx = cnx.ctx();
        ChannelFuture written = mock(ChannelFuture.class);
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            callback.run();
            return written;
        }).when(ctx).write(any());
        doAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            callback.run();
            return null;
        }).when(cnx).newAckForReceiptWithFuture(any(), anyLong(), any());

        assertThat(runInDaemonThread("flush", () -> consumer.getAcknowledgmentsGroupingTracker().flush()))
                .succeedsWithin(20, TimeUnit.SECONDS);
        assertThat(closed.get()).succeedsWithin(20, TimeUnit.SECONDS);
    }

    // Acks a message with the grouping delay pending, then reconnects the consumer on a mocked connection and
    // returns the types of the commands it writes there.
    private List<BaseCommand.Type> reconnectWithPendingAck() {
        consumer.acknowledgeAsync(new MessageIdImpl(1, 1, -1)).join();

        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        ChannelHandlerContext ctx = cnx.ctx();
        List<BaseCommand.Type> written = new ArrayList<>();
        ChannelHandlerContext recordingCtx = mock(ChannelHandlerContext.class);
        doReturn(ImmediateEventExecutor.INSTANCE).when(recordingCtx).executor();
        doAnswer(invocation -> {
            written.add(commandType(invocation.getArgument(0)));
            return ctx.write(invocation.getArgument(0));
        }).when(recordingCtx).write(any());
        doAnswer(invocation -> {
            written.add(commandType(invocation.getArgument(0)));
            return ctx.writeAndFlush(invocation.getArgument(0));
        }).when(recordingCtx).writeAndFlush(any());
        doAnswer(invocation -> {
            written.add(commandType(invocation.getArgument(0)));
            return ctx.writeAndFlush(invocation.getArgument(0), invocation.getArgument(1));
        }).when(recordingCtx).writeAndFlush(any(), any());
        doReturn(recordingCtx).when(cnx).ctx();

        consumer.setState(HandlerState.State.Connecting);
        consumer.connectionOpened(cnx).join();
        return written;
    }

    // A daemon thread, so that a test failing on a deadlock doesn't keep the JVM running.
    private static CompletableFuture<Void> runInDaemonThread(String name, Runnable task) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                task.run();
                done.complete(null);
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
        return done;
    }

    private static BaseCommand.Type commandType(ByteBuf frame) {
        return parseCommand(frame).getType();
    }

    private static BaseCommand parseCommand(ByteBuf frame) {
        ByteBuf view = frame.duplicate();
        view.skipBytes(4); // total frame size
        int commandSize = view.readInt();
        BaseCommand command = new BaseCommand();
        command.parseFrom(view, commandSize);
        return command;
    }

    @DataProvider
    public static Object[][] subscriptionModes() {
        return new Object[][]{{SubscriptionMode.Durable}, {SubscriptionMode.NonDurable}};
    }

    @Test(dataProvider = "subscriptionModes")
    public void testClearReceiverQueueDiscardsQueuedMessages(SubscriptionMode subscriptionMode) {
        // On reconnection, clearReceiverQueue() used to return early for Durable subscriptions without releasing
        // the drained messages.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setSubscriptionMode(subscriptionMode);
        // a Durable subscription on a non-persistent topic is turned into a NonDurable one
        createConsumer(consumerConf, "persistent://tenant/ns1/my-topic");
        List<MessageImpl<byte[]>> messages = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            MessageImpl<byte[]> message = mockIncomingMessage(i);
            messages.add(message);
            consumer.enqueueMessageAndCheckBatchReceive(message);
        }
        assertThat(consumer.getIncomingMessageSize()).isEqualTo(300);

        consumer.clearReceiverQueue(true);

        assertThat(consumer.getTotalIncomingMessages()).isZero();
        assertThat(consumer.getIncomingMessageSize()).isZero();
        for (MessageImpl<byte[]> message : messages) {
            verify(message).release();
        }
    }

    @Test
    public void testCloseNotConnectedConsumerClosesInterceptorsOnce() throws Exception {
        ConsumerInterceptor<byte[]> interceptor = mock();
        createConsumer(new ConsumerConfigurationData<>(), topic, interceptor);

        consumer.closeAsync().get(5, TimeUnit.SECONDS);
        consumer.closeAsync().get(5, TimeUnit.SECONDS);

        verify(interceptor).close();
    }

    /**
     * When the connection fails with a non-retriable error while the subscribe future is still pending, the consumer
     * moves to State.Failed and is abandoned without ever being handed to the application, so the application can
     * never close it. The interceptors must be closed on this path, as they are on the close paths.
     */
    @Test
    public void testConnectionFailedWithNonRetriableErrorClosesInterceptors() {
        ConsumerInterceptor<byte[]> interceptor = mock();
        createConsumer(new ConsumerConfigurationData<>(), topic, interceptor);

        consumer.connectionFailed(new PulsarClientException.NotAllowedException("subscription not allowed"));

        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Failed);
        assertThat(consumer.subscribeFuture()).isCompletedExceptionally();
        verify(interceptor).close();
    }

    /**
     * When the broker rejects the subscribe request with a non-retriable error, the consumer moves to State.Failed
     * and is abandoned without being handed to the application, so the interceptors must be closed.
     */
    @Test
    public void testSubscribeRejectedByBrokerClosesInterceptors() {
        ConsumerInterceptor<byte[]> interceptor = mock();
        ConsumerImpl<byte[]> subscriber = ConsumerImpl.newConsumerImpl(consumer.client,
                "persistent://tenant/ns1/my-topic", consumerConf, executorProvider, -1, false,
                new CompletableFuture<>(), null, Schema.BYTES,
                new ConsumerInterceptors<>(Collections.singletonList(interceptor)), true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.failedFuture(new PulsarClientException.NotAllowedException("not allowed"));
        }).when(cnx).sendRequestWithId(any(), anyLong());

        subscriber.connectionOpened(cnx).join();

        assertThat(subscriber.getState()).isEqualTo(HandlerState.State.Failed);
        assertThat(subscriber.subscribeFuture()).isCompletedExceptionally();
        verify(interceptor).close();
    }

    @Test
    public void testUnsubscribeThenCloseClosesConsumerInterceptors() throws Exception {
        ConsumerInterceptor<byte[]> interceptor = mock();
        createConsumer(new ConsumerConfigurationData<>(), topic, interceptor, Schema.BYTES);

        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.connectionOpened(cnx).get(5, TimeUnit.SECONDS);
        assertThat(consumer.isConnected()).isTrue();

        consumer.unsubscribeAsync().get(5, TimeUnit.SECONDS);
        // unsubscribe() leaves the consumer Closed, and the already-Closed branch of closeAsync() must
        // still close the interceptors, otherwise the interceptor resources leak after an unsubscribe.
        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);

        consumer.closeAsync().get(5, TimeUnit.SECONDS);

        verify(interceptor).close();
    }

    @Test
    public void testCloseRetainsSharedSchema() throws Exception {
        Schema<byte[]> schema = mock();
        when(schema.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerInterceptor<byte[]> interceptor = mock();
        createConsumer(new ConsumerConfigurationData<>(), topic, interceptor, schema);

        consumer.closeAsync(false).get(5, TimeUnit.SECONDS);

        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
        verify(interceptor).close();
        verify(schema, never()).closeAsync();

        consumer.closeAsync().get(5, TimeUnit.SECONDS);
        verify(schema).closeAsync();
        verify(interceptor).close();
    }

    @Test
    public void testMessageEnqueuedAfterCloseIsDiscarded() {
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAutoScaledReceiverQueueSizeEnabled(true);
        createConsumer(consumerConf);
        MemoryLimitController memoryLimitController = new MemoryLimitController(Long.MAX_VALUE);
        when(consumer.client.getMemoryLimitController()).thenReturn(memoryLimitController);
        // not connected, so the consumer is closed and its incoming queue terminated synchronously
        consumer.closeAsync();

        MessageImpl<byte[]> message = mockIncomingMessage(0);
        consumer.enqueueMessageAndCheckBatchReceive(message);

        verify(message).release();
        assertThat(consumer.getTotalIncomingMessages()).isZero();
        assertThat(consumer.getIncomingMessageSize()).isZero();
        assertThat(memoryLimitController.currentUsage()).isZero();
    }

    @Test(timeOut = 30000)
    public void testClearIncomingMessagesConcurrentWithEnqueueAndReceive() throws Exception {
        // Shared and Key_Shared subscriptions use a no-op incomingQueueLock, so clearIncomingMessages() (called by
        // redeliverUnacknowledgedMessages()) runs concurrently with messages being enqueued by the IO thread and
        // received by the application. Every message must be released exactly once and the incoming message size
        // and the memory limit usage must go back to zero.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setSubscriptionType(SubscriptionType.Shared);
        consumerConf.setAutoScaledReceiverQueueSizeEnabled(true);
        createConsumer(consumerConf);
        ConsumerImpl<byte[]> consumer = this.consumer;
        MemoryLimitController memoryLimitController = new MemoryLimitController(Long.MAX_VALUE);
        when(consumer.client.getMemoryLimitController()).thenReturn(memoryLimitController);

        int numMessages = 20000;
        AtomicIntegerArray releaseCounts = new AtomicIntegerArray(numMessages);
        List<MessageImpl<byte[]>> messages = new ArrayList<>(numMessages);
        for (int i = 0; i < numMessages; i++) {
            int index = i;
            MessageImpl<byte[]> message = mock(withSettings().stubOnly());
            when(message.size()).thenReturn(100);
            doAnswer(invocation -> releaseCounts.incrementAndGet(index)).when(message).release();
            messages.add(message);
        }

        AtomicBoolean enqueueDone = new AtomicBoolean();
        AtomicInteger discardedCount = new AtomicInteger();
        CyclicBarrier startBarrier = new CyclicBarrier(3);
        Thread enqueueThread = new Thread(() -> {
            try {
                startBarrier.await();
                messages.forEach(consumer::enqueueMessageAndCheckBatchReceive);
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                enqueueDone.set(true);
            }
        });
        Thread receiveThread = new Thread(() -> {
            try {
                startBarrier.await();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            while (!enqueueDone.get()) {
                Message<byte[]> message = consumer.incomingMessages.poll();
                if (message != null) {
                    // what messageProcessed() and the application do for a received message
                    consumer.discardIncomingMessage(message);
                    discardedCount.incrementAndGet();
                }
            }
        });
        enqueueThread.start();
        receiveThread.start();
        try {
            startBarrier.await(10, TimeUnit.SECONDS);
            while (!enqueueDone.get()) {
                discardedCount.addAndGet(consumer.clearIncomingMessages());
            }
        } finally {
            enqueueDone.set(true);
            enqueueThread.join();
            receiveThread.join();
        }
        discardedCount.addAndGet(consumer.clearIncomingMessages());

        // the returned counts are used for the permits sent back to the broker
        assertThat(discardedCount.get()).isEqualTo(numMessages);
        for (int i = 0; i < numMessages; i++) {
            assertThat(releaseCounts.get(i)).as("release count of message %d", i).isEqualTo(1);
        }
        assertThat(consumer.getIncomingMessageSize()).isZero();
        assertThat(memoryLimitController.currentUsage()).isZero();
    }

    @DataProvider
    public Object[][] adjustedBatchReceiveTimeouts() {
        return new Object[][] {
                {0, 25, TimeUnit.DAYS, 2_160_000_000L},
                {20, 25, TimeUnit.DAYS, 2_160_000_000L},
                {0, 1, TimeUnit.MICROSECONDS, 1L},
                {20, 1, TimeUnit.MICROSECONDS, 1L}
        };
    }

    @Test(dataProvider = "adjustedBatchReceiveTimeouts")
    public void testBatchReceiveTimeoutAfterPolicyAdjustment(int maxNumMessages, int timeout, TimeUnit timeoutUnit,
                                                             long expectedTimeoutMs) {
        consumerConf.setReceiverQueueSize(10);
        consumerConf.setBatchReceivePolicy(BatchReceivePolicy.builder()
                .maxNumMessages(maxNumMessages).timeout(timeout, timeoutUnit).build());
        createConsumer(consumerConf);

        assertThat(consumer.batchReceivePolicy.getTimeoutMs()).isEqualTo(expectedTimeoutMs);
    }

    @Test(timeOut = 30000)
    public void testBatchReceiveChecksAndDequeuesMessageAtomically() throws Exception {
        // A batch receive checks whether the message at the head of the queue fits in the batch before dequeuing
        // it. A concurrent clear of the queue (for example on reconnection) must not dequeue and release that
        // message in between: the size of a released pooled message can't be read, since its payload is gone.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setBatchReceivePolicy(BatchReceivePolicy.builder()
                .maxNumMessages(10).maxNumBytes(1024 * 1024).timeout(1, TimeUnit.SECONDS).build());
        createConsumer(consumerConf);
        ConsumerImpl<byte[]> consumer = this.consumer;
        MessageImpl<byte[]> first = mockIncomingMessage(0);
        MessageImpl<byte[]> second = mockIncomingMessage(1);
        consumer.enqueueMessageAndCheckBatchReceive(first);
        consumer.enqueueMessageAndCheckBatchReceive(second);

        AtomicBoolean secondReleased = new AtomicBoolean();
        doAnswer(invocation -> {
            secondReleased.set(true);
            return null;
        }).when(second).release();
        AtomicInteger clearedCount = new AtomicInteger();
        Thread clearThread = new Thread(() -> clearedCount.set(consumer.clearIncomingMessages()));
        AtomicBoolean clearStarted = new AtomicBoolean();
        // the first size check of the second message clears the queue concurrently
        when(second.size()).thenAnswer(invocation -> {
            if (clearStarted.compareAndSet(false, true)) {
                clearThread.start();
                // the clear can't dequeue the message while the batch receive checks it
                clearThread.join(500);
            }
            if (secondReleased.get()) {
                throw new NullPointerException("payload of a released message");
            }
            return 100;
        });

        CompletableFuture<Messages<byte[]>> future = new CompletableFuture<>();
        consumer.notifyPendingBatchReceivedCallBack(future);
        clearThread.join();

        assertThat(clearStarted).isTrue();
        assertThat(future).isCompleted();
        assertThat(future.join()).containsExactly(first, second);
        assertThat(clearedCount.get()).isZero();
        assertThat(secondReleased).isFalse();
        assertThat(consumer.getIncomingMessageSize()).isZero();
    }

    @SuppressWarnings("unchecked")
    private static MessageImpl<byte[]> mockIncomingMessage(long entryId) {
        MessageImpl<byte[]> message = mock(MessageImpl.class);
        when(message.size()).thenReturn(100);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(1, entryId, -1));
        return message;
    }

    @Test
    public void testConsumerCreatedWhilePaused() throws InterruptedException {
        PulsarClientImpl client = ClientTestFixtures.createPulsarClientMock(executorProvider, internalExecutor);
        ClientConfigurationData clientConf = client.getConfiguration();
        clientConf.setOperationTimeoutMs(100);
        clientConf.setStatsIntervalSeconds(0);
        String topic = "non-persistent://tenant/ns1/my-topic";

        consumerConf.setStartPaused(true);

        consumer = ConsumerImpl.newConsumerImpl(client, topic, consumerConf,
                executorProvider, -1, false, new CompletableFuture<>(), null, null, null,
                true);

        Assert.assertTrue(consumer.paused);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testCreateConsumerWhenSchemaIsNull() throws PulsarClientException {
        @Cleanup
        PulsarClient client = PulsarClient.builder()
            .serviceUrl("pulsar://127.0.0.1:6650")
            .build();

        client.newConsumer(null)
            .topic("topic_testCreateConsumerWhenSchemaIsNull")
            .subscriptionName("testCreateConsumerWhenSchemaIsNull")
            .subscribe();
    }

    @Test
    public void testMaxReceiverQueueSize() {
        int size = consumer.getCurrentReceiverQueueSize();
        int permits = consumer.getAvailablePermits();
        consumer.setCurrentReceiverQueueSize(size + 100);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), size + 100);
        // Capacity changes before subscription are included in the initial grant, rather than added twice.
        Assert.assertEquals(consumer.getAvailablePermits(), permits);
    }

    @Test
    public void testTopicPriorityLevel() {
        ConsumerConfigurationData<byte[]> consumerConf2 = new ConsumerConfigurationData<>();
        consumerConf2.getTopicConfigurations().add(
                TopicConsumerConfigurationData.ofTopicName(topic, 1));

        createConsumer(consumerConf2);

        assertThat(consumer.getPriorityLevel()).isEqualTo(1);
    }

    @Test
    public void testSeekAsyncInternal() {
        ClientCnx cnx = mock(ClientCnx.class);
        CompletableFuture<ProducerResponse> clientReq = new CompletableFuture<>();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return clientReq;
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());

        ScheduledExecutorProvider provider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduledExecutorService = mock(ScheduledExecutorService.class);
        when(provider.getExecutor()).thenReturn(scheduledExecutorService);
        when(consumer.getClient().getScheduledExecutorProvider()).thenReturn(provider);

        try (MockedStatic<Commands> commands = mockStatic(Commands.class, CALLS_REAL_METHODS)) {
            CompletableFuture<Void> firstResult = consumer.seekAsync(1L);
            ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
            verify(scheduledExecutorService).schedule(retry.capture(), anyLong(), any(TimeUnit.class));
            commands.verify(() -> Commands.newSeek(anyLong(), anyLong(), anyLong()), never());

            consumer.setClientCnx(cnx);
            consumer.setState(HandlerState.State.Ready);
            retry.getValue().run();

            CompletableFuture<Void> secondResult = consumer.seekAsync(1L);
            clientReq.complete(null);

            assertThat(firstResult).isCompleted();
            assertTrue(secondResult.isCompletedExceptionally());
            verify(cnx, times(1)).sendRequestWithId(any(ByteBuf.class), anyLong());
            commands.verify(() -> Commands.newSeek(anyLong(), anyLong(), anyLong()), times(1));
        }
    }

    @Test
    public void testSeekRetriesWhenConnectionDetachesBeforeStateChanges() {
        ConsumerImpl<byte[]> seekingConsumer = spy(consumer);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(seekingConsumer.getClient().getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        ClientCnx detachedConnection = mock(ClientCnx.class);
        seekingConsumer.setClientCnx(detachedConnection);
        AtomicBoolean detachOnReadyRead = new AtomicBoolean(true);
        doAnswer(invocation -> {
            HandlerState.State state = (HandlerState.State) invocation.callRealMethod();
            if (state == HandlerState.State.Ready && detachOnReadyRead.getAndSet(false)) {
                // Disconnect clears the connection before publishing the Connecting state.
                seekingConsumer.getConnectionHandler().setClientCnx(null);
            }
            return state;
        }).when(seekingConsumer).getState();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.failedFuture(new PulsarClientException.NotConnectedException());
        }).when(detachedConnection).sendRequestWithId(any(ByteBuf.class), anyLong());

        CompletableFuture<Void> seek = seekingConsumer.seekAsync(1L);

        verify(detachedConnection, never()).sendRequestWithId(any(ByteBuf.class), anyLong());
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).schedule(retry.capture(), anyLong(), any(TimeUnit.class));
        assertThat(seek).isNotDone();

        ClientCnx reconnected = mock(ClientCnx.class);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.completedFuture(null);
        }).when(reconnected).sendRequestWithId(any(ByteBuf.class), anyLong());
        seekingConsumer.setClientCnx(reconnected);
        retry.getValue().run();

        assertThat(seek).isCompleted();
        verify(reconnected).sendRequestWithId(any(ByteBuf.class), anyLong());
    }

    @Test
    public void testSeekRetriesWhenConnectionDetachesDuringCommandEncoding() {
        PulsarClientImpl client = consumer.getClient();
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(client.getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        ClientCnx detachedConnection = mock(ClientCnx.class);
        consumer.setClientCnx(detachedConnection);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.failedFuture(new PulsarClientException.NotConnectedException());
        }).when(detachedConnection).sendRequestWithId(any(ByteBuf.class), anyLong());

        AtomicReference<ByteBuf> unsentCommand = new AtomicReference<>();
        CompletableFuture<Void> seek;
        try (MockedStatic<Commands> commands = mockStatic(Commands.class, invocation -> {
            Object result = invocation.callRealMethod();
            if ("newSeek".equals(invocation.getMethod().getName())) {
                unsentCommand.set((ByteBuf) result);
                consumer.connectionClosed(detachedConnection, Optional.of(0L), Optional.empty());
            }
            return result;
        })) {
            seek = consumer.seekAsync(1L);
        }

        verify(detachedConnection, never()).sendRequestWithId(any(ByteBuf.class), anyLong());
        assertThat(unsentCommand.get().refCnt()).isZero();
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).schedule(retry.capture(), anyLong(), any(TimeUnit.class));
        assertThat(seek).isNotDone();

        ClientCnx reconnected = mock(ClientCnx.class);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.completedFuture(null);
        }).when(reconnected).sendRequestWithId(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(reconnected);
        consumer.setState(HandlerState.State.Ready);
        retry.getValue().run();

        assertThat(seek).isCompleted();
        verify(reconnected).sendRequestWithId(any(ByteBuf.class), anyLong());
    }

    @Test
    public void testSeekFailsWhenRetrySchedulingIsRejected() {
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(consumer.getClient().getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        RejectedExecutionException rejection = new RejectedExecutionException("Executor is shutting down");
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                .thenThrow(rejection);

        try (MockedStatic<Commands> commands = mockStatic(Commands.class, CALLS_REAL_METHODS)) {
            assertThatThrownBy(consumer.seekAsync(1L)::join)
                    .hasCauseInstanceOf(PulsarClientException.class).hasRootCause(rejection);
            // Another seek can enter the retry path after the rejected attempt.
            assertThatThrownBy(consumer.seekAsync(2L)::join)
                    .hasCauseInstanceOf(PulsarClientException.class).hasRootCause(rejection);
            verify(scheduler, times(2)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            commands.verify(() -> Commands.newSeek(anyLong(), anyLong(), anyLong()), never());
        }
    }

    @Test
    public void testSeekAsyncTimesOutWithoutAllocatingCommand() {
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(consumer.getClient().getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));

        try (MockedStatic<Commands> commands = mockStatic(Commands.class, CALLS_REAL_METHODS)) {
            CompletableFuture<Void> seek = consumer.seekAsync(1L);
            assertThatThrownBy(seek::join).hasCauseInstanceOf(PulsarClientException.TimeoutException.class);
            commands.verify(() -> Commands.newSeek(anyLong(), anyLong(), anyLong()), never());
        }
    }

    @Test
    public void testCompactedReaderKeepsRollbackAfterFailedSeek() {
        consumerConf.setSubscriptionMode(SubscriptionMode.NonDurable);
        consumerConf.setReadCompacted(true);
        ConsumerImpl<byte[]> reader = ConsumerImpl.newConsumerImpl(consumer.getClient(), PERSISTENT_TOPIC,
                consumerConf, executorProvider, -1, false, false, new CompletableFuture<>(), MessageId.earliest,
                Schema.BYTES, null, true, 7200);
        List<String> startPositions = new ArrayList<>();
        ClientCnx initial = mockSeekConnection(startPositions,
                CompletableFuture.failedFuture(new PulsarClientException("seek rejected")));
        reader.connectionOpened(initial).join();
        assertThat(reader.seekAsync(1L)).isCompletedExceptionally();
        reader.connectionClosed(initial, Optional.of(0L), Optional.empty());

        CompletableFuture<ProducerResponse> response = new CompletableFuture<>();
        ClientCnx reconnected = mockSeekConnection(startPositions, response);
        reader.connectionOpened(reconnected).join();
        assertThat(startPositions).containsExactly("rollback:7200", "rollback:7200");

        // Once another seek is sent, reconnect at its position even before the broker responds.
        CompletableFuture<Void> seek = reader.seekAsync(MessageId.earliest);
        reader.connectionClosed(reconnected, Optional.of(0L), Optional.empty());
        reader.connectionOpened(mockSeekConnection(startPositions, new CompletableFuture<>())).join();
        assertThat(seek).isNotDone();
        response.complete(null);
        assertThat(seek).isCompleted();
        assertThat(startPositions).endsWith("-1:-1");
    }

    @Test
    public void testFailedSeekWhileDisconnectedKeepsStartPosition() {
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        ConsumerImpl<byte[]> reader = createNonDurableConsumer(scheduler, new MessageIdImpl(5, 7, -1));
        List<String> startPositions = new ArrayList<>();
        ClientCnx initial = mockSeekConnection(startPositions, new CompletableFuture<>());
        reader.connectionOpened(initial).join();
        reader.connectionClosed(initial, Optional.of(0L), Optional.empty());

        // The consumer reconnects while the seek waits for its retry, and the broker then rejects the seek.
        CompletableFuture<Void> seek = reader.seekAsync(new MessageIdImpl(9, 3, -1));
        ClientCnx reconnected = mockSeekConnection(startPositions,
                CompletableFuture.failedFuture(new PulsarClientException("seek rejected")));
        reader.connectionOpened(reconnected).join();
        assertThat(seek).isNotDone();
        runSeekRetry(scheduler);
        assertThat(seek).isCompletedExceptionally();
        reader.connectionClosed(reconnected, Optional.of(0L), Optional.empty());
        reader.connectionOpened(mockSeekConnection(startPositions, new CompletableFuture<>())).join();

        assertThat(startPositions).as("start position of each subscribe").containsExactly("5:7", "5:7", "5:7");
    }

    @Test
    public void testReconnectUsesSeekPositionOnlyAfterSeekIsSent() {
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        ConsumerImpl<byte[]> reader = createNonDurableConsumer(scheduler, new MessageIdImpl(5, 7, -1));
        List<String> startPositions = new ArrayList<>();
        // An earlier seek succeeds, and the application then reads up to 6:2.
        ClientCnx initial = mockSeekConnection(startPositions, CompletableFuture.completedFuture(null));
        reader.connectionOpened(initial).join();
        assertThat(reader.seekAsync(new MessageIdImpl(3, 1, -1))).isCompleted();
        reader.lastDequeuedMessageId = new MessageIdImpl(6, 2, -1);
        reader.connectionClosed(initial, Optional.of(0L), Optional.empty());

        // The next seek waits for its retry: the consumer continues after the last message it read.
        CompletableFuture<Void> seek = reader.seekAsync(new MessageIdImpl(9, 3, -1));
        CompletableFuture<ProducerResponse> seekResponse = new CompletableFuture<>();
        ClientCnx reconnected = mockSeekConnection(startPositions, seekResponse);
        reader.connectionOpened(reconnected).join();

        // The broker closes the consumer while it handles the seek, and responds after the consumer has reconnected.
        runSeekRetry(scheduler);
        reader.connectionClosed(reconnected, Optional.of(0L), Optional.empty());
        reader.connectionOpened(mockSeekConnection(startPositions, new CompletableFuture<>())).join();
        assertThat(seek).isNotDone();
        seekResponse.complete(null);
        assertThat(seek).isCompleted();

        assertThat(startPositions).as("start position of each subscribe").containsExactly("5:7", "6:2", "9:3");
    }

    private ConsumerImpl<byte[]> createNonDurableConsumer(ScheduledExecutorService scheduler,
                                                          MessageId startMessageId) {
        when(consumer.getClient().getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        consumerConf.setSubscriptionMode(SubscriptionMode.NonDurable);
        return ConsumerImpl.newConsumerImpl(consumer.getClient(), PERSISTENT_TOPIC, consumerConf, executorProvider,
                -1, false, new CompletableFuture<>(), startMessageId, Schema.BYTES, null, true);
    }

    // A connection that records the start position of each subscribe command, and answers a seek with seekResponse.
    private static ClientCnx mockSeekConnection(List<String> startPositions,
                                                CompletableFuture<ProducerResponse> seekResponse) {
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doAnswer(invocation -> {
            ByteBuf frame = invocation.getArgument(0);
            try {
                BaseCommand command = parseCommand(frame);
                if (command.getType() == BaseCommand.Type.SEEK) {
                    return seekResponse;
                }
                CommandSubscribe subscribe = command.getSubscribe();
                if (subscribe.hasStartMessageRollbackDurationSec()) {
                    startPositions.add("rollback:" + subscribe.getStartMessageRollbackDurationSec());
                    return CompletableFuture.completedFuture(null);
                }
                startPositions.add(subscribe.hasStartMessageId()
                        ? subscribe.getStartMessageId().getLedgerId() + ":" + subscribe.getStartMessageId().getEntryId()
                        : "none");
                return CompletableFuture.completedFuture(null);
            } finally {
                frame.release();
            }
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        return cnx;
    }

    private static void runSeekRetry(ScheduledExecutorService scheduler) {
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).schedule(retry.capture(), anyLong(), any(TimeUnit.class));
        retry.getValue().run();
    }

    @Test
    public void testSeekPropagatesPositionFunctionFailure() {
        IllegalArgumentException failure = new IllegalArgumentException("invalid seek position");
        Function<String, Object> position = topic -> {
            throw failure;
        };

        assertThatThrownBy(() -> consumer.seek(position)).isSameAs(failure);
        CompletableFuture<Void> seek = consumer.seekAsync(position);
        assertThatThrownBy(seek::join).isInstanceOf(CompletionException.class).hasCause(failure);
    }

    @Test(timeOut = 10000)
    public void testSeekFailsWhenConsumerClosesBeforeRetry() {
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(consumer.getClient().getScheduledExecutorProvider().getExecutor()).thenReturn(scheduler);
        CompletableFuture<Void> disconnectedSeek = consumer.seekAsync(1L);
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler).schedule(retry.capture(), anyLong(), any(TimeUnit.class));
        assertThat(disconnectedSeek).isNotDone();

        // Hold the broker's close response so the scheduled retry runs while the child is closing.
        ClientCnx cnx = mock(ClientCnx.class);
        CompletableFuture<ProducerResponse> closeResponse = new CompletableFuture<>();
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return closeResponse;
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(cnx);
        CompletableFuture<Void> close = consumer.closeAsync();
        retry.getValue().run();
        assertThat(disconnectedSeek).isCompletedExceptionally();
        assertThatThrownBy(disconnectedSeek::join)
                .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);

        closeResponse.complete(null);
        close.join();
        CompletableFuture<Void> closedSeek = consumer.seekAsync(MessageId.earliest);
        assertThat(closedSeek).isCompletedExceptionally();
        assertThatThrownBy(closedSeek::join).hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        verify(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    }

    @Test(timeOut = 30000)
    public void testSeekCompletesWhenConsumerClosesBeforeReconnecting() throws Exception {
        CompletableFuture<ProducerResponse> seekResponse = new CompletableFuture<>();
        CompletableFuture<Void> seek = seekAndDisconnect(seekResponse);
        seekResponse.complete(null);
        assertThat(seek).as("a confirmed seek waits for the reconnection").isNotDone();

        consumer.closeAsync().get(5, TimeUnit.SECONDS);

        assertThat(seek).as("a closed consumer does not reconnect").isCompleted();
    }

    @Test(timeOut = 30000)
    public void testSeekCompletesWhenResponseArrivesAfterClose() throws Exception {
        CompletableFuture<ProducerResponse> seekResponse = new CompletableFuture<>();
        CompletableFuture<Void> seek = seekAndDisconnect(seekResponse);
        consumer.closeAsync().get(5, TimeUnit.SECONDS);
        assertThat(seek).as("the broker has not answered the seek").isNotDone();

        seekResponse.complete(null);

        assertThat(seek).as("a closed consumer does not reconnect").isCompleted();
    }

    @Test(timeOut = 30000)
    public void testSeekCallbacksRunOutsideConsumerLockWhenConsumerCloses() throws Exception {
        CompletableFuture<ProducerResponse> seekResponse = new CompletableFuture<>();
        CompletableFuture<Void> seek = seekAndDisconnect(seekResponse);
        seekResponse.complete(null);
        CompletableFuture<Boolean> lockHeld = seek.thenApply(ignore -> Thread.holdsLock(consumer));
        // Without the executor, the closing thread fails the pending receives itself, while it holds the lock.
        internalExecutor.shutdown();

        consumer.closeAsync().get(5, TimeUnit.SECONDS);

        assertThat(lockHeld).isCompletedWithValue(false);
    }

    // Starts a seek, and disconnects the consumer as the broker does while it handles the seek.
    private CompletableFuture<Void> seekAndDisconnect(CompletableFuture<ProducerResponse> seekResponse) {
        ClientCnx cnx = mock(ClientCnx.class);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return seekResponse;
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(cnx);
        CompletableFuture<Void> seek = consumer.seekAsync(1L);
        consumer.connectionClosed(cnx, Optional.of(0L), Optional.empty());
        return seek;
    }

    @Test
    public void testSeekRemovesChunkMappingsOfQueuedMessages() {
        // A reassembled chunked message registers its chunk message IDs in
        // unAckedChunkedMessageIdSequenceMap when it is received (ConsumerImpl#messageReceived). A successful
        // seek discards the messages still queued; they are never acknowledged, so their mappings must go too.
        // A message already delivered to the application can still be acknowledged after the seek and keeps it.
        MessageIdImpl queuedId = new MessageIdImpl(5, -1, -1);
        MessageIdImpl deliveredId = new MessageIdImpl(8, -1, -1);
        MessageIdImpl[] chunkMessageIds = {new MessageIdImpl(3, -1, -1), new MessageIdImpl(4, -1, -1)};
        consumer.unAckedChunkedMessageIdSequenceMap.put(queuedId, chunkMessageIds);
        consumer.unAckedChunkedMessageIdSequenceMap.put(deliveredId, chunkMessageIds);

        @SuppressWarnings("unchecked")
        MessageImpl<byte[]> queuedMessage = mock(MessageImpl.class);
        when(queuedMessage.getMessageId()).thenReturn(queuedId);
        consumer.incomingMessages.offer(queuedMessage);

        ClientCnx cnx = mock(ClientCnx.class);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);

        assertThat(consumer.seekAsync(1L)).isCompleted();

        assertThat(consumer.unAckedChunkedMessageIdSequenceMap).containsOnlyKeys(deliveredId);
    }

    private ConsumerInterceptor<byte[]> blockingArrivalInterceptor(CountDownLatch arrivalStarted,
                                                                  CountDownLatch arrivalRelease) {
        ConsumerInterceptor<byte[]> interceptor = mock();
        doAnswer(invocation -> {
            Message<byte[]> message = invocation.getArgument(1);
            arrivalStarted.countDown();
            if (!arrivalRelease.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting to release onArrival");
            }
            return message;
        }).when(interceptor).onArrival(any(), any());
        when(interceptor.beforeConsume(any(), any())).thenAnswer(invocation -> invocation.getArgument(1));
        return interceptor;
    }

    @Test(timeOut = 30000)
    public void testSeekDropsMessageBlockedInOnArrival() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        CountDownLatch arrivalStarted = new CountDownLatch(1);
        CountDownLatch arrivalRelease = new CountDownLatch(1);
        createConsumer(consumerConf, PERSISTENT_TOPIC, blockingArrivalInterceptor(arrivalStarted, arrivalRelease),
                Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        int initialPermits = consumer.getAvailablePermits();

        // m0 is held in onArrival while the seek completes. It must not be queued afterwards.
        deliverSingleMessage(cnx, 0L);
        assertThat(arrivalStarted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        arrivalRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

        deliverSingleMessage(cnx, 2L);
        Message<byte[]> received = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        try {
            assertThat(((MessageIdImpl) received.getMessageId()).getEntryId()).isEqualTo(2L);
        } finally {
            received.release();
        }
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
    }

    @Test(timeOut = 30000)
    public void testRedeliverDropsMessageBlockedInOnArrival() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        CountDownLatch arrivalStarted = new CountDownLatch(1);
        CountDownLatch arrivalRelease = new CountDownLatch(1);
        createConsumer(consumerConf, PERSISTENT_TOPIC, blockingArrivalInterceptor(arrivalStarted, arrivalRelease),
                Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        consumer.setConsumerEpoch(0L);
        int initialPermits = consumer.getAvailablePermits();

        // m0 belongs to the old epoch and is held in onArrival while redelivery bumps the consumer epoch.
        deliverSingleMessage(cnx, 0L, 0L);
        assertThat(arrivalStarted.await(5, TimeUnit.SECONDS)).isTrue();
        consumer.redeliverUnacknowledgedMessages();
        arrivalRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

        deliverSingleMessage(cnx, 1L, 1L);
        Message<byte[]> received = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        try {
            assertThat(((MessageIdImpl) received.getMessageId()).getEntryId()).isEqualTo(1L);
        } finally {
            received.release();
        }
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
    }

    @Test(timeOut = 30000)
    public void testStaleQueuedMessageIsDiscardedOnReceive() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        int initialPermits = consumer.getAvailablePermits();

        // Advance the seek count, enqueue a message that appears fresh so batch check leaves it queued,
        // then mark it stale before receive() dequeues it.
        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        MessageImpl<byte[]> stale = mockQueuedMessage(cnx, 0L, 100, 1L, DEFAULT_CONSUMER_EPOCH);
        consumer.enqueueMessageAndCheckBatchReceive(stale);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        when(stale.getConsumerSeekCount()).thenReturn(0L);

        assertThat(consumer.receive(100, TimeUnit.MILLISECONDS)).isNull();
        verify(stale).release();
        assertThat(consumer.getTotalIncomingMessages()).isZero();
        assertThat(consumer.getIncomingMessageSize()).isZero();
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
    }

    @Test(timeOut = 30000)
    public void testStaleQueuedMessageIsDiscardedOnReceiveAsync() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        int initialPermits = consumer.getAvailablePermits();

        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        MessageImpl<byte[]> stale = mockQueuedMessage(cnx, 0L, 100, 1L, DEFAULT_CONSUMER_EPOCH);
        consumer.enqueueMessageAndCheckBatchReceive(stale);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        when(stale.getConsumerSeekCount()).thenReturn(0L);

        CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
        Awaitility.await().untilAsserted(() -> assertThat(consumer.hasNextPendingReceive()).isTrue());

        deliverSingleMessage(cnx, 2L);
        Message<byte[]> received = future.get(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        try {
            assertThat(((MessageIdImpl) received.getMessageId()).getEntryId()).isEqualTo(2L);
        } finally {
            received.release();
        }
        verify(stale).release();
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
    }

    @Test(timeOut = 30000)
    public void testStaleQueuedMessageIsDiscardedOnBlockingReceiveAndBatchReceive() throws Exception {
        consumerConf.setReceiverQueueSize(20);
        consumerConf.setBatchReceivePolicy(BatchReceivePolicy.builder()
                .maxNumMessages(2)
                .timeout(5, TimeUnit.SECONDS)
                .build());
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);

        // Blocking receive() skips a stale queued message and returns the next valid one.
        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        MessageImpl<byte[]> staleForBlocking = mockQueuedMessage(cnx, 0L, 50, 1L, DEFAULT_CONSUMER_EPOCH);
        consumer.enqueueMessageAndCheckBatchReceive(staleForBlocking);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        when(staleForBlocking.getConsumerSeekCount()).thenReturn(0L);

        CompletableFuture<Message<byte[]>> blockingReceive = CompletableFuture.supplyAsync(() -> {
            try {
                return consumer.receive();
            } catch (PulsarClientException e) {
                throw new RuntimeException(e);
            }
        });
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> verify(staleForBlocking).release());
        deliverSingleMessage(cnx, 2L);
        Message<byte[]> received = blockingReceive.get(5, TimeUnit.SECONDS);
        try {
            assertThat(((MessageIdImpl) received.getMessageId()).getEntryId()).isEqualTo(2L);
        } finally {
            received.release();
        }

        // Batch receive discards a stale message sitting behind a valid head message.
        int permitsBeforeBatch = consumer.getAvailablePermits();
        MessageImpl<byte[]> validFirst = mockQueuedMessage(cnx, 3L, 10, 1L, DEFAULT_CONSUMER_EPOCH);
        MessageImpl<byte[]> staleMiddle = mockQueuedMessage(cnx, 4L, 10, 1L, DEFAULT_CONSUMER_EPOCH);
        MessageImpl<byte[]> validLast = mockQueuedMessage(cnx, 5L, 10, 1L, DEFAULT_CONSUMER_EPOCH);

        consumer.enqueueMessageAndCheckBatchReceive(validFirst);
        consumer.enqueueMessageAndCheckBatchReceive(staleMiddle);
        consumer.enqueueMessageAndCheckBatchReceive(validLast);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(3);
        when(staleMiddle.getConsumerSeekCount()).thenReturn(0L);

        Messages<byte[]> batch = consumer.batchReceive();
        assertThat(batch.size()).isEqualTo(2);
        assertThat(batch).extracting(m -> ((MessageIdImpl) m.getMessageId()).getEntryId())
                .containsExactly(3L, 5L);
        verify(staleMiddle).release();
        verify(validFirst, never()).release();
        verify(validLast, never()).release();
        assertThat(consumer.getTotalIncomingMessages()).isZero();
        assertThat(consumer.getIncomingMessageSize()).isZero();
        assertThat(consumer.getAvailablePermits()).isEqualTo(permitsBeforeBatch + 3);
    }

    @Test(timeOut = 30000)
    public void testStaleMessageDiscardedInNotifyPendingReceivedCallback() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        int initialPermits = consumer.getAvailablePermits();

        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        CompletableFuture<Message<byte[]>> pending = consumer.receiveAsync();
        Awaitility.await().untilAsserted(() -> assertThat(consumer.hasNextPendingReceive()).isTrue());

        MessageIdImpl msgId = new MessageIdImpl(1, 0, -1);
        MessageIdImpl[] ownChunks = {new MessageIdImpl(1, 0, -1)};
        consumer.unAckedChunkedMessageIdSequenceMap.put(msgId, ownChunks);

        MessageImpl<byte[]> stale = mockQueuedMessage(cnx, 0L, 20, 0L, DEFAULT_CONSUMER_EPOCH);
        when(stale.getChunkedMessageIds()).thenReturn(ownChunks);

        consumer.notifyPendingReceivedCallback(stale, null);
        verify(stale).release();
        assertThat(pending).isNotDone();
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap).doesNotContainKey(msgId);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);

        // If a redelivered copy has already replaced the chunk mapping, stale handoff discard keeps the new entry.
        MessageIdImpl[] replacementChunks = {new MessageIdImpl(1, 0, -1)};
        consumer.unAckedChunkedMessageIdSequenceMap.put(msgId, replacementChunks);
        consumer.notifyPendingReceivedCallback(stale, null);
        verify(stale, times(2)).release();
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(msgId)).isSameAs(replacementChunks);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
        pending.cancel(false);
    }

    @Test(timeOut = 30000)
    public void testStaleDropKeepsRedeliveredChunkMapping() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        consumerConf.setExpireTimeOfIncompleteChunkedMessageMillis(0);
        CountDownLatch arrivalStarted = new CountDownLatch(1);
        CountDownLatch arrivalRelease = new CountDownLatch(1);
        AtomicBoolean holdFirst = new AtomicBoolean(true);
        ConsumerInterceptor<byte[]> interceptor = mock();
        doAnswer(invocation -> {
            Message<byte[]> message = invocation.getArgument(1);
            if (holdFirst.compareAndSet(true, false)) {
                arrivalStarted.countDown();
                if (!arrivalRelease.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting to release onArrival");
                }
            }
            return message;
        }).when(interceptor).onArrival(any(), any());
        when(interceptor.beforeConsume(any(), any())).thenAnswer(invocation -> invocation.getArgument(1));

        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        consumer.setConsumerEpoch(0L);

        byte[] part0 = "ab".getBytes(StandardCharsets.UTF_8);
        byte[] part1 = "cd".getBytes(StandardCharsets.UTF_8);
        deliverChunkWithEpoch(cnx, "chunk-uuid-1", 0, 2, 4, part0, 0L);
        deliverChunkWithEpoch(cnx, "chunk-uuid-1", 1, 2, 4, part1, 0L);
        assertThat(arrivalStarted.await(5, TimeUnit.SECONDS)).isTrue();

        ChunkMessageIdImpl chunkMsgId = new ChunkMessageIdImpl(
                new MessageIdImpl(1L, 0L, -1), new MessageIdImpl(1L, 1L, -1));
        MessageIdImpl[] firstChunks = consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId);
        assertThat(firstChunks).isNotNull();

        // Redeliver and deliver the replacement copy of the same chunked message before releasing the stale copy.
        consumer.redeliverUnacknowledgedMessages();
        deliverChunkWithEpoch(cnx, "chunk-uuid-1", 0, 2, 4, part0, 1L);
        deliverChunkWithEpoch(cnx, "chunk-uuid-1", 1, 2, 4, part1, 1L);
        MessageIdImpl[] secondChunks = consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId);
        assertThat(secondChunks).isNotNull().isNotSameAs(firstChunks);

        arrivalRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

        assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId))
                .as("dropping the stale copy must not remove the redelivered copy's chunk mapping")
                .isSameAs(secondChunks);

        Message<byte[]> received = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        try {
            assertThat(received.getMessageId()).isEqualTo(chunkMsgId);
            assertThat(((MessageImpl<byte[]>) received).getConsumerEpoch()).isEqualTo(1L);
        } finally {
            received.release();
        }

        // Pre-onArrival fast-path drop must also keep a replacement copy's chunk mapping.
        CountDownLatch executorBlocked = new CountDownLatch(1);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        consumer.internalPinnedExecutor.execute(() -> {
            executorBlocked.countDown();
            try {
                if (!releaseExecutor.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting to release executor");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(executorBlocked.await(5, TimeUnit.SECONDS)).isTrue();
        deliverChunkWithEpoch(cnx, "chunk-uuid-fast", 0, 2, 4, part0, 1L);
        deliverChunkWithEpoch(cnx, "chunk-uuid-fast", 1, 2, 4, part1, 1L);
        MessageIdImpl[] fastStaleChunks = consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId);
        consumer.redeliverUnacknowledgedMessages();
        deliverChunkWithEpoch(cnx, "chunk-uuid-fast", 0, 2, 4, part0, 2L);
        deliverChunkWithEpoch(cnx, "chunk-uuid-fast", 1, 2, 4, part1, 2L);
        MessageIdImpl[] fastReplacementChunks = consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId);
        assertThat(fastReplacementChunks).isNotNull().isNotSameAs(fastStaleChunks);
        releaseExecutor.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(chunkMsgId))
                .as("pre-onArrival stale drop must not remove the redelivered copy's chunk mapping")
                .isSameAs(fastReplacementChunks);
        Message<byte[]> fastReceived = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(fastReceived).isNotNull();
        try {
            assertThat(fastReceived.getMessageId()).isEqualTo(chunkMsgId);
            assertThat(((MessageImpl<byte[]>) fastReceived).getConsumerEpoch()).isEqualTo(2L);
        } finally {
            fastReceived.release();
        }

        // Queued stale discard (discardKnownStaleQueuedMessage) must also keep a replacement chunk mapping.
        MessageIdImpl queuedChunkId = new MessageIdImpl(1L, 9L, -1);
        MessageIdImpl[] queuedOwnChunks = {queuedChunkId};
        MessageIdImpl[] queuedReplacementChunks = {queuedChunkId};
        consumer.unAckedChunkedMessageIdSequenceMap.put(queuedChunkId, queuedOwnChunks);
        MessageImpl<byte[]> staleQueued = mockQueuedMessage(cnx, 9L, 10, consumer.getSeekCount(), 2L);
        when(staleQueued.getChunkedMessageIds()).thenReturn(queuedOwnChunks);
        consumer.enqueueMessageAndCheckBatchReceive(staleQueued);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        consumer.unAckedChunkedMessageIdSequenceMap.put(queuedChunkId, queuedReplacementChunks);
        when(staleQueued.getConsumerEpoch()).thenReturn(1L);
        assertThat(consumer.receive(100, TimeUnit.MILLISECONDS)).isNull();
        verify(staleQueued).release();
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(queuedChunkId))
                .as("queued stale discard must not remove the replacement copy's chunk mapping")
                .isSameAs(queuedReplacementChunks);

        // Without a replacement copy, dropping a stale chunked message removes its own mapping.
        holdFirst.set(true);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch secondRelease = new CountDownLatch(1);
        doAnswer(invocation -> {
            Message<byte[]> message = invocation.getArgument(1);
            if (holdFirst.compareAndSet(true, false)) {
                secondStarted.countDown();
                if (!secondRelease.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting to release onArrival");
                }
            }
            return message;
        }).when(interceptor).onArrival(any(), any());
        consumer.unAckedChunkedMessageIdSequenceMap.clear();
        deliverChunkWithEpoch(cnx, "chunk-uuid-2", 0, 2, 4, part0, 2L);
        deliverChunkWithEpoch(cnx, "chunk-uuid-2", 1, 2, 4, part1, 2L);
        assertThat(secondStarted.await(5, TimeUnit.SECONDS)).isTrue();
        consumer.redeliverUnacknowledgedMessages();
        secondRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap).doesNotContainKey(chunkMsgId);
    }

    @Test(timeOut = 30000)
    public void testParentConsumerWithListenerDoesNotReturnPermitOnSeekStaleDrop() throws Exception {
        consumerConf.setReceiverQueueSize(10);
        CountDownLatch arrivalStarted = new CountDownLatch(1);
        CountDownLatch arrivalRelease = new CountDownLatch(1);
        ConsumerInterceptor<byte[]> interceptor = blockingArrivalInterceptor(arrivalStarted, arrivalRelease);
        consumer = ConsumerImpl.newConsumerImpl(consumer.client, PERSISTENT_TOPIC, consumerConf, executorProvider,
                -1, true, true, new CompletableFuture<>(), null, Schema.BYTES,
                new ConsumerInterceptors<>(Collections.singletonList(interceptor)), true, 0);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        consumer.setConsumerEpoch(0L);
        int initialPermits = consumer.getAvailablePermits();

        // 1. Seek-stale drop after onArrival must not return a permit for a multi-topic listener child.
        deliverSingleMessage(cnx, 0L, 0L);
        assertThat(arrivalStarted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(consumer.seekAsync(new MessageIdImpl(1, 1, -1))).isCompleted();
        arrivalRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits);

        // 2. Queued seek-stale discard must also not return a permit.
        MessageImpl<byte[]> seekStale = mockQueuedMessage(cnx, 2L, 10, 1L, DEFAULT_CONSUMER_EPOCH);
        consumer.enqueueMessageAndCheckBatchReceive(seekStale);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        when(seekStale.getConsumerSeekCount()).thenReturn(0L);
        assertThat(consumer.receive(100, TimeUnit.MILLISECONDS)).isNull();
        verify(seekStale).release();
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits);

        // 3. Epoch-stale-only drop after onArrival must still return 1 permit on the same connection.
        CountDownLatch epochStarted = new CountDownLatch(1);
        CountDownLatch epochRelease = new CountDownLatch(1);
        doAnswer(invocation -> {
            Message<byte[]> message = invocation.getArgument(1);
            epochStarted.countDown();
            if (!epochRelease.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting to release onArrival");
            }
            return message;
        }).when(interceptor).onArrival(any(), any());
        deliverSingleMessage(cnx, 3L, 0L);
        assertThat(epochStarted.await(5, TimeUnit.SECONDS)).isTrue();
        consumer.redeliverUnacknowledgedMessages();
        epochRelease.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);

        // 4. Queued epoch-stale-only discard must also return 1 permit on the same connection.
        MessageImpl<byte[]> epochStale = mockQueuedMessage(
                cnx, 4L, 10, consumer.getSeekCount(), 1L);
        consumer.enqueueMessageAndCheckBatchReceive(epochStale);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        when(epochStale.getConsumerEpoch()).thenReturn(0L);
        assertThat(consumer.receive(100, TimeUnit.MILLISECONDS)).isNull();
        verify(epochStale).release();
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);

        // 5. notifyPendingReceivedCallback seek-stale drop must not return a permit.
        MessageImpl<byte[]> handoffSeekStale = mockQueuedMessage(cnx, 5L, 10, 0L, DEFAULT_CONSUMER_EPOCH);
        consumer.notifyPendingReceivedCallback(handoffSeekStale, null);
        verify(handoffSeekStale).release();
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);

        // 6. Pre-onArrival stale-epoch drop that is also seek-stale must not return a permit.
        CountDownLatch executorBlocked = new CountDownLatch(1);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        consumer.internalPinnedExecutor.execute(() -> {
            executorBlocked.countDown();
            try {
                if (!releaseExecutor.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting to release executor");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(executorBlocked.await(5, TimeUnit.SECONDS)).isTrue();
        deliverSingleMessage(cnx, 6L, consumer.consumerEpoch);
        assertThat(consumer.seekAsync(new MessageIdImpl(1, 7, -1))).isCompleted();
        consumer.redeliverUnacknowledgedMessages();
        releaseExecutor.countDown();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
    }

    @SuppressWarnings("unchecked")
    private static MessageImpl<byte[]> mockQueuedMessage(ClientCnx cnx, long entryId, int size,
                                                         long seekCount, long epoch) {
        MessageImpl<byte[]> message = mock(MessageImpl.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(1, entryId, -1));
        when(message.size()).thenReturn(size);
        when(message.getCnx()).thenReturn(cnx);
        when(message.getConsumerSeekCount()).thenReturn(seekCount);
        when(message.getConsumerEpoch()).thenReturn(epoch);
        return message;
    }

    private void deliverChunkWithEpoch(ClientCnx cnx, String uuid, int chunkId, int numChunks, int totalChunkMsgSize,
                                       byte[] chunkBytes, long consumerEpoch) {
        ByteBuf headersAndPayload = frameChunk(uuid, chunkId, numChunks, totalChunkMsgSize, CompressionType.NONE,
                totalChunkMsgSize, chunkBytes);
        CommandMessage cmd = chunkCommand(chunkId).setConsumerEpoch(consumerEpoch);
        try {
            consumer.messageReceived(cmd, headersAndPayload, cnx);
        } finally {
            headersAndPayload.release();
        }
    }

    @Test(invocationTimeOut = 1000)
    public void testAutoGenerateConsumerName() {
        Pattern consumerNamePattern = Pattern.compile("[a-zA-Z0-9]{5}");
        assertTrue(consumerNamePattern.matcher(consumer.getConsumerName()).matches());
    }

    @Test(invocationTimeOut = 1000)
    @SuppressWarnings({"rawtypes", "unchecked"})
    public void testUpdateAutoScaleReceiverQueueHintRaceWithConcurrentDrain() {
        // Regression test: ConsumerBase.enqueueMessageAndCheckBatchReceive() calls
        // updateAutoScaleReceiverQueueHint() after incomingMessages.offer(message) under
        // incomingQueueLock, but incomingMessages.take()/poll() does NOT acquire that lock.
        // A consumer thread draining the queue in parallel with the client-IO thread's
        // enqueue can therefore remove the just-offered message before the hint read of
        // incomingMessages.size() runs. The hint would then see size() == 0 and be
        // spuriously cleared, even though the pipeline was full at enqueue time.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAutoScaledReceiverQueueSizeEnabled(true);
        createConsumer(consumerConf);
        consumer.setCurrentReceiverQueueSize(1);

        // Simulate the race: enqueue a message and drain it before the hint is computed.
        MessageImpl message = mock(MessageImpl.class);
        when(message.size()).thenReturn(100);
        consumer.incomingMessages.offer(message);
        consumer.incomingMessages.poll();

        Assert.assertEquals(consumer.incomingMessages.size(), 0);
        Assert.assertEquals(consumer.getAvailablePermits(), 0);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 1);

        consumer.updateAutoScaleReceiverQueueHint();

        Assert.assertTrue(consumer.scaleReceiverQueueHint.get(),
                "Hint must reflect the post-enqueue state (pipeline had >=1 message); "
                        + "a concurrent drain of the just-enqueued message must not clear it.");
    }

    @Test
    public void testEnqueueReservesMemoryBeforeMessageIsVisible() {
        // receive() takes a message without incomingQueueLock and releases its size. If the enqueue made the
        // message visible before reserving its size, such a receive could release it first and drop the shared
        // memory usage below what the queues hold: a consumer sharing the controller then sees usage under the
        // expansion threshold, and the late reservation crosses the shrink threshold from below.
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setAutoScaledReceiverQueueSizeEnabled(true);
        createConsumer(consumerConf);
        MemoryLimitController memoryLimitController = spy(new MemoryLimitController(300));
        when(consumer.client.getMemoryLimitController()).thenReturn(memoryLimitController);
        // Memory held by the queue of another consumer sharing the controller.
        memoryLimitController.forceReserveMemory(300);

        AtomicLong lowestUsage = new AtomicLong(memoryLimitController.currentUsage());
        doAnswer(invocation -> {
            // A receive() on the application thread, racing with the enqueue.
            Message<byte[]> taken = consumer.incomingMessages.poll();
            if (taken != null) {
                consumer.decreaseIncomingMessageSize(taken);
                lowestUsage.accumulateAndGet(memoryLimitController.currentUsage(), Math::min);
            }
            return invocation.callRealMethod();
        }).when(memoryLimitController).forceReserveMemory(anyLong());

        consumer.enqueueMessageAndCheckBatchReceive(mockIncomingMessage(0));

        assertThat(lowestUsage.get()).isEqualTo(300);
        assertThat(consumer.getTotalIncomingMessages()).isEqualTo(1);
        assertThat(memoryLimitController.currentUsage()).isEqualTo(400);
    }

    @Test(invocationTimeOut = 1000)
    public void testGetMessageAtSyncsAckSetInMessageIdWithBrokerAckSet() {
        // Regression test for MessagePayloadContextImpl#getMessageAt: the BatchMessageIdImpl handed
        // back to the caller carries a shared ackSetInMessageId bitset that must be seeded from the
        // broker-reported ackSet, not a fresh "all unacked" bitset. Otherwise indices the broker
        // already knows are acked would be reported as still-outstanding in the returned MessageId,
        // which is the same root cause that let acked batch messages leak into the DLQ (see
        // ConsumerImpl#receiveIndividualMessagesFromBatch and its ackSetInMessageId.and(...) fix).
        final int batchSize = 3;
        MessageMetadata messageMetadata = new MessageMetadata()
                .setProducerName("test-producer")
                .setSequenceId(0)
                .setPublishTime(System.currentTimeMillis())
                .setNumMessagesInBatch(batchSize);

        // Broker reports index 0 as already acked (bit cleared); indices 1 and 2 are still
        // outstanding (bits set). This mirrors the ackSet the broker attaches on redelivery.
        BitSet brokerAckSet = new BitSet(batchSize);
        brokerAckSet.set(1);
        brokerAckSet.set(2);
        List<Long> ackSet = Arrays.stream(brokerAckSet.toLongArray()).boxed().collect(Collectors.toList());

        MessageIdImpl messageId = new MessageIdImpl(1L, 2L, -1);
        MessagePayloadContextImpl context = MessagePayloadContextImpl.get(
                null, messageMetadata, messageId, consumer, 0, ackSet, DEFAULT_CONSUMER_EPOCH);
        MessagePayload payload0 = MessagePayloadImpl.create(Unpooled.wrappedBuffer(new byte[]{0}));
        MessagePayload payload1 = MessagePayloadImpl.create(Unpooled.wrappedBuffer(new byte[]{1}));
        try {
            // Index 0 is already acked per the broker, so it must not be redelivered to the app.
            Assert.assertNull(context.getMessageAt(0, batchSize, payload0, false, Schema.BYTES));

            Message<byte[]> message1 = context.getMessageAt(1, batchSize, payload1, false, Schema.BYTES);
            Assert.assertNotNull(message1);

            BitSet ackSetInMessageId = ((MessageIdAdv) message1.getMessageId()).getAckSet();
            Assert.assertFalse(ackSetInMessageId.get(0),
                    "index 0 was already acked by the broker, so the returned MessageId's ackSet "
                            + "must reflect it as acked, not fall back to the default all-unacked state");
            Assert.assertTrue(ackSetInMessageId.get(1), "index 1 is still outstanding");
            Assert.assertTrue(ackSetInMessageId.get(2), "index 2 is still outstanding");
        } finally {
            payload0.release();
            payload1.release();
            context.recycle();
        }
    }

    @DataProvider
    public static Object[][] numMessagesInBatchMetadata() {
        return new Object[][] {{null}, {2}, {5}};
    }

    @Test(dataProvider = "numMessagesInBatchMetadata")
    public void testGetMessageAtSizesAckSetWithNumMessagesOfProcessor(Integer numMessagesInBatch) {
        // Only the Pulsar format is required to have the number of messages in the metadata
        final int numMessages = 3;
        MessageMetadata messageMetadata = new MessageMetadata()
                .setProducerName("test-producer")
                .setSequenceId(0)
                .setPublishTime(System.currentTimeMillis());
        if (numMessagesInBatch != null) {
            messageMetadata.setNumMessagesInBatch(numMessagesInBatch);
        }

        MessagePayloadContextImpl context = MessagePayloadContextImpl.get(null, messageMetadata,
                new MessageIdImpl(1L, 2L, -1), consumer, 0, null, DEFAULT_CONSUMER_EPOCH);
        MessagePayload payload = MessagePayloadImpl.create(Unpooled.wrappedBuffer(new byte[]{0}));
        try {
            for (int i = 0; i < numMessages; i++) {
                MessageIdAdv messageId = (MessageIdAdv) context
                        .getMessageAt(i, numMessages, payload, false, Schema.BYTES).getMessageId();
                assertThat(messageId.getAckSet().stream()).as("outstanding messages of the entry")
                        .containsExactly(IntStream.range(i, numMessages).boxed().toArray(Integer[]::new));
                assertThat(MessageIdAdvUtils.acknowledge(messageId, true)).as("entry fully acknowledged")
                        .isEqualTo(i == numMessages - 1);
            }
        } finally {
            payload.release();
            context.recycle();
        }
    }

    /**
     * On a non-persistent topic the broker keeps nothing to replay, so an ack timeout can never lead to a
     * redelivery: {@code NonPersistentSubscription.redeliverUnacknowledgedMessages} is a no-op. Tracking
     * messages anyway is worse than useless, because acks do not clear the tracker either — the consumer
     * installs {@code NonPersistentAcknowledgmentGroupingTracker}, whose {@code addAcknowledgment} is a no-op,
     * and the tracker is only cleared from the persistent one. The tracker therefore fills up even for an
     * application that acks every message, and once it times out the consumer clears its receive queue,
     * destroying messages that nothing can replay.
     */
    @Test
    public void testMessagesAreNotTrackedForAckTimeoutOnNonPersistentTopic() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        createConsumer(conf, "non-persistent://tenant/ns1/ack-timeout-topic");

        consumer.trackMessage(new MessageIdImpl(1L, 1L, -1), 0);

        Assert.assertTrue(consumer.getUnAckedMessageTracker().isEmpty(),
                "a message was tracked for ack timeout on a non-persistent topic, where an ack never clears"
                        + " the tracker and a redelivery can never happen");
    }

    /** The same configuration must keep working on a persistent topic, where redelivery is possible. */
    @Test
    public void testMessagesAreStillTrackedForAckTimeoutOnPersistentTopic() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        createConsumer(conf, "persistent://tenant/ns1/ack-timeout-topic");

        consumer.trackMessage(new MessageIdImpl(1L, 1L, -1), 0);

        Assert.assertFalse(consumer.getUnAckedMessageTracker().isEmpty(),
                "messages are no longer tracked for ack timeout on a persistent topic");
    }

    /**
     * The listener dispatch path adds to the tracker itself, bypassing {@code trackMessage} entirely
     * ({@code trackUnAckedMsgIfNoListener} only adds when no listener is set). Consumers with a
     * {@code messageListener} are the common case, so this path must honour the same rule.
     */
    @Test
    public void testMessagesAreNotTrackedForAckTimeoutOnNonPersistentTopicWithListener() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setMessageListener((MessageListener<byte[]>) (c, msg) -> { });
        createConsumer(conf, "non-persistent://tenant/ns1/ack-timeout-listener-topic");

        Assert.assertFalse(consumer.isAckTimeoutTrackingEnabled(),
                "ack timeout tracking is still enabled on a non-persistent topic, so the listener dispatch path"
                        + " would keep filling the tracker");
    }

    /** On a persistent topic the listener path must keep tracking. */
    @Test
    public void testMessagesAreStillTrackedForAckTimeoutOnPersistentTopicWithListener() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setMessageListener((MessageListener<byte[]>) (c, msg) -> { });
        createConsumer(conf, "persistent://tenant/ns1/ack-timeout-listener-topic");

        Assert.assertTrue(consumer.isAckTimeoutTrackingEnabled(),
                "ack timeout tracking was disabled on a persistent topic");
    }

    /**
     * A chunk-ack interceptor that records every individually acked message id and can be paused on a latch, so a test
     * can hold an acknowledgment callback open and observe what the consumer does meanwhile.
     */
    private static class RecordingAckInterceptor implements ConsumerInterceptor<byte[]> {
        final List<MessageId> acked = new CopyOnWriteArrayList<>();
        final CountDownLatch ackStarted = new CountDownLatch(1);
        final CountDownLatch ackRelease = new CountDownLatch(1);
        volatile boolean pauseAcks;

        @Override
        public void close() {
        }

        @Override
        public Message<byte[]> beforeConsume(Consumer<byte[]> consumer, Message<byte[]> message) {
            return message;
        }

        @Override
        public void onAcknowledge(Consumer<byte[]> consumer, MessageId messageId, Throwable exception) {
            acked.add(messageId);
            if (pauseAcks) {
                ackStarted.countDown();
                try {
                    ackRelease.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public void onAcknowledgeCumulative(Consumer<byte[]> consumer, MessageId messageId, Throwable exception) {
        }

        @Override
        public void onNegativeAcksSend(Consumer<byte[]> consumer, Set<MessageId> messageIds) {
        }

        @Override
        public void onAckTimeoutSend(Consumer<byte[]> consumer, Set<MessageId> messageIds) {
        }
    }

    private static final String PERSISTENT_TOPIC = "persistent://tenant/ns1/my-topic";

    /**
     * Delivers one chunk through the real {@code messageReceived} entry point, framed as the broker would send it
     * (checksum, metadata, payload): chunk {@code chunkId} of a {@code numChunks}-chunk message carrying the given
     * still-compressed bytes. The entry id doubles as the chunk id.
     */
    private void deliverChunk(ClientCnx cnx, String uuid, int chunkId, int numChunks, int totalChunkMsgSize,
                              CompressionType compressionType, int uncompressedSize, byte[] chunkBytes) {
        ByteBuf headersAndPayload = frameChunk(uuid, chunkId, numChunks, totalChunkMsgSize, compressionType,
                uncompressedSize, chunkBytes);
        try {
            consumer.messageReceived(chunkCommand(chunkId), headersAndPayload, cnx);
        } finally {
            headersAndPayload.release();
        }
    }

    /** Frames one chunk as the broker would send it: checksum, metadata and the given payload bytes. */
    private static ByteBuf frameChunk(String uuid, int chunkId, int numChunks, int totalChunkMsgSize,
                                      CompressionType compressionType, int uncompressedSize, byte[] chunkBytes) {
        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(0).setPublishTime(System.currentTimeMillis())
                .setUuid(uuid).setChunkId(chunkId).setNumChunksFromMsg(numChunks)
                .setTotalChunkMsgSize(totalChunkMsgSize)
                .setCompression(compressionType).setUncompressedSize(uncompressedSize);
        return Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, md,
                Unpooled.wrappedBuffer(chunkBytes));
    }

    private CommandMessage chunkCommand(long entryId) {
        CommandMessage cmd = new CommandMessage().setConsumerId(consumer.consumerId);
        cmd.setMessageId().setLedgerId(1L).setEntryId(entryId);
        return cmd;
    }

    private static byte[] zlibCompress(byte[] data) {
        ByteBuf source = Unpooled.wrappedBuffer(data);
        ByteBuf compressed = CompressionCodecProvider.getCompressionCodec(CompressionType.ZLIB).encode(source);
        try {
            byte[] bytes = new byte[compressed.readableBytes()];
            compressed.readBytes(bytes);
            return bytes;
        } finally {
            compressed.release();
            source.release();
        }
    }

    private static void assertNoPendingChunkedMessages(ConsumerImpl<?> consumer) {
        assertThat(consumer.chunkedMessagesMap).as("chunkedMessagesMap").isEmpty();
        assertThat(consumer.pendingChunkedMessageUuidQueue).as("pendingChunkedMessageUuidQueue").isEmpty();
        assertThat(consumer.pendingChunkedMessageCount).as("pendingChunkedMessageCount").isZero();
    }

    /**
     * The final chunk, delivered through {@code messageReceived}, transfers the assembled buffer out of the context
     * (removed and recycled under the lock) and decompresses it outside the lock. On success the message must reach
     * the receive queue with the original payload and a chunk message id, all bookkeeping must be empty, the assembled
     * buffer released, and the chunk ids registered with the unack tracker.
     */
    @Test(timeOut = 30000)
    public void testFinalChunkThroughMessageReceivedDeliversAssembledMessage() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();

        byte[] original = new byte[4096];
        new Random(1).nextBytes(original);
        byte[] compressed = zlibCompress(original);
        int split = compressed.length / 2;
        byte[] chunk0 = Arrays.copyOfRange(compressed, 0, split);
        byte[] chunk1 = Arrays.copyOfRange(compressed, split, compressed.length);

        deliverChunk(cnx, "uuid-ok", 0, 2, compressed.length, CompressionType.ZLIB, original.length, chunk0);
        ByteBuf assembled = consumer.chunkedMessagesMap.get("uuid-ok").chunkedMsgBuffer;
        assertThat(assembled).isNotNull();
        deliverChunk(cnx, "uuid-ok", 1, 2, compressed.length, CompressionType.ZLIB, original.length, chunk1);

        Awaitility.await().untilAsserted(() -> assertThat(consumer.numMessagesInQueue()).isEqualTo(1));
        Message<byte[]> message = consumer.incomingMessages.poll();
        assertThat(message).isNotNull();
        try {
            assertThat(message.getData()).isEqualTo(original);
            assertThat(message.getMessageId()).isInstanceOf(ChunkMessageIdImpl.class);
            assertThat(consumer.unAckedChunkedMessageIdSequenceMap.containsKey(message.getMessageId()))
                    .as("chunk ids registered with the unack tracker").isTrue();
            assertThat(assembled.refCnt()).as("assembled buffer released after decompression").isZero();
            assertNoPendingChunkedMessages(consumer);
            assertThat(interceptor.acked).as("a successful completion acks nothing").isEmpty();
        } finally {
            message.release();
        }
    }

    /**
     * Regression test for apache/pulsar#28221: acknowledging a chunked message through the list API with a
     * transaction ({@code Consumer#acknowledgeAsync(List, Transaction)}) must acknowledge every chunk of the
     * message, not only its last chunk.
     *
     * <p>The list overload of {@code doTransactionAcknowledgeForResponse} built one {@code MessageIdData} per passed
     * id from the assembled {@code ChunkMessageIdImpl}, whose ledger and entry are the position of its last chunk,
     * and never expanded {@code unAckedChunkedMessageIdSequenceMap}. The single-id overload already expands the
     * chunks (#21268), so the earlier chunks stayed unacknowledged on the subscription and were redelivered.
     */
    @Test(timeOut = 30000)
    public void testTransactionalListAckAcknowledgesAllChunksOfChunkedMessage() throws Exception {
        createConsumer(consumerConf, PERSISTENT_TOPIC);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();

        byte[] original = new byte[4096];
        new Random(28221).nextBytes(original);
        byte[] compressed = zlibCompress(original);
        int split = compressed.length / 2;
        byte[] chunk0 = Arrays.copyOfRange(compressed, 0, split);
        byte[] chunk1 = Arrays.copyOfRange(compressed, split, compressed.length);

        // Two chunks on ledger 1 (entries 0 and 1), delivered through the real messageReceived entry point.
        deliverChunk(cnx, "uuid-txn-list-ack", 0, 2, compressed.length, CompressionType.ZLIB, original.length, chunk0);
        deliverChunk(cnx, "uuid-txn-list-ack", 1, 2, compressed.length, CompressionType.ZLIB, original.length, chunk1);

        Awaitility.await().untilAsserted(() -> assertThat(consumer.numMessagesInQueue()).isEqualTo(1));
        Message<byte[]> message = consumer.incomingMessages.poll();
        assertThat(message).isNotNull();
        try {
            MessageId chunkedId = message.getMessageId();
            assertThat(chunkedId).isInstanceOf(ChunkMessageIdImpl.class);
            MessageIdImpl[] chunkIds = consumer.unAckedChunkedMessageIdSequenceMap.get(chunkedId);
            assertThat(chunkIds).as("the assembled chunked message is tracked for acknowledgment").isNotNull();
            Set<String> chunkPositions = new HashSet<>();
            for (MessageIdImpl chunkId : chunkIds) {
                chunkPositions.add(chunkId.getLedgerId() + ":" + chunkId.getEntryId());
            }
            assertThat(chunkPositions).as("the message has two chunks").hasSize(2);

            // Capture every ACK frame the transactional list acknowledgment sends to the broker.
            List<BaseCommand> ackFrames = Collections.synchronizedList(new ArrayList<>());
            doAnswer(invocation -> {
                ByteBuf frame = invocation.getArgument(0);
                try {
                    frame.skipBytes(Integer.BYTES);
                    int size = frame.readInt();
                    BaseCommand command = new BaseCommand();
                    command.parseFrom(frame, size);
                    ackFrames.add(command);
                } finally {
                    frame.release();
                }
                return CompletableFuture.completedFuture(null);
            }).when(cnx).newAckForReceipt(any(ByteBuf.class), anyLong());

            consumer.setClientCnx(cnx);
            consumer.setState(HandlerState.State.Ready);

            TransactionImpl txn = mock(TransactionImpl.class);
            doReturn(CompletableFuture.completedFuture(null)).when(txn).registerAckedTopic(any(), any());

            // The list acknowledgment of the whole chunked message inside a transaction.
            consumer.acknowledgeAsync(List.of(chunkedId), txn).get(10, TimeUnit.SECONDS);

            Set<String> ackedPositions = new HashSet<>();
            assertThat(ackFrames).as("the transactional list acknowledgment sends an ACK").isNotEmpty();
            for (BaseCommand frame : ackFrames) {
                CommandAck ack = frame.getAck();
                for (int i = 0; i < ack.getMessageIdsCount(); i++) {
                    MessageIdData messageId = ack.getMessageIdAt(i);
                    ackedPositions.add(messageId.getLedgerId() + ":" + messageId.getEntryId());
                }
            }
            assertThat(ackedPositions)
                    .as("the transactional list acknowledgment must cover every chunk of the chunked message, "
                            + "acked %s but the message has chunks %s", ackedPositions, chunkPositions)
                    .containsAll(chunkPositions);
        } finally {
            message.release();
        }
    }

    @DataProvider
    public Object[][] decompressionFailures() {
        return new Object[][] {
                // ZLib reports corrupt input as an IOException
                {"corrupt-input"},
                // ZLib reports a decoded size that differs from the advertised one as an IOException
                {"size-mismatch"},
        };
    }

    /**
     * When the final chunk's decompression fails, the assembled buffer has already been detached from its context, so
     * nothing but this path can release it or dispose of the earlier chunks' message ids. The buffer must be released,
     * the chunks left unacknowledged (neither acknowledged nor negatively acknowledged), all bookkeeping left empty,
     * and nothing must escape {@code messageReceived}.
     */
    @Test(dataProvider = "decompressionFailures", timeOut = 30000)
    public void testFinalChunkDecompressionFailureThroughMessageReceived(String failure) throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();

        byte[] original = new byte[4096];
        new Random(2).nextBytes(original);
        byte[] compressed = zlibCompress(original);
        int uncompressedSize = original.length;
        if ("corrupt-input".equals(failure)) {
            // keep the stream header, corrupt the deflate body
            for (int i = 4; i < compressed.length; i++) {
                compressed[i] = (byte) ~compressed[i];
            }
        } else {
            uncompressedSize = original.length + 1;
        }
        int split = compressed.length / 2;
        byte[] chunk0 = Arrays.copyOfRange(compressed, 0, split);
        byte[] chunk1 = Arrays.copyOfRange(compressed, split, compressed.length);

        deliverChunk(cnx, "uuid-bad", 0, 2, compressed.length, CompressionType.ZLIB, uncompressedSize, chunk0);
        ByteBuf assembled = consumer.chunkedMessagesMap.get("uuid-bad").chunkedMsgBuffer;
        assertThat(assembled).isNotNull();
        deliverChunk(cnx, "uuid-bad", 1, 2, compressed.length, CompressionType.ZLIB, uncompressedSize, chunk1);

        assertThat(assembled.refCnt()).as("detached assembled buffer released on decompression failure").isZero();
        assertNoPendingChunkedMessages(consumer);
        assertThat(consumer.numMessagesInQueue()).as("no message delivered").isZero();
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap).as("nothing registered with the unack tracker")
                .isEmpty();
        // Both chunks stay unacknowledged in the subscription: nothing is acked or negatively acked. Two chunks are
        // far below the flow-control threshold, so nothing is written on the connection.
        assertThat(interceptor.acked).isEmpty();
        assertThat(consumer.getNegativeAcksTracker().getNackedMessagesCount()).isZero();
        verify(cnx.ctx(), never()).writeAndFlush(any(), any());
    }

    /**
     * Acks decided under {@code chunkedMessageLock} are issued after it is released. The persistent acknowledgments
     * grouping tracker runs the consumer's acknowledgment interceptors inline, so while the expiry thread is held in
     * an application interceptor, a chunk arriving on the IO thread must still be processed rather than block on the
     * lock behind that callback.
     */
    @Test(timeOut = 30000)
    public void testChunkReceiveProceedsWhileExpiryAckInterceptorIsBlocked() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        consumerConf.setMaxPendingChunkedMessage(0);
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        // Enable expiry but skip the lazy self-scheduling so the test doesn't need a scheduled-executor mock.
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 1L;
        consumer.expireChunkMessageTaskScheduled.set(true);

        sendChunk("uuid-expired", 0, 3);
        consumer.chunkedMessagesMap.get("uuid-expired").receivedTime = 0;
        interceptor.pauseAcks = true;

        Thread expirer = new Thread(consumer::removeExpireIncompleteChunkedMessages, "expirer-pinned");
        expirer.start();
        try {
            assertThat(interceptor.ackStarted.await(10, TimeUnit.SECONDS))
                    .as("expiry reached the acknowledgment interceptor").isTrue();

            // The expiry thread is now parked inside the application callback. A chunk for another uuid must still
            // be processed on the "IO thread".
            CountDownLatch received = new CountDownLatch(1);
            Thread receiver = new Thread(() -> {
                sendChunk("uuid-live", 0, 3);
                received.countDown();
            }, "receiver-netty-sim");
            receiver.start();
            try {
                assertThat(received.await(5, TimeUnit.SECONDS))
                        .as("chunk reception must not wait for the acknowledgment interceptor to return").isTrue();
            } finally {
                // never leave the receiver parked on the lock if the assertion fails
                interceptor.ackRelease.countDown();
                receiver.join();
            }
            assertThat(consumer.chunkedMessagesMap).containsKey("uuid-live");
            assertThat(consumer.chunkedMessagesMap).doesNotContainKey("uuid-expired");
        } finally {
            interceptor.ackRelease.countDown();
            expirer.join();
            releasePendingChunkedMessages();
        }
        assertThat(interceptor.acked).containsExactly(new MessageIdImpl(1L, 0L, -1));
    }

    /**
     * A first chunk arriving under a new message id for a uuid that still has an in-progress context means the earlier
     * chunks belong to a corrupted chunked message that will never be delivered. Replacing the context must ack those
     * earlier chunk ids, through the deferred-ack path, and leave the count and queue consistent with the map.
     */
    @Test(timeOut = 30000)
    public void testReplacedCorruptedChunkedMessageAcksItsEarlierChunks() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;

        try {
            // entries 10 and 11: chunks 0 and 1 of a corrupted 3-chunk message that never completes
            sendChunk("uuid-corrupt", 0, 3, 10L);
            sendChunk("uuid-corrupt", 1, 3, 11L);
            ByteBuf corruptedBuffer = consumer.chunkedMessagesMap.get("uuid-corrupt").chunkedMsgBuffer;
            // entry 20: chunk 0 of the re-published message under the same uuid
            sendChunk("uuid-corrupt", 0, 3, 20L);

            assertThat(interceptor.acked).as("earlier chunks of the replaced message are acked")
                    .containsExactly(new MessageIdImpl(1L, 10L, -1), new MessageIdImpl(1L, 11L, -1));
            assertThat(corruptedBuffer.refCnt()).as("replaced buffer released").isZero();
            assertThat(consumer.chunkedMessagesMap).containsOnlyKeys("uuid-corrupt");
            assertThat(consumer.pendingChunkedMessageCount).isEqualTo(1);
            assertThat(consumer.pendingChunkedMessageUuidQueue.size()).isEqualTo(1);
        } finally {
            releasePendingChunkedMessages();
        }
    }

    /**
     * Exceeding {@code maxPendingChunkedMessage} evicts the oldest in-progress chunked message on the receive path.
     * With {@code autoAckOldestChunkedMessageOnQueueFull} its chunk ids are acked, through the deferred-ack path, and
     * the eviction keeps the count and queue consistent with the map.
     */
    @Test(timeOut = 30000)
    public void testEvictingOldestPendingChunkedMessageAcksItsChunks() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        consumerConf.setMaxPendingChunkedMessage(1);
        consumerConf.setAutoAckOldestChunkedMessageOnQueueFull(true);
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;

        try {
            sendChunk("uuid-old", 0, 3, 10L);
            ByteBuf oldBuffer = consumer.chunkedMessagesMap.get("uuid-old").chunkedMsgBuffer;
            // a second in-progress message exceeds maxPendingChunkedMessage = 1 and evicts the oldest
            sendChunk("uuid-new", 0, 3, 20L);

            assertThat(interceptor.acked).as("evicted chunks are acked")
                    .containsExactly(new MessageIdImpl(1L, 10L, -1));
            assertThat(oldBuffer.refCnt()).as("evicted buffer released").isZero();
            assertThat(consumer.chunkedMessagesMap).containsOnlyKeys("uuid-new");
            assertThat(consumer.pendingChunkedMessageCount).isEqualTo(1);
            assertThat(consumer.pendingChunkedMessageUuidQueue.size()).isEqualTo(1);
        } finally {
            releasePendingChunkedMessages();
        }
    }

    /**
     * Acks queued under {@code chunkedMessageLock} belong to a context that has already been removed, so they must be
     * issued even when chunk processing then throws: here a replacement first chunk queues the old context's ids and
     * is itself malformed (its payload overflows the advertised total size), so appending it fails with
     * {@link IndexOutOfBoundsException}. The old ids must still be acked, or they are lost as a permanent ack hole.
     */
    @Test(timeOut = 30000)
    public void testAcksQueuedUnderLockAreIssuedWhenChunkProcessingThrows() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;

        try {
            sendChunk("uuid-throw", 0, 3, 10L);
            sendChunk("uuid-throw", 1, 3, 11L);
            // replacement chunk 0 under a new message id, larger than the buffer it allocates for itself
            byte[] oversized = new byte[CHUNK_TOTAL_MSG_SIZE + 1];
            assertThatThrownBy(() -> sendChunk("uuid-throw", 0, 3, 20L, oversized))
                    .isInstanceOf(IndexOutOfBoundsException.class);

            assertThat(interceptor.acked).as("ids of the replaced context are acked despite the failure")
                    .containsExactly(new MessageIdImpl(1L, 10L, -1), new MessageIdImpl(1L, 11L, -1));
        } finally {
            releasePendingChunkedMessages();
        }
    }

    /**
     * The same failure as {@link #testAcksQueuedUnderLockAreIssuedWhenChunkProcessingThrows}, delivered through the
     * real {@code messageReceived} entry point so that its own acknowledgment {@code finally} is the one under test,
     * rather than the one in the {@code processMessageChunk} wrapper. The failed chunk must also give up its reference
     * to the frame.
     */
    @Test(timeOut = 30000)
    public void testAcksQueuedUnderLockAreIssuedWhenFramedChunkProcessingThrows() throws Exception {
        RecordingAckInterceptor interceptor = new RecordingAckInterceptor();
        createConsumer(consumerConf, PERSISTENT_TOPIC, interceptor);
        consumer.expireTimeOfIncompleteChunkedMessageMillis = 0L;
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();

        byte[] chunk = new byte[] {1, 2, 3, 4};
        try {
            deliverChunk(cnx, "uuid-framed-throw", 0, 3, CHUNK_TOTAL_MSG_SIZE, CompressionType.NONE, 0, chunk);
            deliverChunk(cnx, "uuid-framed-throw", 1, 3, CHUNK_TOTAL_MSG_SIZE, CompressionType.NONE, 0, chunk);
            // replacement chunk 0 under a new entry id, larger than the buffer it allocates for itself
            ByteBuf oversized = frameChunk("uuid-framed-throw", 0, 3, CHUNK_TOTAL_MSG_SIZE, CompressionType.NONE, 0,
                    new byte[CHUNK_TOTAL_MSG_SIZE + 1]);
            try {
                assertThatThrownBy(() -> consumer.messageReceived(chunkCommand(20L), oversized, cnx))
                        .isInstanceOf(IndexOutOfBoundsException.class);
                assertThat(oversized.refCnt()).as("the failed chunk keeps no reference to the frame").isEqualTo(1);
            } finally {
                oversized.release();
            }

            assertThat(interceptor.acked).as("ids of the replaced context are acked despite the failure")
                    .containsExactly(new MessageIdImpl(1L, 0L, -1), new MessageIdImpl(1L, 1L, -1));
        } finally {
            releasePendingChunkedMessages();
        }
    }

    /**
     * Regression test: Consumer.resume() must eagerly flush accumulated permits
     * to the broker instead of waiting for the next receive loop iteration.
     *
     * Before the fix, after pause() the broker's permit window went unfilled
     * because the periodic replenishment check (which guarded on !paused) did
     * not run. resume() would only flip the paused flag without topping up.
     */
    @Test
    public void testResumeFlushesPermitsToBroker() {
        // Setup mock connection using the shared fixture that releases ByteBufs on write/writeAndFlush
        ClientCnx cnx = mock(ClientCnx.class);
        ChannelHandlerContext ctx = ClientTestFixtures.mockChannelHandlerContext();
        ChannelPromise voidPromise = mock(ChannelPromise.class);
        when(ctx.voidPromise()).thenReturn(voidPromise);
        when(cnx.ctx()).thenReturn(ctx);

        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);

        // Pause the consumer
        consumer.pause();
        Assert.assertTrue(consumer.paused, "consumer should be paused");

        // Return consumed-message permits while paused, independently of subscription initialization.
        consumer.increaseAvailablePermits(cnx, 100);
        int permitsBeforeResume = consumer.getAvailablePermits();
        Assert.assertTrue(permitsBeforeResume > 0,
                "should have accumulated permits while paused, got " + permitsBeforeResume);

        // Resume — this must flush all accumulated permits to the broker
        consumer.resume();

        Assert.assertFalse(consumer.paused, "consumer should no longer be paused");
        // After flush, available permits should be 0 (all sent to broker)
        Assert.assertEquals(0, consumer.getAvailablePermits(),
                "resume() should have flushed all permits to broker");

        // Verify the flow command was sent
        verify(ctx, times(1)).writeAndFlush(any(ByteBuf.class), any(ChannelPromise.class));
    }

    @Test
    public void testZeroQueueConsumerWithPayloadProcessorReleasesRejectedBatch() {
        consumerConf.setReceiverQueueSize(0);
        consumerConf.setPayloadProcessor(MessagePayloadProcessor.DEFAULT);
        createConsumer(consumerConf, PERSISTENT_TOPIC);
        assertThat(consumer)
                .as("a consumer with receiverQueueSize 0 should be a zero queue consumer")
                .isInstanceOf(ZeroQueueConsumerImpl.class);

        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(0).setPublishTime(System.currentTimeMillis())
                .setNumMessagesInBatch(2);
        // The consumer rejects the batch without parsing it, so an empty payload is enough.
        ByteBuf headersAndPayload = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, md,
                Unpooled.EMPTY_BUFFER);
        try {
            consumer.messageReceived(chunkCommand(1L), headersAndPayload, ClientTestFixtures.mockClientCnx());
        } finally {
            // The connection handler releases the frame after messageReceived returns.
            headersAndPayload.release();
        }

        assertThat(headersAndPayload.refCnt())
                .as("the zero queue consumer should release the batch it rejects")
                .isZero();
    }

    @DataProvider(name = "payloadProcessorFailure")
    public Object[][] payloadProcessorFailure() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "payloadProcessorFailure")
    public void testZeroQueueConsumerRejectsMessagesEmittedForOneEntry(boolean processorFails) {
        consumerConf.setReceiverQueueSize(0);
        consumerConf.setPoolMessages(true);
        consumerConf.setPayloadProcessor(new MessagePayloadProcessor() {
            @Override
            public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                    java.util.function.Consumer<Message<T>> messageConsumer) {
                messageConsumer.accept(context.getMessageAt(0, 2, payload, false, schema));
                messageConsumer.accept(context.getMessageAt(1, 2, payload, false, schema));
                if (processorFails) {
                    throw new IllegalStateException("failed after emitting two messages");
                }
            }
        });
        createConsumer(consumerConf, PERSISTENT_TOPIC);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        CompletableFuture<Message<byte[]>> receive = consumer.receiveAsync();

        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(0).setPublishTime(System.currentTimeMillis());
        ByteBuf content = Unpooled.wrappedBuffer(new byte[] {1});
        ByteBuf headersAndPayload = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, md, content);
        content.release();
        try {
            consumer.messageReceived(chunkCommand(1L), headersAndPayload, cnx);
        } finally {
            // The connection handler releases the frame after messageReceived returns.
            headersAndPayload.release();
        }

        assertThatThrownBy(() -> receive.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.InvalidMessageException.class)
                .hasMessageContaining("Unsupported multi-message entry");
        assertThat(headersAndPayload.refCnt())
                .as("the zero queue consumer should release the messages it rejects")
                .isZero();
        // The permit of the pending receive, but no acknowledgment of the entry
        verify(cnx.ctx(), times(1)).writeAndFlush(any(), any());
    }

    @Test(timeOut = 30000)
    public void testZeroQueueConsumerReturnsPermitOfSkippedMessage() {
        consumerConf.setReceiverQueueSize(0);
        consumerConf.setPayloadProcessor(new MessagePayloadProcessor() {
            @Override
            public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                    java.util.function.Consumer<Message<T>> messageConsumer) {
                messageConsumer.accept(null);
            }
        });
        createConsumer(consumerConf, PERSISTENT_TOPIC);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        CompletableFuture<Message<byte[]>> receive = consumer.receiveAsync();
        verify(cnx.ctx(), timeout(10_000).times(1)).writeAndFlush(any(), any());

        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(0).setPublishTime(System.currentTimeMillis());
        ByteBuf headersAndPayload = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, md,
                Unpooled.EMPTY_BUFFER);
        try {
            consumer.messageReceived(chunkCommand(1L), headersAndPayload, cnx);
        } finally {
            // The connection handler releases the frame after messageReceived returns.
            headersAndPayload.release();
        }

        // The receive is still pending, so the broker needs another permit to send the next entry
        verify(cnx.ctx(), timeout(10_000).times(2)).writeAndFlush(any(), any());
        assertThat(receive).isNotDone();
    }


    @Test
    public void testResolveMaxMessageUncompressedSize() {
        long maxDirectMemory = 4L * 1024 * 1024 * 1024;
        ClientConfigurationData conf = new ClientConfigurationData();
        // not set: the default limit or 50% of the max direct memory, whichever is lower, whatever the memory limit
        for (long memoryLimit : new long[] {64 * 1024 * 1024, 0}) {
            conf.setMemoryLimitBytes(memoryLimit);
            assertThat(ConsumerImpl.resolveMaxMessageUncompressedSize(conf, maxDirectMemory))
                    .isEqualTo(256 * 1024 * 1024);
            assertThat(ConsumerImpl.resolveMaxMessageUncompressedSize(conf, 128 * 1024 * 1024))
                    .isEqualTo(64 * 1024 * 1024);
        }
        // set: the configured value, including a value that disables the limit
        conf.setMemoryLimitBytes(64 * 1024 * 1024);
        conf.setMaxMessageUncompressedSize(100L * 1024 * 1024);
        assertThat(ConsumerImpl.resolveMaxMessageUncompressedSize(conf, maxDirectMemory))
                .isEqualTo(100 * 1024 * 1024);
        conf.setMaxMessageUncompressedSize(0L);
        assertThat(ConsumerImpl.resolveMaxMessageUncompressedSize(conf, maxDirectMemory)).isZero();
    }

    @Test
    public void testEffectiveMaxMessageUncompressedSize() {
        int maxMessageSize = 5 * 1024 * 1024;
        // a limit below maxMessageSize is raised to it, for each chunk
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(1000, maxMessageSize, 1))
                .isEqualTo(maxMessageSize);
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(1000, maxMessageSize, 3))
                .isEqualTo(3L * maxMessageSize);
        // a limit above maxMessageSize is kept, for each chunk
        long limit = 256L * 1024 * 1024;
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(limit, maxMessageSize, 1)).isEqualTo(limit);
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(limit, maxMessageSize, 3)).isEqualTo(3 * limit);
        // no limit stays no limit, and the product doesn't overflow
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(0, maxMessageSize, 3)).isZero();
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(-1, maxMessageSize, 3)).isEqualTo(-1);
        assertThat(ConsumerImpl.effectiveMaxMessageUncompressedSize(Long.MAX_VALUE / 2, maxMessageSize, 3))
                .isEqualTo(Long.MAX_VALUE);
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesAckTimeoutIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> expired = createQueuedMessage(new MessageIdImpl(1, 10, -1));
        MessageImpl<byte[]> remaining = createQueuedMessage(new MessageIdImpl(1, 11, -1));
        consumer.incomingMessages.add(expired);
        consumer.incomingMessages.add(remaining);

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(new MessageIdImpl(1, 10, -1)));

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(remaining);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
        verify(expired).release();
        verify(remaining, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesPartitionedAndBatchedAckTimeoutIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> batch0 = createQueuedMessage(new BatchMessageIdImpl(2, 20, 3, 0));
        MessageImpl<byte[]> batch1 = createQueuedMessage(new BatchMessageIdImpl(2, 20, 3, 1));
        MessageImpl<byte[]> nextEntry = createQueuedMessage(new MessageIdImpl(2, 21, 3));
        consumer.incomingMessages.add(batch0);
        consumer.incomingMessages.add(batch1);
        consumer.incomingMessages.add(nextEntry);

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(new BatchMessageIdImpl(2, 20, 3, 1)));

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(nextEntry);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 2);
        verify(batch0).release();
        verify(batch1).release();
        verify(nextEntry, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesNegativeAckIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> nacked = createQueuedMessage(new MessageIdImpl(3, 30, 0));
        MessageImpl<byte[]> remaining = createQueuedMessage(new MessageIdImpl(3, 31, 0));
        consumer.incomingMessages.add(nacked);
        consumer.incomingMessages.add(remaining);

        // NegativeAcksTracker used to rebuild message IDs with a placeholder partition index.
        MessageId nackedId = new MessageIdImpl(3, 30, -2);
        consumer.redeliverUnacknowledgedMessages(Collections.singleton(nackedId));

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(remaining);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
        verify(nacked).release();
        verify(remaining, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesChunkedMessageIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(
                new MessageIdImpl(4, 40, 0), new MessageIdImpl(4, 42, 0));
        MessageImpl<byte[]> chunked = createQueuedMessage(chunkedId);
        MessageImpl<byte[]> remaining = createQueuedMessage(new MessageIdImpl(4, 43, 0));
        consumer.incomingMessages.add(chunked);
        consumer.incomingMessages.add(remaining);

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(chunkedId));

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(remaining);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
        verify(chunked).release();
        verify(remaining, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesExpandedChunkedAckTimeoutIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(
                new MessageIdImpl(4, 40, 0), new MessageIdImpl(4, 42, 0));
        MessageImpl<byte[]> chunked = createQueuedMessage(chunkedId);
        MessageImpl<byte[]> remaining = createQueuedMessage(new MessageIdImpl(4, 43, 0));
        consumer.incomingMessages.add(chunked);
        consumer.incomingMessages.add(remaining);

        // UnAckedMessageTracker expands chunked messages into individual chunk MessageIdImpls
        Set<MessageId> expandedChunkIds = Set.of(
                new MessageIdImpl(4, 40, 0),
                new MessageIdImpl(4, 41, 0),
                new MessageIdImpl(4, 42, 0));
        consumer.redeliverUnacknowledgedMessages(expandedChunkIds);

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(remaining);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
        verify(chunked).release();
        verify(remaining, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueMatchesTopicMessageIds() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> expired = createQueuedMessage(new MessageIdImpl(5, 50, 0));
        MessageImpl<byte[]> remaining = createQueuedMessage(new MessageIdImpl(5, 51, 0));
        consumer.incomingMessages.add(expired);
        consumer.incomingMessages.add(remaining);

        MessageId topicMessageId = new TopicMessageIdImpl(PERSISTENT_TOPIC, new MessageIdImpl(5, 50, 0));
        consumer.redeliverUnacknowledgedMessages(Collections.singleton(topicMessageId));

        assertThat(consumer.incomingMessages.size()).isEqualTo(1);
        assertThat(consumer.incomingMessages.peek()).isSameAs(remaining);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits + 1);
        verify(expired).release();
        verify(remaining, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueStopsAtNonMatchingHead() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> head = createQueuedMessage(new MessageIdImpl(6, 60, -1));
        MessageImpl<byte[]> behindHead = createQueuedMessage(new MessageIdImpl(6, 61, -1));
        consumer.incomingMessages.add(head);
        consumer.incomingMessages.add(behindHead);

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(new MessageIdImpl(6, 61, -1)));

        assertThat(consumer.incomingMessages.size()).isEqualTo(2);
        assertThat(consumer.incomingMessages.peek()).isSameAs(head);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits);
        verify(head, never()).release();
        verify(behindHead, never()).release();
    }

    @Test
    public void testRemoveExpiredMessagesFromQueueSkipsNonPersistentTopic() {
        setupReadySharedConsumer(topic);
        int initialPermits = consumer.getAvailablePermits();
        MessageImpl<byte[]> first = createQueuedMessage(new MessageIdImpl(0, 0, -1));
        MessageImpl<byte[]> second = createQueuedMessage(new MessageIdImpl(0, 0, -1));
        consumer.incomingMessages.add(first);
        consumer.incomingMessages.add(second);

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(new MessageIdImpl(0, 0, -1)));

        assertThat(consumer.incomingMessages.size()).isEqualTo(2);
        assertThat(consumer.getAvailablePermits()).isEqualTo(initialPermits);
        verify(first, never()).release();
        verify(second, never()).release();
    }

    /**
     * Issue #28171: when a retry-letter or dead-letter send fails, ConsumerImpl requests redelivery with the
     * unexpanded {@link ChunkMessageIdImpl} of the message. That id carries the ledger and entry of the last
     * chunk only; the positions of the other chunks are known only through unAckedChunkedMessageIdSequenceMap.
     * The redelivery request must cover every chunk of the message, otherwise the broker redelivers a single
     * chunk that the consumer cannot reassemble and drops as an unexpected chunk.
     */
    @Test
    public void testRedeliverUnacknowledgedMessagesRequestsAllChunksOfChunkedMessageId() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);

        // The three chunks of one chunked message, registered exactly the way messageReceived registers them
        // after assembly: keyed by the first/last chunk id, valued with every chunk id.
        MessageIdImpl[] chunkIds = {
                new MessageIdImpl(4, 40, 0),
                new MessageIdImpl(4, 41, 0),
                new MessageIdImpl(4, 42, 0),
        };
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(chunkIds[0], chunkIds[chunkIds.length - 1]);
        consumer.unAckedChunkedMessageIdSequenceMap.put(chunkedId, chunkIds);

        List<BaseCommand> writtenCommands = captureWrittenCommands();

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(chunkedId));

        assertRedeliveryRequestsAllChunks(writtenCommands);
    }

    /**
     * A partitioned or multi-topic consumer hands the partition consumer a {@link TopicMessageIdImpl} that wraps the
     * chunked message id. It shares the hash and equality of the id it wraps, so the chunk sequence is found too.
     */
    @Test
    public void testRedeliverUnacknowledgedMessagesRequestsAllChunksOfTopicMessageId() {
        setupReadySharedConsumer(PERSISTENT_TOPIC);
        MessageIdImpl[] chunkIds = {
                new MessageIdImpl(4, 40, 0),
                new MessageIdImpl(4, 41, 0),
                new MessageIdImpl(4, 42, 0),
        };
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(chunkIds[0], chunkIds[chunkIds.length - 1]);
        consumer.unAckedChunkedMessageIdSequenceMap.put(chunkedId, chunkIds);
        List<BaseCommand> writtenCommands = captureWrittenCommands();

        consumer.redeliverUnacknowledgedMessages(
                Collections.singleton(new TopicMessageIdImpl(PERSISTENT_TOPIC, chunkedId)));

        assertRedeliveryRequestsAllChunks(writtenCommands);
    }

    /**
     * When the dead-letter send succeeds but its acknowledgement fails with ack receipts enabled, the acknowledgement
     * has already removed the chunk sequence by the time the redelivery request is built.
     */
    @Test
    @SuppressWarnings({"rawtypes", "unchecked"})
    public void testRedeliverAfterFailedDeadLetterAcknowledgementRequestsAllChunks() {
        consumerConf = new ConsumerConfigurationData<>();
        consumerConf.setSubscriptionType(SubscriptionType.Shared);
        consumerConf.setAckReceiptEnabled(true);
        consumerConf.setAcknowledgementsGroupTimeMicros(0);
        consumerConf.setDeadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(1).build());
        createConsumer(consumerConf, PERSISTENT_TOPIC, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        doReturn(CompletableFuture.failedFuture(new PulsarClientException("Controlled ack failure")))
                .when(cnx).newAckForReceipt(any(ByteBuf.class), anyLong());
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);

        // The dead-letter producer exists, there is nothing left to send, and only the acknowledgement fails.
        ProducerBuilderImpl<byte[]> producerBuilder = mock(ProducerBuilderImpl.class, Mockito.RETURNS_SELF);
        Producer<byte[]> producer = mock(Producer.class);
        when(producerBuilder.createAsync()).thenReturn(CompletableFuture.completedFuture(producer));
        doReturn(producerBuilder).when(consumer.getClient()).newProducer(any(Schema.class));

        MessageIdImpl[] chunkIds = {
                new MessageIdImpl(4, 40, 0),
                new MessageIdImpl(4, 41, 0),
                new MessageIdImpl(4, 42, 0),
        };
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(chunkIds[0], chunkIds[chunkIds.length - 1]);
        consumer.unAckedChunkedMessageIdSequenceMap.put(chunkedId, chunkIds);
        consumer.getPossibleSendToDeadLetterTopicMessages().put(chunkedId, new ArrayList<>());
        List<BaseCommand> writtenCommands = captureWrittenCommands();

        consumer.redeliverUnacknowledgedMessages(Collections.singleton(chunkedId));

        // The dead-letter processing continues on the consumer's internal executor.
        Awaitility.await().untilAsserted(() -> assertThat(writtenCommands).hasSize(1));
        assertThat(consumer.unAckedChunkedMessageIdSequenceMap)
                .as("the failed acknowledgement has removed the chunk sequence").isEmpty();
        assertRedeliveryRequestsAllChunks(writtenCommands);
    }

    /** Capture the commands the consumer writes to its broker connection. */
    private List<BaseCommand> captureWrittenCommands() {
        List<BaseCommand> writtenCommands = new ArrayList<>();
        ChannelHandlerContext ctx = consumer.getClientCnx().ctx();
        ChannelFuture succeededFuture = mock(ChannelFuture.class);
        when(succeededFuture.isSuccess()).thenReturn(true);
        Answer<ChannelFuture> capture = invocation -> {
            ByteBuf buf = invocation.getArgument(0);
            try {
                buf.skipBytes(Integer.BYTES);
                int size = (int) buf.readUnsignedInt();
                BaseCommand command = new BaseCommand();
                command.parseFrom(buf, size);
                writtenCommands.add(command);
            } finally {
                buf.release();
            }
            return succeededFuture;
        };
        doAnswer(capture).when(ctx).writeAndFlush(any(ByteBuf.class), any());
        doAnswer(capture).when(ctx).writeAndFlush(any(ByteBuf.class));
        doAnswer(capture).when(ctx).write(any(ByteBuf.class));
        return writtenCommands;
    }

    private static void assertRedeliveryRequestsAllChunks(List<BaseCommand> writtenCommands) {
        assertThat(writtenCommands).hasSize(1);
        BaseCommand command = writtenCommands.get(0);
        assertThat(command.getType()).isEqualTo(BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES);
        List<MessageIdData> requestedIds = command.getRedeliverUnacknowledgedMessages().getMessageIdsList();
        assertThat(requestedIds)
                .as("the redelivery request must cover every chunk, not only the last chunk the id carries")
                .extracting(id -> id.getLedgerId() + ":" + id.getEntryId())
                .containsExactlyInAnyOrder("4:40", "4:41", "4:42");
    }

    @DataProvider
    public static Object[][] startMessageIdInclusive() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "startMessageIdInclusive", timeOut = 30000)
    public void testPayloadProcessorHonorsStartMessageId(boolean inclusive) throws Exception {
        consumerConf.setPayloadProcessor(MessagePayloadProcessor.DEFAULT);
        consumerConf.setResetIncludeHead(inclusive);
        consumer = ConsumerImpl.newConsumerImpl(consumer.client, PERSISTENT_TOPIC, consumerConf,
                executorProvider, -1, false, new CompletableFuture<>(), new MessageIdImpl(1L, 2L, -1),
                Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);

        deliverSingleMessage(cnx, 2L);
        assertThat(consumer.getAvailablePermits())
                .as("only a skipped message should return its permit before it is received")
                .isEqualTo(inclusive ? 0 : 1);
        deliverSingleMessage(cnx, 3L);

        if (inclusive) {
            assertThat(consumer.receive().getMessageId()).isEqualTo(new MessageIdImpl(1L, 2L, -1));
        }
        assertThat(consumer.receive().getMessageId())
                .as("the message at the start position should be delivered only if the start is inclusive")
                .isEqualTo(new MessageIdImpl(1L, 3L, -1));
    }

    private void deliverSingleMessage(ClientCnx cnx, long entryId) {
        deliverSingleMessage(cnx, entryId, null);
    }

    private void deliverSingleMessage(ClientCnx cnx, long entryId, Long consumerEpoch) {
        MessageMetadata md = new MessageMetadata()
                .setProducerName("p").setSequenceId(entryId).setPublishTime(System.currentTimeMillis());
        ByteBuf headersAndPayload = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, md,
                Unpooled.EMPTY_BUFFER);
        CommandMessage cmd = chunkCommand(entryId);
        if (consumerEpoch != null) {
            cmd.setConsumerEpoch(consumerEpoch);
        }
        try {
            consumer.messageReceived(cmd, headersAndPayload, cnx);
        } finally {
            headersAndPayload.release();
        }
    }

    private void setupReadySharedConsumer(String topicName) {
        setupReadySharedConsumer(topicName, new ConsumerConfigurationData<>());
    }

    private void setupReadySharedConsumer(String topicName, ConsumerConfigurationData<byte[]> conf) {
        consumerConf = conf;
        consumerConf.setSubscriptionType(SubscriptionType.Shared);
        createConsumer(consumerConf, topicName, null, Schema.BYTES);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
    }

    private void setupDirectSharedConsumer(String topicName, ConsumerConfigurationData<byte[]> conf) {
        setupDirectConsumer(topicName, conf, SubscriptionType.Shared);
    }

    private TransactionCoordinatorClientImpl setupDirectConsumer(
            String topicName, ConsumerConfigurationData<byte[]> conf, SubscriptionType subscriptionType) {
        cleanup();
        ExecutorService directExecutor = MoreExecutors.newDirectExecutorService();
        ExecutorProvider directExecutorProvider = mock(ExecutorProvider.class);
        when(directExecutorProvider.getExecutor()).thenReturn(directExecutor);
        when(directExecutorProvider.getExecutor(any())).thenReturn(directExecutor);
        when(directExecutorProvider.getExecutor(any(byte[].class))).thenReturn(directExecutor);
        PulsarClientImpl client = ClientTestFixtures.createPulsarClientMock(directExecutorProvider, directExecutor);
        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenReturn(mock(Timeout.class));
        when(client.getTimer()).thenReturn(timer);
        TransactionCoordinatorClientImpl coordinator = mock(TransactionCoordinatorClientImpl.class);
        when(client.getTransactionCoordinatorClient()).thenReturn(coordinator);
        when(coordinator.addSubscriptionToTxnAsync(any(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(coordinator.commitAsync(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(coordinator.abortAsync(any())).thenReturn(CompletableFuture.completedFuture(null));
        ClientConfigurationData clientConf = client.getConfiguration();
        clientConf.setOperationTimeoutMs(100);
        clientConf.setStatsIntervalSeconds(0);
        clientConf.setEnableTransaction(true);
        consumerConf = conf;
        consumerConf.setSubscriptionType(subscriptionType);
        consumerConf.setSubscriptionName("test-sub");
        consumer = ConsumerImpl.newConsumerImpl(client, topicName, consumerConf,
                directExecutorProvider, -1, false, new CompletableFuture<>(), null, Schema.BYTES, null, true);
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        doReturn(Commands.getCurrentProtocolVersion()).when(cnx).getRemoteEndpointProtocolVersion();
        consumer.setClientCnx(cnx);
        consumer.setState(HandlerState.State.Ready);
        return coordinator;
    }

    private TransactionImpl newTransaction(TransactionCoordinatorClientImpl coordinator, long leastBits)
            throws Exception {
        TxnID txnId = new TxnID(7L, leastBits);
        when(coordinator.newTransactionAsync(anyLong(), any(TimeUnit.class)))
                .thenReturn(CompletableFuture.completedFuture(txnId));
        return (TransactionImpl) new TransactionBuilderImpl(consumer.client, coordinator)
                .build().get(5, TimeUnit.SECONDS);
    }

    private List<CommandAck> captureTransactionAcks(Supplier<CompletableFuture<Void>> receiptSupplier) {
        List<CommandAck> txnAcks = new ArrayList<>();
        ClientCnx cnx = consumer.getClientCnx();
        doAnswer(invocation -> {
            ByteBuf buf = invocation.getArgument(0);
            try {
                buf.skipBytes(Integer.BYTES);
                int size = (int) buf.readUnsignedInt();
                BaseCommand command = new BaseCommand();
                command.parseFrom(buf, size);
                command.materialize();
                txnAcks.add(command.getAck());
            } finally {
                buf.release();
            }
            return receiptSupplier.get();
        }).when(cnx).newAckForReceipt(any(ByteBuf.class), anyLong());
        return txnAcks;
    }

    private static void assertTransactionAckEntry(MessageIdData msgId, long ledgerId, long entryId,
                                                  long... expectedAckSet) {
        assertThat(msgId.getLedgerId()).isEqualTo(ledgerId);
        assertThat(msgId.getEntryId()).isEqualTo(entryId);
        assertThat(msgId.getAckSetsCount()).isEqualTo(expectedAckSet.length);
        for (int i = 0; i < expectedAckSet.length; i++) {
            assertThat(msgId.getAckSetAt(i)).isEqualTo(expectedAckSet[i]);
        }
    }

    @SuppressWarnings("unchecked")
    private static MessageImpl<byte[]> createQueuedMessage(MessageId messageId) {
        MessageImpl<byte[]> message = mock(MessageImpl.class);
        when(message.getMessageId()).thenReturn(messageId);
        when(message.size()).thenReturn(0);
        return message;
    }

    private static byte[] serializeSingleBatchEntry(String payloadText) {
        return serializeSingleBatchEntry(payloadText, false);
    }

    private static byte[] serializeSingleBatchEntry(String payloadText, boolean compactedOut) {
        ByteBuf entry = Unpooled.buffer();
        ByteBuf payload = Unpooled.copiedBuffer(payloadText, StandardCharsets.UTF_8);
        try {
            SingleMessageMetadata smm = new SingleMessageMetadata();
            if (compactedOut) {
                smm.setCompactedOut(true);
            }
            Commands.serializeSingleMessageInBatchWithPayload(smm, payload, entry);
            byte[] bytes = new byte[entry.readableBytes()];
            entry.readBytes(bytes);
            return bytes;
        } finally {
            payload.release();
            entry.release();
        }
    }

    private static byte[] concatByteArrays(byte[]... chunks) {
        int totalLength = 0;
        for (byte[] chunk : chunks) {
            totalLength += chunk.length;
        }
        byte[] result = new byte[totalLength];
        int offset = 0;
        for (byte[] chunk : chunks) {
            System.arraycopy(chunk, 0, result, offset, chunk.length);
            offset += chunk.length;
        }
        return result;
    }

    private void deliverValidMessage(ClientCnx cnx, long ledgerId, long entryId, String payloadText) {
        MessageMetadata validMetadata = new MessageMetadata()
                .setProducerName("test-producer")
                .setSequenceId(entryId)
                .setPublishTime(System.currentTimeMillis());
        ByteBuf validPayload = Unpooled.copiedBuffer(payloadText, StandardCharsets.UTF_8);
        ByteBuf validFrame;
        try {
            validFrame = Commands.serializeMetadataAndPayload(
                    Commands.ChecksumType.Crc32c, validMetadata, validPayload);
        } finally {
            validPayload.release();
        }
        CommandMessage validCmd = new CommandMessage().setConsumerId(consumer.consumerId);
        validCmd.setMessageId().setLedgerId(ledgerId).setEntryId(entryId);
        try {
            consumer.messageReceived(validCmd, validFrame, cnx);
        } finally {
            validFrame.release();
        }
    }

    private void deliverBatchFrameAndAssertReleased(ClientCnx cnx, long ledgerId, long entryId,
                                                    int numMessagesInBatch, byte[] payloadBytes, String description,
                                                    long... ackSet) {
        deliverBatchFrameAndAssertReleased(cnx, ledgerId, entryId, numMessagesInBatch, payloadBytes, 0,
                description, ackSet);
    }

    private void deliverBatchFrameAndAssertReleased(ClientCnx cnx, long ledgerId, long entryId,
                                                    int numMessagesInBatch, byte[] payloadBytes, int redeliveryCount,
                                                    String description, long... ackSet) {
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("test-producer")
                .setSequenceId(entryId)
                .setPublishTime(System.currentTimeMillis())
                .setNumMessagesInBatch(numMessagesInBatch);
        ByteBuf payloadBuf = Unpooled.wrappedBuffer(payloadBytes);
        ByteBuf frame;
        try {
            frame = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payloadBuf);
        } finally {
            payloadBuf.release();
        }
        CommandMessage cmd = new CommandMessage().setConsumerId(consumer.consumerId);
        cmd.setMessageId().setLedgerId(ledgerId).setEntryId(entryId);
        if (redeliveryCount > 0) {
            cmd.setRedeliveryCount(redeliveryCount);
        }
        for (long ackWord : ackSet) {
            cmd.addAckSet(ackWord);
        }
        try {
            consumer.messageReceived(cmd, frame, cnx);
            assertThat(frame.refCnt())
                    .as("consumer must leave only the caller's frame reference after discarding corrupted batch (%s)",
                            description)
                    .isEqualTo(1);
        } finally {
            frame.release();
        }
        assertThat(frame.refCnt()).as("frame buffer fully released (%s)", description).isZero();
    }

    private Message<byte[]> receiveAndAssertPayload(String expectedPayload, String description) throws Exception {
        Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(msg).as("received message (%s)", description).isNotNull();
        assertThat(new String(msg.getData(), StandardCharsets.UTF_8))
                .as("received message payload (%s)", description)
                .isEqualTo(expectedPayload);
        return msg;
    }

    private void assertReceivesPayload(String expectedPayload, String description) throws Exception {
        Message<byte[]> msg = receiveAndAssertPayload(expectedPayload, description);
        msg.release();
    }

    private static void assertBatchDeserializeErrorAck(CommandAck ack, long ledgerId, long entryId,
                                                       long... expectedAckSet) {
        assertThat(ack.getAckType()).isEqualTo(AckType.Individual);
        assertThat(ack.getValidationError()).isEqualTo(ValidationError.BatchDeSerializeError);
        assertThat(ack.getMessageIdsCount()).isEqualTo(1);
        MessageIdData msgId = ack.getMessageIdAt(0);
        assertThat(msgId.getLedgerId()).isEqualTo(ledgerId);
        assertThat(msgId.getEntryId()).isEqualTo(entryId);
        assertThat(msgId.getAckSetsCount()).isEqualTo(expectedAckSet.length);
        for (int i = 0; i < expectedAckSet.length; i++) {
            assertThat(msgId.getAckSetAt(i)).isEqualTo(expectedAckSet[i]);
        }
    }

    private static void assertWholeEntryIndividualAck(CommandAck ack, long ledgerId, long entryId) {
        assertThat(ack.getAckType()).isEqualTo(AckType.Individual);
        assertThat(ack.hasValidationError()).isFalse();
        assertThat(ack.getMessageIdsCount()).isEqualTo(1);
        MessageIdData msgId = ack.getMessageIdAt(0);
        assertThat(msgId.getLedgerId()).isEqualTo(ledgerId);
        assertThat(msgId.getEntryId()).isEqualTo(entryId);
        assertThat(msgId.getAckSetsCount()).isZero();
    }

    @DataProvider
    public Object[][] cryptoDiscardBatches() {
        return new Object[][] {
                {true, new long[]{1L << 9}, 1},
                {false, new long[]{0b1010}, 2},
                {false, new long[0], 10}
        };
    }

    @Test(dataProvider = "cryptoDiscardBatches")
    public void testCryptoDiscardReturnsChargedPermits(boolean withKeyReader, long[] ackSet, int expectedPermits) {
        consumerConf.setCryptoFailureAction(ConsumerCryptoFailureAction.DISCARD);
        consumerConf.setBatchIndexAckEnabled(true);
        consumerConf.setReceiverQueueSize(2); // Flush even a single returned permit.
        if (withKeyReader) {
            consumerConf.setCryptoKeyReader(mock(CryptoKeyReader.class));
            consumerConf.setMessageCrypto(mock(MessageCrypto.class)); // decrypt returns false
        }
        setupReadySharedConsumer(PERSISTENT_TOPIC, consumerConf);
        List<BaseCommand> commands = captureWrittenCommands();
        MessageMetadata metadata = new MessageMetadata().setProducerName("producer").setSequenceId(1)
                .setPublishTime(1).setNumMessagesInBatch(10);
        metadata.addEncryptionKey().setKey("key").setValue(new byte[]{1});
        CommandMessage cmd = new CommandMessage().setConsumerId(consumer.consumerId);
        cmd.setMessageId().setLedgerId(1).setEntryId(1);
        for (long word : ackSet) {
            cmd.addAckSet(word);
        }
        @Cleanup("release")
        ByteBuf payload = Unpooled.wrappedBuffer(new byte[]{1});
        @Cleanup("release")
        ByteBuf frame = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        consumer.messageReceived(cmd, frame, consumer.getClientCnx());

        assertThat(commands).extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.FLOW);
        assertThat(commands.get(0).getAck().getValidationError()).isEqualTo(ValidationError.DecryptionError);
        assertThat(commands.get(1).getFlow().getMessagePermits()).isEqualTo(expectedPermits);
    }

    @DataProvider
    public Object[][] cryptoFailurePermits() {
        return new Object[][] {
                {1, 0L, 10000L, 1},
                {5, 0L, 0L, 5},
                {5, 0x14L, 10000L, 2} // Only indexes 2 and 4 are outstanding.
        };
    }

    @Test(dataProvider = "cryptoFailurePermits")
    public void testCryptoFailureFailReturnsPermitsWithoutAcking(
            int batchSize, long ackSet, long ackTimeoutMillis, int expectedPermits) {
        consumerConf.setCryptoFailureAction(ConsumerCryptoFailureAction.FAIL);
        consumerConf.setReceiverQueueSize(2);
        consumerConf.setAckTimeoutMillis(ackTimeoutMillis);
        setupReadySharedConsumer(PERSISTENT_TOPIC, consumerConf);
        List<BaseCommand> writtenCommands = captureWrittenCommands();

        MessageMetadata metadata = new MessageMetadata().setProducerName("p").setSequenceId(0).setPublishTime(1);
        metadata.addEncryptionKey().setKey("key").setValue(new byte[]{1});
        if (batchSize > 1) {
            metadata.setNumMessagesInBatch(batchSize);
        }
        CommandMessage cmd = new CommandMessage().setConsumerId(consumer.consumerId);
        cmd.setMessageId().setLedgerId(1).setEntryId(2);
        if (ackSet != 0) {
            cmd.addAckSet(ackSet);
        }
        @Cleanup("release")
        ByteBuf frame = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata,
                Unpooled.EMPTY_BUFFER);
        consumer.messageReceived(cmd, frame, consumer.getClientCnx());

        assertThat(writtenCommands).extracting(BaseCommand::getType).containsExactly(BaseCommand.Type.FLOW);
        assertThat(writtenCommands.get(0).getFlow().getMessagePermits()).isEqualTo(expectedPermits);
        assertThat(consumer.getUnAckedMessageTracker().contains(new MessageIdImpl(1, 2, -1)))
                .isEqualTo(ackTimeoutMillis > 0);
    }

    @DataProvider
    public Object[][] corruptedBatchCases() {
        return new Object[][] {
                {"empty batch payload", null, 1, 1},
                {"zero numMessagesInBatch", null, 0, 0},
                {"negative numMessagesInBatch", null, -1, 0},
                {"default payload processor empty batch payload", MessagePayloadProcessor.DEFAULT, 1, 1},
                {"default payload processor zero numMessagesInBatch", MessagePayloadProcessor.DEFAULT, 0, 0},
                {"default payload processor negative numMessagesInBatch", MessagePayloadProcessor.DEFAULT, -1, 0}
        };
    }

    @Test(dataProvider = "corruptedBatchCases", timeOut = 10000)
    public void testCorruptedBatchIsDiscardedAndConsumerContinuesReceiving(
            String description, MessagePayloadProcessor payloadProcessor, int numMessagesInBatch,
            int expectedReturnedPermits) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setPayloadProcessor(payloadProcessor);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        deliverBatchFrameAndAssertReleased(cnx, 10L, 20L, numMessagesInBatch, new byte[0], description);

        assertThat(writtenCommands).as("discard ack written (%s)", description).hasSize(1);
        assertThat(writtenCommands.get(0).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 10L, 20L);
        assertThat(consumer.getAvailablePermits())
                .as("permits returned on corrupted batch discard (%s)", description)
                .isEqualTo(initialPermits + expectedReturnedPermits);

        deliverValidMessage(cnx, 10L, 21L, "after-corrupted");
        assertReceivesPayload("after-corrupted", description);
    }

    @DataProvider
    public Object[][] payloadProcessorModes() {
        return new Object[][] {
                {"standard batch path", null},
                {"default payload processor", MessagePayloadProcessor.DEFAULT}
        };
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testSkipRedeliveredBatchWithPendingAcknowledgments(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setPayloadProcessor(payloadProcessor);
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.MINUTES.toMicros(1));
        setupDirectSharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        byte[] batch = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 12L, 30L, 2, batch, description);
        @Cleanup("release")
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        consumer.acknowledge(first);
        receiveAndAssertPayload("second", description).release();

        int permits = consumer.getAvailablePermits();
        deliverBatchFrameAndAssertReleased(cnx, 12L, 30L, 2, batch, 1, description);
        assertThat(consumer.getAvailablePermits() - permits)
                .as("permit returned for acknowledged duplicate").isEqualTo(1);
        receiveAndAssertPayload("second", description).release();
        assertThat(consumer.numMessagesInQueue()).as("unacknowledged message redelivered").isZero();
    }

    @DataProvider
    public Object[][] sparseRedeliveryProcessorModes() {
        return new Object[][] {
                {"standard batch path", null},
                {"default payload processor", MessagePayloadProcessor.DEFAULT},
                {"delegating payload processor", new MessagePayloadProcessor() {
                    @Override
                    public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                            java.util.function.Consumer<Message<T>> messageConsumer) throws Exception {
                        MessagePayloadProcessor.DEFAULT.process(payload, context, schema, messageConsumer);
                    }
                }}
        };
    }

    @DataProvider
    public Object[][] truncatedBatchModes() {
        return new Object[][] {
                {"standard batch path, batch-index ack enabled", null, true},
                {"standard batch path, batch-index ack disabled", null, false},
                {"default payload processor, batch-index ack enabled", MessagePayloadProcessor.DEFAULT, true},
                {"default payload processor, batch-index ack disabled", MessagePayloadProcessor.DEFAULT, false}
        };
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testTruncatedMultiMessageBatchPreservesDeliveredPrefixAndReturnsPermits(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(10);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();

        // Batch claims 10 messages, but only 1 valid message is serialized before the payload ends.
        deliverBatchFrameAndAssertReleased(cnx, 12L, 30L, 10, serializeSingleBatchEntry("first"), description);

        if (batchIndexAckEnabled) {
            // Partial ACK keeps index 0 outstanding (0x01); FLOW(9) returns the 9 undelivered permits.
            assertThat(writtenCommands).as("partial discard ack and flow written (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.FLOW);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 12L, 30L, 0x01L);
            assertThat(writtenCommands.get(1).getFlow().getMessagePermits())
                    .as("all 9 undelivered permits returned via FLOW (%s)", description)
                    .isEqualTo(9);
        } else {
            // Whole-entry ACK must be deferred until the delivered prefix message is acknowledged.
            assertThat(writtenCommands).as("only flow written before prefix ack (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.FLOW);
            assertThat(writtenCommands.get(0).getFlow().getMessagePermits())
                    .as("all 9 undelivered permits returned via FLOW (%s)", description)
                    .isEqualTo(9);
        }
        assertThat(consumer.getAvailablePermits()).isZero();

        int commandsBeforeAppAck = writtenCommands.size();
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        try {
            assertThat(consumer.getAvailablePermits())
                    .as("10th permit accounted for after receiving the 1 valid message (%s)", description)
                    .isEqualTo(1);
            assertThat(writtenCommands)
                    .as("no whole-entry ack sent before application acknowledges prefix (%s)", description)
                    .hasSize(commandsBeforeAppAck);
            consumer.acknowledge(first);
        } finally {
            first.release();
        }

        assertThat(writtenCommands)
                .as("acknowledging the delivered prefix completes the entry (%s)", description)
                .hasSize(commandsBeforeAppAck + 1);
        assertThat(writtenCommands.get(commandsBeforeAppAck).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(commandsBeforeAppAck).getAck(), 12L, 30L);

        deliverValidMessage(cnx, 12L, 31L, "after-truncated-batch");
        assertReceivesPayload("after-truncated-batch", description);
    }

    @Test(dataProvider = "sparseRedeliveryProcessorModes", timeOut = 10000)
    public void testSparseRedeliveryReturnsOnlyChargedPermits(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        int initialPermits = consumer.getAvailablePermits();

        byte[] payload = concatByteArrays(
                serializeSingleBatchEntry("m0"),
                serializeSingleBatchEntry("m1"),
                serializeSingleBatchEntry("m2"),
                serializeSingleBatchEntry("m3"),
                serializeSingleBatchEntry("m4"));
        // The broker charges one permit because only index 4 is still unacknowledged.
        deliverBatchFrameAndAssertReleased(consumer.getClientCnx(), 13L, 40L, 5, payload, 1, description, 0x10L);

        assertReceivesPayload("m4", description);
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("permits returned after receiving the only unacknowledged index (%s)", description)
                .isEqualTo(1);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testSparseRedeliveryTruncatedBatchDoesNotOverCreditPermits(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // Five-message batch with ack_set = 0x10 (indexes 0-3 already acked, only index 4 unacked -> 1 permit charged)
        // and four complete records followed by a truncated fifth record.
        byte[] payload = concatByteArrays(
                serializeSingleBatchEntry("m0"),
                serializeSingleBatchEntry("m1"),
                serializeSingleBatchEntry("m2"),
                serializeSingleBatchEntry("m3"),
                new byte[] {0x00, 0x01});
        deliverBatchFrameAndAssertReleased(cnx, 13L, 40L, 5, payload, description, 0x10L);

        assertThat(writtenCommands).as("whole-entry discard ack written (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 13L, 40L);
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("returned permits must not exceed the 1 permit charged by broker (%s)", description)
                .isEqualTo(1);
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.numMessagesInQueue())
                .as("no already-acked or truncated messages enqueued (%s)", description)
                .isZero();

        deliverValidMessage(cnx, 13L, 41L, "after-sparse-truncated");
        assertReceivesPayload("after-sparse-truncated", description);
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testSparseRedeliveryTruncatedBatchPreservesDeliveredMessageAndPermits(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // Five-message batch with ack_set = 0x14 (indexes 2 and 4 unacked -> 2 permits charged).
        // Index 2 is delivered, indexes 0, 1, 3 are already acked, and index 4 is truncated.
        byte[] payload = concatByteArrays(
                serializeSingleBatchEntry("m0"),
                serializeSingleBatchEntry("m1"),
                serializeSingleBatchEntry("m2"),
                serializeSingleBatchEntry("m3"),
                new byte[] {0x00, 0x01});
        deliverBatchFrameAndAssertReleased(cnx, 14L, 50L, 5, payload, description, 0x14L);

        if (batchIndexAckEnabled) {
            assertThat(writtenCommands).as("partial discard ack keeps index 2 outstanding (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 14L, 50L, 0x04L);
        } else {
            assertThat(writtenCommands)
                    .as("whole-entry ack deferred until index 2 is acknowledged (%s)", description)
                    .isEmpty();
        }
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("only the 1 undelivered unacked permit is returned on discard (%s)", description)
                .isEqualTo(1);

        int commandsBeforeAppAck = writtenCommands.size();
        Message<byte[]> msg2 = receiveAndAssertPayload("m2", description);
        try {
            assertThat(consumer.getAvailablePermits() - initialPermits)
                    .as("total permits returned after receiving index 2 equals 2 charged permits (%s)", description)
                    .isEqualTo(2);
            consumer.acknowledge(msg2);
        } finally {
            msg2.release();
        }

        assertThat(writtenCommands)
                .as("acknowledging index 2 emits whole-entry ack (%s)", description)
                .hasSize(commandsBeforeAppAck + 1);
        assertThat(writtenCommands.get(commandsBeforeAppAck).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(commandsBeforeAppAck).getAck(), 14L, 50L);
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testTruncatedBatchWithCompactedPrefixClearsSkippedIndexAndAvoidsDoublePermits(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // Three-message batch (3 permits charged): index 0 compacted out, index 1 delivered, index 2 truncated.
        byte[] payload = concatByteArrays(
                serializeSingleBatchEntry("compacted", true),
                serializeSingleBatchEntry("kept"));
        deliverBatchFrameAndAssertReleased(cnx, 15L, 60L, 3, payload, description);

        if (batchIndexAckEnabled) {
            assertThat(writtenCommands).as("partial discard ack clears compacted index 0 and tail 2 (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 15L, 60L, 0x02L);
        } else {
            assertThat(writtenCommands)
                    .as("whole-entry ack deferred until index 1 is acknowledged (%s)", description)
                    .isEmpty();
        }
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("compacted index 0 and truncated index 2 return 2 permits once without double-crediting (%s)",
                        description)
                .isEqualTo(2);

        int commandsBeforeAppAck = writtenCommands.size();
        Message<byte[]> kept = receiveAndAssertPayload("kept", description);
        try {
            assertThat(consumer.getAvailablePermits() - initialPermits)
                    .as("total permits returned equals 3 charged permits (%s)", description)
                    .isEqualTo(3);
            consumer.acknowledge(kept);
        } finally {
            kept.release();
        }

        assertThat(writtenCommands)
                .as("acknowledging index 1 completes entry because compacted index 0 was also cleared (%s)",
                        description)
                .hasSize(commandsBeforeAppAck + 1);
        assertThat(writtenCommands.get(commandsBeforeAppAck).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(commandsBeforeAppAck).getAck(), 15L, 60L);
    }

    @Test(timeOut = 10000)
    public void testPooledPayloadProcessorPreservesDeliveredIndexAfterImmediateRelease() throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPoolMessages(true);
        conf.setPayloadProcessor(MessagePayloadProcessor.DEFAULT);
        conf.setBatchIndexAckEnabled(true);
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupDirectSharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // With direct executors, receiveAsync completes and recycles the pooled MessageImpl synchronously during
        // executeNotifyCallback, before the payload processor callback resumes.
        AtomicReference<MessageId> deliveredId = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            deliveredId.set(msg.getMessageId());
            msg.release();
        });

        deliverBatchFrameAndAssertReleased(cnx, 16L, 70L, 3, serializeSingleBatchEntry("pooled-first"),
                "pooled immediate release");

        assertThat(deliveredId.get()).as("prefix message delivered before truncation").isNotNull();
        assertThat(writtenCommands).as("partial discard ack preserves index 0 after pooled recycle")
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 16L, 70L, 0x01L);
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("total permits returned equals 3 charged permits")
                .isEqualTo(3);

        consumer.acknowledge(deliveredId.get());
        assertThat(writtenCommands).as("acknowledging saved id completes entry").hasSize(2);
        assertThat(writtenCommands.get(1).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(1).getAck(), 16L, 70L);
    }

    @Test(timeOut = 10000)
    public void testCustomPayloadProcessorAsSingleMessageOnBatchDoesNotPrematurelyAck() throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setBatchIndexAckEnabled(true);
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setPayloadProcessor(new MessagePayloadProcessor() {
            @Override
            public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                    // Qualified because org.apache.pulsar.client.api.Consumer is imported above.
                                    java.util.function.Consumer<Message<T>> messageConsumer) {
                messageConsumer.accept(context.asSingleMessage(payload, schema));
                throw new IllegalStateException("corrupted custom tail");
            }
        });
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        deliverBatchFrameAndAssertReleased(cnx, 17L, 75L, 3,
                "single-from-batch".getBytes(StandardCharsets.UTF_8), "custom processor asSingleMessage on batch");

        assertThat(writtenCommands)
                .as("must not send whole-entry discard ack after delivering asSingleMessage")
                .isEmpty();
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("remaining 2 undelivered permits returned on failure")
                .isEqualTo(2);

        Message<byte[]> delivered = receiveAndAssertPayload("single-from-batch", "custom processor");
        try {
            assertThat(consumer.getAvailablePermits() - initialPermits)
                    .as("total permits returned equals 3 charged permits")
                    .isEqualTo(3);
            assertThat(writtenCommands).as("no ack written before application acknowledges").isEmpty();
            consumer.acknowledge(delivered);
        } finally {
            delivered.release();
        }

        assertThat(writtenCommands).as("application ack completes the entry").hasSize(1);
        assertThat(writtenCommands.get(0).getType()).isEqualTo(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 17L, 75L);
    }

    @DataProvider
    public static Object[][] failedCustomPayloadCases() {
        return new Object[][] {
                // ack set sent by the broker, unacknowledged indexes after the discard, returned permits
                {"first delivery, 1 permit charged", new long[0], 0x03L, 0},
                {"redelivery of indexes 1 and 2, 2 permits charged", new long[] {0x06L}, 0x02L, 1}
        };
    }

    @Test(dataProvider = "failedCustomPayloadCases", timeOut = 10000)
    public void testFailedCustomPayloadProcessorKeepsDeliveredMessagesOutstanding(
            String description, long[] ackSet, long expectedAckSet, int expectedReturnedPermits) throws Exception {
        // The entry has three messages, but its metadata does not have that number
        final int numMessages = 3;
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setBatchIndexAckEnabled(true);
        conf.setAcknowledgementsGroupTimeMicros(0);
        conf.setPayloadProcessor(new MessagePayloadProcessor() {
            @Override
            public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                    // Qualified because org.apache.pulsar.client.api.Consumer is imported above.
                                    java.util.function.Consumer<Message<T>> messageConsumer) {
                for (int i = 0; i < numMessages - 1; i++) {
                    messageConsumer.accept(context.getMessageAt(i, numMessages, payload, false, schema));
                }
                throw new IllegalStateException("corrupted custom tail");
            }
        });
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        deliverBatchFrameAndAssertReleased(cnx, 17L, 76L, 1, "custom".getBytes(StandardCharsets.UTF_8), description,
                ackSet);

        assertThat(writtenCommands).as("partial discard ack written (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 17L, 76L, expectedAckSet);
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("only charged permits of undelivered messages returned (%s)", description)
                .isEqualTo(expectedReturnedPermits);

        for (int i = 0; i < Long.bitCount(expectedAckSet); i++) {
            Message<byte[]> delivered = receiveAndAssertPayload("custom", description);
            try {
                consumer.acknowledge(delivered);
            } finally {
                delivered.release();
            }
        }
        assertThat(writtenCommands).as("one ack per delivered message (%s)", description)
                .hasSize(1 + Long.bitCount(expectedAckSet));
        assertWholeEntryIndividualAck(writtenCommands.get(writtenCommands.size() - 1).getAck(), 17L, 76L);
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testTruncatedBatchAcksWholeEntryAndClearsTrackerWhenPrefixAlreadyAcked(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupDirectSharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // Acknowledge index 0 synchronously during delivery while tail bits 1-9 are still set in ackSetInMessageId.
        AtomicBoolean trackedAfterPrefixAck = new AtomicBoolean(false);
        AtomicReference<Throwable> ackError = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                consumer.acknowledge(msg);
                trackedAfterPrefixAck.set(!consumer.getUnAckedMessageTracker().isEmpty());
            } catch (Throwable t) {
                ackError.set(t);
            } finally {
                msg.release();
            }
        });

        deliverBatchFrameAndAssertReleased(cnx, 18L, 80L, 10, serializeSingleBatchEntry("first"), description);

        assertThat(ackError.get()).as("prefix ack succeeded (%s)", description).isNull();
        assertThat(trackedAfterPrefixAck.get())
                .as("entry remains in unAckedMessageTracker after prefix ack while tail bits are still set (%s)",
                        description)
                .isTrue();
        assertThat(consumer.getUnAckedMessageTracker().isEmpty())
                .as("clearing tail empties ackSetInMessageId and removes entry from unAckedMessageTracker (%s)",
                        description)
                .isTrue();
        if (batchIndexAckEnabled) {
            assertThat(writtenCommands).as("prefix partial ack followed by whole-entry discard ack (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK, BaseCommand.Type.ACK);
            CommandAck prefixAck = writtenCommands.get(0).getAck();
            assertThat(prefixAck.hasValidationError()).isFalse();
            assertThat(prefixAck.getMessageIdAt(0).getAckSetsCount()).isEqualTo(1);
            assertThat(prefixAck.getMessageIdAt(0).getAckSetAt(0)).isEqualTo(0x3FEL);
            assertBatchDeserializeErrorAck(writtenCommands.get(1).getAck(), 18L, 80L);
        } else {
            assertThat(writtenCommands).as("whole-entry discard ack written once tail clears (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 18L, 80L);
        }
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("total permits returned equals 10 charged permits (%s)", description)
                .isEqualTo(10);
    }

    @Test(timeOut = 10000)
    public void testTruncatedBatchAtMaxRedeliverCountSkipsDlqCacheAndDelivery() throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setDeadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(2).build());
        conf.setAcknowledgementsGroupTimeMicros(0);
        setupReadySharedConsumer(PERSISTENT_TOPIC, conf);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        int initialPermits = consumer.getAvailablePermits();

        // At redeliveryCount == maxRedeliverCount, index 0 is buffered in pendingDeadLetterDeliveries before index 1
        // fails; neither DLQ caching nor delivery may run after discarding the truncated batch.
        deliverBatchFrameAndAssertReleased(cnx, 19L, 90L, 5, serializeSingleBatchEntry("dlq-candidate"), 2,
                "maxRedeliverCount truncated batch");

        assertThat(writtenCommands).as("whole-entry discard ack written")
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 19L, 90L);
        assertThat(consumer.getPossibleSendToDeadLetterTopicMessages())
                .as("truncated batch must not be cached for dead-letter processing")
                .isEmpty();
        consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertThat(consumer.numMessagesInQueue())
                .as("buffered pending dead-letter deliveries must not be delivered after discard")
                .isZero();
        assertThat(consumer.getAvailablePermits() - initialPermits)
                .as("all 5 charged permits returned when buffered prefix is discarded")
                .isEqualTo(5);

        deliverValidMessage(cnx, 19L, 91L, "after-dlq-truncated");
        assertReceivesPayload("after-dlq-truncated", "after dlq truncated batch");
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testPendingCumulativeTransactionAckDoesNotTriggerWholeEntryDiscard(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Exclusive);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        CompletableFuture<Void> pendingReceipt = new CompletableFuture<>();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> pendingReceipt);
        TransactionImpl txn = newTransaction(coordinator, 1L);

        AtomicReference<MessageIdAdv> deliveredId = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> ackFuture = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                deliveredId.set((MessageIdAdv) msg.getMessageId());
                ackFuture.set(consumer.acknowledgeCumulativeAsync(msg.getMessageId(), txn));
            } finally {
                msg.release();
            }
        });

        deliverBatchFrameAndAssertReleased(cnx, 20L, 100L, 10, serializeSingleBatchEntry("first"), description);

        assertThat(txnAcks).as("cumulative transactional ack sent (%s)", description).hasSize(1);
        CommandAck txnAck = txnAcks.get(0);
        assertThat(txnAck.getAckType()).isEqualTo(AckType.Cumulative);
        assertThat(txnAck.getTxnidMostBits()).isEqualTo(7L);
        assertThat(txnAck.getTxnidLeastBits()).isEqualTo(1L);
        assertTransactionAckEntry(txnAck.getMessageIdAt(0), 20L, 100L, 0x3FEL);
        assertThat(ackFuture.get()).as("ack receipt remains pending during truncation (%s)", description).isNotDone();

        if (batchIndexAckEnabled) {
            assertThat(writtenCommands).as("only partial discard ack keeping index 0 outstanding (%s)", description)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 20L, 100L, 0x01L);
        } else {
            assertThat(writtenCommands)
                    .as("no non-transactional discard ack may cover index 0 while txn ack is pending (%s)", description)
                    .isEmpty();
        }
        assertThat(deliveredId.get().getAckSet().get(0))
                .as("index 0 stays outstanding in shared ackSet while receipt is pending (%s)", description)
                .isTrue();

        // Completing the receipt still leaves the transaction uncommitted, so aborting preserves index 0.
        pendingReceipt.complete(null);
        ackFuture.get().get(5, TimeUnit.SECONDS);
        assertThat(deliveredId.get().getAckSet().get(0))
                .as("index 0 stays outstanding after receipt until commit (%s)", description)
                .isTrue();

        txn.abort().get(5, TimeUnit.SECONDS);
        assertThat(deliveredId.get().getAckSet().get(0))
                .as("aborting the transaction leaves index 0 outstanding (%s)", description)
                .isTrue();
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testCommittedCumulativeTransactionAckAllowsWholeEntryDiscard(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Exclusive);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));
        TransactionImpl txn = newTransaction(coordinator, 2L);

        AtomicReference<MessageIdAdv> deliveredId = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                deliveredId.set((MessageIdAdv) msg.getMessageId());
                consumer.acknowledgeCumulativeAsync(msg.getMessageId(), txn).join();
                txn.commit().join();
            } finally {
                msg.release();
            }
        });

        deliverBatchFrameAndAssertReleased(cnx, 20L, 101L, 10, serializeSingleBatchEntry("first"), description);

        assertThat(txnAcks).as("cumulative transactional ack sent (%s)", description).hasSize(1);
        assertThat(deliveredId.get().getAckSet().isEmpty())
                .as("committed cumulative transaction clears index 0 and truncation clears tail (%s)", description)
                .isTrue();
        assertThat(writtenCommands).as("whole-entry discard ack sent once transaction committed (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 20L, 101L);
    }

    @DataProvider
    public Object[][] transactionalAckModes() {
        return new Object[][] {
                {"standard batch path, single txn ack", null, false},
                {"standard batch path, list txn ack", null, true},
                {"default payload processor, single txn ack", MessagePayloadProcessor.DEFAULT, false},
                {"default payload processor, list txn ack", MessagePayloadProcessor.DEFAULT, true}
        };
    }

    private CompletableFuture<Void> acknowledgeIndividualWithTxn(MessageId messageId, TransactionImpl txn,
                                                                 boolean listApi) {
        if (listApi) {
            return consumer.acknowledgeAsync(Collections.singletonList(messageId), txn);
        }
        return consumer.acknowledgeAsync(messageId, txn);
    }

    @Test(dataProvider = "transactionalAckModes", timeOut = 10000)
    public void testTransactionalAckAfterTruncationCarriesDiscardedTailAndPreservesValidPrefix(
            String description, MessagePayloadProcessor payloadProcessor, boolean listApi) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        // 1 valid record in a 10-message batch: transactional ACK carries discarded tail 1-9 as whole-entry ACK.
        deliverBatchFrameAndAssertReleased(cnx, 21L, 110L, 10, serializeSingleBatchEntry("only"), description);
        assertThat(writtenCommands).as("no non-transactional discard ack when batch-index ack disabled (%s)",
                description).isEmpty();
        Message<byte[]> only = receiveAndAssertPayload("only", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 10L);
            acknowledgeIndividualWithTxn(only.getMessageId(), txn, listApi).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            only.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 21L, 110L);

        // 2 valid records in a 10-message batch: first txn ACK clears 0 and discarded 2-9 while leaving index 1
        // outstanding; second txn ACK clears only index 1 so broker overlap checks do not reject it.
        txnAcks.clear();
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 21L, 111L, 10, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn1 = newTransaction(coordinator, 11L);
            TransactionImpl txn2 = newTransaction(coordinator, 12L);
            acknowledgeIndividualWithTxn(first.getMessageId(), txn1, listApi).get(5, TimeUnit.SECONDS);
            acknowledgeIndividualWithTxn(second.getMessageId(), txn2, listApi).get(5, TimeUnit.SECONDS);
            txn1.commit().get(5, TimeUnit.SECONDS);
            txn2.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first.release();
            second.release();
        }
        assertThat(txnAcks).hasSize(2);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 21L, 111L, 0x02L);
        assertTransactionAckEntry(txnAcks.get(1).getMessageIdAt(0), 21L, 111L, 0x3FDL);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testListTransactionalAckCarriesDiscardedTailOnceAcrossBatchMembers(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 22L, 120L, 10, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 20L);
            consumer.acknowledgeAsync(List.of(first.getMessageId(), second.getMessageId()), txn)
                    .get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first.release();
            second.release();
        }

        assertThat(txnAcks).hasSize(1);
        CommandAck listAck = txnAcks.get(0);
        assertThat(listAck.getMessageIdsCount()).isEqualTo(2);
        assertTransactionAckEntry(listAck.getMessageIdAt(0), 22L, 120L, 0x02L);
        assertTransactionAckEntry(listAck.getMessageIdAt(1), 22L, 120L, 0x3FDL);
    }

    @Test(dataProvider = "transactionalAckModes", timeOut = 10000)
    public void testDiscardedTailClaimLifecycleOnAbortReceiptFailureAndDisconnect(
            String description, MessagePayloadProcessor payloadProcessor, boolean listApi) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        AtomicReference<Supplier<CompletableFuture<Void>>> receiptBehavior =
                new AtomicReference<>(() -> CompletableFuture.completedFuture(null));
        List<CommandAck> txnAcks = captureTransactionAcks(() -> receiptBehavior.get().get());

        // Case 1: first transaction aborts -> discarded tail 2-9 is restored and carried by the second transaction.
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 23L, 130L, 10, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn1 = newTransaction(coordinator, 30L);
            acknowledgeIndividualWithTxn(first.getMessageId(), txn1, listApi).get(5, TimeUnit.SECONDS);
            txn1.abort().get(5, TimeUnit.SECONDS);

            TransactionImpl txn2 = newTransaction(coordinator, 31L);
            acknowledgeIndividualWithTxn(second.getMessageId(), txn2, listApi).get(5, TimeUnit.SECONDS);
            txn2.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first.release();
            second.release();
        }
        assertThat(txnAcks).hasSize(2);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 23L, 130L, 0x02L);
        assertTransactionAckEntry(txnAcks.get(1).getMessageIdAt(0), 23L, 130L, 0x01L);

        // Case 2: ACK receipt failure keeps the claim held until transaction termination (abort/timeout/failed commit)
        // because PendingAckHandleImpl still retains the pending ACK when appending to the pending-ACK log fails.
        txnAcks.clear();
        deliverBatchFrameAndAssertReleased(cnx, 23L, 131L, 10, twoValid, description);
        Message<byte[]> first2 = receiveAndAssertPayload("first", description);
        Message<byte[]> second2 = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn3 = newTransaction(coordinator, 32L);
            receiptBehavior.set(() -> CompletableFuture.failedFuture(
                    new PulsarClientException.TransactionConflictException("simulated receipt failure")));
            assertThatThrownBy(() -> acknowledgeIndividualWithTxn(first2.getMessageId(), txn3, listApi)
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);

            // While txn3 is still open, sibling txn4 must not re-claim tail 2-9 (avoids broker overlap conflict).
            receiptBehavior.set(() -> CompletableFuture.completedFuture(null));
            TransactionImpl txn4 = newTransaction(coordinator, 33L);
            acknowledgeIndividualWithTxn(second2.getMessageId(), txn4, listApi).get(5, TimeUnit.SECONDS);
            txn4.commit().get(5, TimeUnit.SECONDS);

            // Attempting to commit txn3 internally aborts it and runs registerAbortAction, returning the claim.
            assertThatThrownBy(() -> txn3.commit().get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);

            TransactionImpl txn5 = newTransaction(coordinator, 34L);
            acknowledgeIndividualWithTxn(first2.getMessageId(), txn5, listApi).get(5, TimeUnit.SECONDS);
            txn5.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first2.release();
            second2.release();
        }
        assertThat(txnAcks).hasSize(3);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 23L, 131L, 0x02L);
        assertTransactionAckEntry(txnAcks.get(1).getMessageIdAt(0), 23L, 131L, 0x3FDL);
        assertTransactionAckEntry(txnAcks.get(2).getMessageIdAt(0), 23L, 131L, 0x02L);

        // Case 3: disconnected consumer (cnx == null) -> fails with ConnectException and restores discarded tail claim.
        txnAcks.clear();
        deliverBatchFrameAndAssertReleased(cnx, 23L, 132L, 10, twoValid, description);
        Message<byte[]> first3 = receiveAndAssertPayload("first", description);
        Message<byte[]> second3 = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn6 = newTransaction(coordinator, 35L);
            consumer.getConnectionHandler().setClientCnx(null);
            assertThatThrownBy(() -> acknowledgeIndividualWithTxn(first3.getMessageId(), txn6, listApi)
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.ConnectException.class);

            consumer.getConnectionHandler().setClientCnx(cnx);
            TransactionImpl txn7 = newTransaction(coordinator, 36L);
            acknowledgeIndividualWithTxn(second3.getMessageId(), txn7, listApi).get(5, TimeUnit.SECONDS);
            txn7.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first3.release();
            second3.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 23L, 132L, 0x01L);

        // Case 4: if all valid prefix messages commit while a failed txn still holds the claim, aborting the failed
        // txn emits the deferred whole-entry BatchDeSerializeError ACK so the discarded tail is not left behind.
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        txnAcks.clear();
        TransactionImpl preTruncationTxn = newTransaction(coordinator, 37L);
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                consumer.acknowledgeAsync(msg.getMessageId(), preTruncationTxn).join();
            } finally {
                msg.release();
            }
        });
        deliverBatchFrameAndAssertReleased(cnx, 23L, 133L, 10, twoValid, description);
        Message<byte[]> second4 = receiveAndAssertPayload("second", description);
        try {
            // Failed txn claims discarded tail 2-9 while preTruncationTxn already holds index 0.
            TransactionImpl failedTxn = newTransaction(coordinator, 38L);
            receiptBehavior.set(() -> CompletableFuture.failedFuture(
                    new PulsarClientException.TransactionConflictException("simulated duplicate conflict")));
            assertThatThrownBy(() -> acknowledgeIndividualWithTxn(second4.getMessageId(), failedTxn, listApi)
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);

            // Both valid messages commit while failedTxn is still open: no discard ACK can be sent yet.
            receiptBehavior.set(() -> CompletableFuture.completedFuture(null));
            preTruncationTxn.commit().get(5, TimeUnit.SECONDS);
            TransactionImpl secondTxn = newTransaction(coordinator, 39L);
            acknowledgeIndividualWithTxn(second4.getMessageId(), secondTxn, listApi).get(5, TimeUnit.SECONDS);
            secondTxn.commit().get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands).isEmpty();

            // Aborting failedTxn releases the claim on an already-empty ackSet and emits the deferred discard ACK.
            failedTxn.abort().get(5, TimeUnit.SECONDS);
        } finally {
            second4.release();
        }
        assertThat(writtenCommands)
                .as("aborting the last claim holder on an empty ackSet emits deferred discard ack (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 23L, 133L);

        // Case 5: if ordinary ACKs empty ackSet and emit the normal whole-entry ACK while a failed txn still holds
        // the claim, aborting that failed txn must not emit a redundant BatchDeSerializeError ACK.
        writtenCommands.clear();
        txnAcks.clear();
        deliverBatchFrameAndAssertReleased(cnx, 23L, 134L, 10, twoValid, description);
        Message<byte[]> first5 = receiveAndAssertPayload("first", description);
        Message<byte[]> second5 = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl failedTxn2 = newTransaction(coordinator, 40L);
            receiptBehavior.set(() -> CompletableFuture.failedFuture(
                    new PulsarClientException.TransactionConflictException("simulated append failure")));
            assertThatThrownBy(() -> acknowledgeIndividualWithTxn(first5.getMessageId(), failedTxn2, listApi)
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);

            writtenCommands.clear();
            consumer.acknowledgeAsync(first5.getMessageId()).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(second5.getMessageId()).get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 23L, 134L);

            writtenCommands.clear();
            failedTxn2.abort().get(5, TimeUnit.SECONDS);
        } finally {
            first5.release();
            second5.release();
        }
        assertThat(writtenCommands)
                .as("aborting failed txn after ordinary ACK emptied ackSet must not send discard ack (%s)", description)
                .isEmpty();
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testTransactionalAckDiscardedIndexesRespectBrokerAckSetCompactedPrefixAndTopicWrapper(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        // Sparse redelivery: broker already acked indexes 0-1 (ackSet = 0x1C -> indexes 2, 3, 4 unacked).
        // Index 2 is delivered and index 3 fails: txn mask clears 2, 3, 4 while keeping broker-acked 0-1 set (0x03).
        byte[] sparsePayload = concatByteArrays(
                serializeSingleBatchEntry("m0"),
                serializeSingleBatchEntry("m1"),
                serializeSingleBatchEntry("m2"),
                new byte[] {0x00, 0x01});
        deliverBatchFrameAndAssertReleased(cnx, 24L, 140L, 5, sparsePayload, description, 0x1CL);
        Message<byte[]> msg2 = receiveAndAssertPayload("m2", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 40L);
            consumer.acknowledgeAsync(msg2.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            msg2.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 24L, 140L, 0x03L);

        // Compacted prefix (index 0 compacted, index 1 valid, index 2 truncated) wrapped in TopicMessageIdImpl:
        // transactional ACK clears compacted index 0, delivered index 1, and truncated index 2 (whole-entry ACK).
        txnAcks.clear();
        byte[] compactedPayload = concatByteArrays(
                serializeSingleBatchEntry("compacted", true),
                serializeSingleBatchEntry("kept"));
        deliverBatchFrameAndAssertReleased(cnx, 24L, 141L, 3, compactedPayload, description);
        Message<byte[]> kept = receiveAndAssertPayload("kept", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 41L);
            TopicMessageIdImpl wrapped = new TopicMessageIdImpl(PERSISTENT_TOPIC, (MessageIdAdv) kept.getMessageId());
            consumer.acknowledgeAsync(wrapped, txn).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            kept.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 24L, 141L);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testTransactionalAckDoesNotReClearTailWhenBatchIndexAckEnabled(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(true);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        deliverBatchFrameAndAssertReleased(cnx, 25L, 150L, 10, serializeSingleBatchEntry("first"), description);
        assertThat(writtenCommands).extracting(BaseCommand::getType).containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 25L, 150L, 0x01L);

        Message<byte[]> first = receiveAndAssertPayload("first", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 50L);
            consumer.acknowledgeAsync(first.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 25L, 150L, 0x3FEL);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testCumulativeTransactionalAckAfterTruncationCarriesDiscardedTailOnFinalValidMessage(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Exclusive);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 26L, 160L, 10, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            // Aborting a cumulative transaction that claimed the discarded tail restores the claim.
            TransactionImpl abortedTxn = newTransaction(coordinator, 60L);
            consumer.acknowledgeCumulativeAsync(first.getMessageId(), abortedTxn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeCumulativeAsync(second.getMessageId(), abortedTxn).get(5, TimeUnit.SECONDS);
            abortedTxn.abort().get(5, TimeUnit.SECONDS);

            TransactionImpl committedTxn = newTransaction(coordinator, 61L);
            consumer.acknowledgeCumulativeAsync(second.getMessageId(), committedTxn).get(5, TimeUnit.SECONDS);
            committedTxn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first.release();
            second.release();
        }

        assertThat(txnAcks).hasSize(3);
        // While index 1 is still unacked, index 0's cumulative ack keeps index 1 outstanding.
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 26L, 160L, 0x3FEL);
        // Once the final valid prefix index is cumulatively acked, the discarded tail is cleared to complete the entry.
        assertTransactionAckEntry(txnAcks.get(1).getMessageIdAt(0), 26L, 160L);
        assertTransactionAckEntry(txnAcks.get(2).getMessageIdAt(0), 26L, 160L);
        assertThat(writtenCommands)
                .as("commit must not emit a redundant non-transactional discard ack (%s)", description)
                .isEmpty();
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testPreTruncationCumulativeTransactionAckCommitDiscardsTailWhenBatchIndexAckDisabled(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Exclusive);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        CompletableFuture<Void> pendingReceipt = new CompletableFuture<>();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> pendingReceipt);
        TransactionImpl txn = newTransaction(coordinator, 70L);

        AtomicReference<MessageIdAdv> deliveredId = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> ackFuture = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                deliveredId.set((MessageIdAdv) msg.getMessageId());
                ackFuture.set(consumer.acknowledgeCumulativeAsync(msg.getMessageId(), txn));
            } finally {
                msg.release();
            }
        });

        deliverBatchFrameAndAssertReleased(cnx, 27L, 170L, 10, serializeSingleBatchEntry("first"), description);

        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 27L, 170L, 0x3FEL);
        assertThat(writtenCommands)
                .as("no non-transactional discard ack before commit (%s)", description)
                .isEmpty();

        pendingReceipt.complete(null);
        ackFuture.get().get(5, TimeUnit.SECONDS);
        assertThat(writtenCommands)
                .as("receipt completion alone must not emit non-transactional discard ack (%s)", description)
                .isEmpty();

        txn.commit().get(5, TimeUnit.SECONDS);
        assertThat(deliveredId.get().getAckSet().isEmpty())
                .as("commit clears index 0 leaving shared ackSet empty (%s)", description)
                .isTrue();
        assertThat(consumer.getUnAckedMessageTracker().isEmpty())
                .as("entry removed from unAckedMessageTracker upon deferred whole-entry discard (%s)", description)
                .isTrue();
        assertThat(writtenCommands)
                .as("commit emits whole-entry BatchDeSerializeError ack for unclaimed tail (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 27L, 170L);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testPreTruncationIndividualTransactionAckCommitDiscardsTailAndRespectsRemainingPrefix(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        CompletableFuture<Void> pendingReceipt = new CompletableFuture<>();
        AtomicReference<Supplier<CompletableFuture<Void>>> receiptBehavior =
                new AtomicReference<>(() -> pendingReceipt);
        List<CommandAck> txnAcks = captureTransactionAcks(() -> receiptBehavior.get().get());

        // Case 1: 1 valid record in a 10-message batch, individual txn ACK issued before truncation, committed after.
        TransactionImpl txn1 = newTransaction(coordinator, 71L);
        AtomicReference<MessageIdAdv> onlyId = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> ackFuture1 = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                onlyId.set((MessageIdAdv) msg.getMessageId());
                ackFuture1.set(consumer.acknowledgeAsync(msg.getMessageId(), txn1));
            } finally {
                msg.release();
            }
        });
        deliverBatchFrameAndAssertReleased(cnx, 28L, 180L, 10, serializeSingleBatchEntry("only"), description);

        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 28L, 180L, 0x3FEL);
        assertThat(writtenCommands)
                .as("no non-transactional discard ack before commit (%s)", description)
                .isEmpty();

        pendingReceipt.complete(null);
        ackFuture1.get().get(5, TimeUnit.SECONDS);
        assertThat(writtenCommands).isEmpty();

        txn1.commit().get(5, TimeUnit.SECONDS);
        assertThat(onlyId.get().getAckSet().isEmpty()).isTrue();
        assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
        assertThat(writtenCommands)
                .as("commit emits whole-entry BatchDeSerializeError ack for unclaimed tail (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 28L, 180L);

        // Case 2: 2 valid records (0, 1) in a 10-message batch: committing only index 0 must NOT emit whole-entry
        // discard while index 1 is still unacked; later txn ACK for index 1 carries the unclaimed tail 2-9.
        writtenCommands.clear();
        txnAcks.clear();
        receiptBehavior.set(() -> CompletableFuture.completedFuture(null));
        TransactionImpl txn2 = newTransaction(coordinator, 72L);
        AtomicReference<MessageIdAdv> firstId = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                firstId.set((MessageIdAdv) msg.getMessageId());
                consumer.acknowledgeAsync(msg.getMessageId(), txn2).join();
            } finally {
                msg.release();
            }
        });
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 28L, 181L, 10, twoValid, description);

        txn2.commit().get(5, TimeUnit.SECONDS);
        assertThat(firstId.get().getAckSet().get(0)).isFalse();
        assertThat(firstId.get().getAckSet().get(1))
                .as("index 1 stays outstanding after committing index 0 (%s)", description)
                .isTrue();
        assertThat(writtenCommands)
                .as("must not send whole-entry discard ack while index 1 is still unacked (%s)", description)
                .isEmpty();

        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn3 = newTransaction(coordinator, 73L);
            consumer.acknowledgeAsync(second.getMessageId(), txn3).get(5, TimeUnit.SECONDS);
            txn3.commit().get(5, TimeUnit.SECONDS);
        } finally {
            second.release();
        }
        assertThat(txnAcks).hasSize(2);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 28L, 181L, 0x3FEL);
        assertTransactionAckEntry(txnAcks.get(1).getMessageIdAt(0), 28L, 181L, 0x01L);
        assertThat(writtenCommands)
                .as("no redundant discard ack once txn3 carried the discarded tail (%s)", description)
                .isEmpty();
    }

    @Test(dataProvider = "truncatedBatchModes", timeOut = 10000)
    public void testCommittedIndividualTransactionAckBeforeTruncationAllowsWholeEntryDiscard(
            String description, MessagePayloadProcessor payloadProcessor, boolean batchIndexAckEnabled)
            throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));
        TransactionImpl txn = newTransaction(coordinator, 74L);

        AtomicReference<MessageIdAdv> deliveredId = new AtomicReference<>();
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                deliveredId.set((MessageIdAdv) msg.getMessageId());
                consumer.acknowledgeAsync(msg.getMessageId(), txn).join();
                txn.commit().join();
            } finally {
                msg.release();
            }
        });

        deliverBatchFrameAndAssertReleased(cnx, 29L, 190L, 10, serializeSingleBatchEntry("first"), description);

        assertThat(txnAcks).hasSize(1);
        assertThat(deliveredId.get().getAckSet().isEmpty())
                .as("committed individual transaction clears index 0 and truncation clears tail (%s)", description)
                .isTrue();
        assertThat(writtenCommands)
                .as("whole-entry discard ack sent once individual transaction already committed (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 29L, 190L);
    }

    @DataProvider
    public Object[][] batchIndexAckFlags() {
        return new Object[][] {
                {"batch-index ack enabled", true},
                {"batch-index ack disabled", false}
        };
    }

    @Test(dataProvider = "batchIndexAckFlags", timeOut = 10000)
    public void testDuplicatePrefixIndexesClearedForNonTxnAckAndPreservedForTxnAck(
            String description, boolean batchIndexAckEnabled) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));
        PersistentAcknowledgmentsGroupingTracker tracker =
                (PersistentAcknowledgmentsGroupingTracker) consumer.getAcknowledgmentsGroupingTracker();

        // Non-transactional path: index 0 is already tracked as a duplicate in the grouping tracker, index 1 is
        // delivered, index 2 is truncated. Acknowledging index 1 must empty ackSetInMessageId and emit whole-entry ACK.
        tracker.doIndividualBatchAckAsync(new BatchMessageIdImpl(30L, 200L, -1, 0, 3, null));
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("dup0"), serializeSingleBatchEntry("valid1"));
        deliverBatchFrameAndAssertReleased(cnx, 30L, 200L, 3, twoValid, description);

        if (batchIndexAckEnabled) {
            assertThat(writtenCommands).extracting(BaseCommand::getType).containsExactly(BaseCommand.Type.ACK);
            assertBatchDeserializeErrorAck(writtenCommands.get(0).getAck(), 30L, 200L, 0x02L);
        } else {
            assertThat(writtenCommands).isEmpty();
        }
        int commandsBeforeAppAck = writtenCommands.size();
        Message<byte[]> valid1 = receiveAndAssertPayload("valid1", description);
        try {
            consumer.acknowledge(valid1);
        } finally {
            valid1.release();
        }
        assertThat(writtenCommands).hasSize(commandsBeforeAppAck + 1);
        assertWholeEntryIndividualAck(writtenCommands.get(commandsBeforeAppAck).getAck(), 30L, 200L);

        // Transactional path: duplicate index 0 must NOT be recorded in discardedBatchIndexes, so it stays set in the
        // transaction ACK bitmap (avoiding overlap with the already-pending/broker ACK for index 0).
        writtenCommands.clear();
        txnAcks.clear();
        tracker.doIndividualBatchAckAsync(new BatchMessageIdImpl(30L, 201L, -1, 0, 3, null));
        deliverBatchFrameAndAssertReleased(cnx, 30L, 201L, 3, twoValid, description);

        Message<byte[]> valid1Txn = receiveAndAssertPayload("valid1", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 80L);
            consumer.acknowledgeAsync(valid1Txn.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            valid1Txn.release();
        }
        assertThat(txnAcks).hasSize(1);
        if (batchIndexAckEnabled) {
            // Tail index 2 was already discarded by partial BatchDeSerializeError ACK; txn clears only index 1 (0x05).
            assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 30L, 201L, 0x05L);
        } else {
            // Txn clears index 1 and truncated index 2 while keeping duplicate index 0 set (0x01).
            assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 30L, 201L, 0x01L);
            assertThat(writtenCommands)
                    .as("no redundant non-transactional discard ack after txn commit (%s)", description)
                    .isEmpty();
        }
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testDeferredOrdinaryAckSentOnHealthyBatchTransactionCommit(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Exclusive);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        // Case 1: healthy 2-message batch, cumulative txn ACK on index 0 + ordinary ACK on index 1, then commit.
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("m0"), serializeSingleBatchEntry("m1"));
        deliverBatchFrameAndAssertReleased(cnx, 31L, 210L, 2, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("m0", description);
        Message<byte[]> second = receiveAndAssertPayload("m1", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 81L);
            consumer.acknowledgeCumulativeAsync(first.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(second.getMessageId()).get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands)
                    .as("ordinary ACK for index 1 must stay deferred while index 0 txn is open (%s)", description)
                    .isEmpty();

            txn.commit().get(5, TimeUnit.SECONDS);
            assertThat(((MessageIdAdv) first.getMessageId()).getAckSet().isEmpty()).isTrue();
            assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
        } finally {
            first.release();
            second.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 31L, 210L, 0x02L);
        assertThat(writtenCommands)
                .as("commit emptying ackSet sends normal whole-entry ACK for deferred ordinary ACK (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 31L, 210L);

        // Case 2: aborting the open txn preserves the deferred ordinary ACK until a later txn commits index 0.
        writtenCommands.clear();
        txnAcks.clear();
        deliverBatchFrameAndAssertReleased(cnx, 31L, 211L, 2, twoValid, description);
        Message<byte[]> first2 = receiveAndAssertPayload("m0", description);
        Message<byte[]> second2 = receiveAndAssertPayload("m1", description);
        try {
            TransactionImpl abortedTxn = newTransaction(coordinator, 82L);
            consumer.acknowledgeCumulativeAsync(first2.getMessageId(), abortedTxn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(second2.getMessageId()).get(5, TimeUnit.SECONDS);
            abortedTxn.abort().get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands)
                    .as("abort must not send entry ACK while index 0 remains unacknowledged (%s)", description)
                    .isEmpty();

            TransactionImpl committedTxn = newTransaction(coordinator, 83L);
            consumer.acknowledgeCumulativeAsync(first2.getMessageId(), committedTxn).get(5, TimeUnit.SECONDS);
            committedTxn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first2.release();
            second2.release();
        }
        assertThat(writtenCommands)
                .as("subsequent commit sends normal whole-entry ACK for previously deferred ordinary ACK (%s)",
                        description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 31L, 211L);

        // Case 3: individual txn ACK on index 1 + ordinary cumulative ACK on index 0, then commit.
        writtenCommands.clear();
        txnAcks.clear();
        deliverBatchFrameAndAssertReleased(cnx, 31L, 212L, 2, twoValid, description);
        Message<byte[]> first3 = receiveAndAssertPayload("m0", description);
        Message<byte[]> second3 = receiveAndAssertPayload("m1", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 84L);
            consumer.acknowledgeAsync(second3.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeCumulativeAsync(first3.getMessageId()).get(5, TimeUnit.SECONDS);
            // Deferred ordinary cumulative ACK only acknowledges the previous entry (entryId - 1).
            assertThat(writtenCommands)
                    .extracting(BaseCommand::getType)
                    .containsExactly(BaseCommand.Type.ACK);
            CommandAck prevAck = writtenCommands.get(0).getAck();
            assertThat(prevAck.getAckType()).isEqualTo(AckType.Cumulative);
            assertThat(prevAck.getMessageIdAt(0).getLedgerId()).isEqualTo(31L);
            assertThat(prevAck.getMessageIdAt(0).getEntryId()).isEqualTo(211L);

            writtenCommands.clear();
            txn.commit().get(5, TimeUnit.SECONDS);
        } finally {
            first3.release();
            second3.release();
        }
        assertThat(writtenCommands)
                .as("commit sends normal whole-entry ACK for deferred ordinary cumulative ACK (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 31L, 212L);

        // Case 4: grouped ordinary ACK (acknowledgementsGroupTimeMicros > 0) queues the entry ACK on commit and
        // sends it on flush.
        ConsumerConfigurationData<byte[]> groupedConf = new ConsumerConfigurationData<>();
        groupedConf.setReceiverQueueSize(100);
        groupedConf.setPayloadProcessor(payloadProcessor);
        groupedConf.setBatchIndexAckEnabled(false);
        groupedConf.setAcknowledgementsGroupTimeMicros(TimeUnit.MINUTES.toMicros(1));
        TransactionCoordinatorClientImpl groupedCoordinator = setupDirectConsumer(PERSISTENT_TOPIC, groupedConf,
                SubscriptionType.Exclusive);
        ClientCnx groupedCnx = consumer.getClientCnx();
        List<BaseCommand> groupedWritten = captureWrittenCommands();
        captureTransactionAcks(() -> CompletableFuture.completedFuture(null));
        deliverBatchFrameAndAssertReleased(groupedCnx, 31L, 213L, 2, twoValid, description);
        Message<byte[]> first4 = receiveAndAssertPayload("m0", description);
        Message<byte[]> second4 = receiveAndAssertPayload("m1", description);
        try {
            TransactionImpl txn = newTransaction(groupedCoordinator, 85L);
            consumer.acknowledgeCumulativeAsync(first4.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(second4.getMessageId()).get(5, TimeUnit.SECONDS);
            txn.commit().get(5, TimeUnit.SECONDS);
            assertThat(groupedWritten).isEmpty();
            consumer.getAcknowledgmentsGroupingTracker().flush();
        } finally {
            first4.release();
            second4.release();
        }
        assertThat(groupedWritten)
                .as("flushing grouped tracker after commit emits normal whole-entry ACK (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(groupedWritten.get(0).getAck(), 31L, 213L);
    }

    @Test(dataProvider = "payloadProcessorModes", timeOut = 10000)
    public void testDeferredOrdinaryAckSentOnTruncatedBatchTransactionCommit(
            String description, MessagePayloadProcessor payloadProcessor) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setReceiverQueueSize(100);
        conf.setAckTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
        conf.setPayloadProcessor(payloadProcessor);
        conf.setBatchIndexAckEnabled(false);
        conf.setAcknowledgementsGroupTimeMicros(0);
        TransactionCoordinatorClientImpl coordinator = setupDirectConsumer(PERSISTENT_TOPIC, conf,
                SubscriptionType.Shared);
        ClientCnx cnx = consumer.getClientCnx();
        List<BaseCommand> writtenCommands = captureWrittenCommands();
        List<CommandAck> txnAcks = captureTransactionAcks(() -> CompletableFuture.completedFuture(null));

        // Case 1: truncated 10-message batch (2 valid records): txn on index 0 claims tail 2-9, index 1 is
        // acknowledged normally (deferred), and committing txn sends a normal whole-entry ACK covering index 1.
        byte[] twoValid = concatByteArrays(serializeSingleBatchEntry("first"), serializeSingleBatchEntry("second"));
        deliverBatchFrameAndAssertReleased(cnx, 32L, 220L, 10, twoValid, description);
        Message<byte[]> first = receiveAndAssertPayload("first", description);
        Message<byte[]> second = receiveAndAssertPayload("second", description);
        try {
            TransactionImpl txn = newTransaction(coordinator, 85L);
            consumer.acknowledgeAsync(first.getMessageId(), txn).get(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(second.getMessageId()).get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands).isEmpty();

            txn.commit().get(5, TimeUnit.SECONDS);
            assertThat(((MessageIdAdv) first.getMessageId()).getAckSet().isEmpty()).isTrue();
            assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
        } finally {
            first.release();
            second.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 32L, 220L, 0x02L);
        assertThat(writtenCommands)
                .as("commit sends normal whole-entry ACK for deferred ordinary ACK on truncated batch (%s)",
                        description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 32L, 220L);

        // Case 2: pre-truncation txn on index 0 did not claim tail 2-9, index 1 is acknowledged normally after
        // truncation, and committing txn sends exactly one normal whole-entry ACK (not a second discard ACK).
        writtenCommands.clear();
        txnAcks.clear();
        TransactionImpl preTruncationTxn = newTransaction(coordinator, 86L);
        consumer.receiveAsync().thenAccept(msg -> {
            try {
                consumer.acknowledgeAsync(msg.getMessageId(), preTruncationTxn).join();
            } finally {
                msg.release();
            }
        });
        deliverBatchFrameAndAssertReleased(cnx, 32L, 221L, 10, twoValid, description);
        Message<byte[]> second2 = receiveAndAssertPayload("second", description);
        try {
            consumer.acknowledgeAsync(second2.getMessageId()).get(5, TimeUnit.SECONDS);
            assertThat(writtenCommands).isEmpty();
            preTruncationTxn.commit().get(5, TimeUnit.SECONDS);
            assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
        } finally {
            second2.release();
        }
        assertThat(txnAcks).hasSize(1);
        assertTransactionAckEntry(txnAcks.get(0).getMessageIdAt(0), 32L, 221L, 0x3FEL);
        assertThat(writtenCommands)
                .as("commit sends a single whole-entry ACK covering both index 1 and unclaimed tail (%s)", description)
                .extracting(BaseCommand::getType)
                .containsExactly(BaseCommand.Type.ACK);
        assertWholeEntryIndividualAck(writtenCommands.get(0).getAck(), 32L, 221L);
    }
}
