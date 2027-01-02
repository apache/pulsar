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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.DecryptFailListener;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.Test;

public class ZeroQueueConsumerListenerEpochTest {

    @Test(timeOut = 30000)
    public void testSynchronousSubscribeAndMessageArrivalDuringConstructorPreservesInFlightCount() throws Exception {
        ExecutorProvider executorProvider = new ExecutorProvider(1, "zero-queue-sync-ctor");
        ExecutorService internalExecutor = Executors.newSingleThreadExecutor();
        PulsarClientImpl client = ClientTestFixtures.createPulsarClientMock(executorProvider, internalExecutor);
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch listenerRan = new CountDownLatch(1);
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        try {
            client.getConfiguration().setStatsIntervalSeconds(0);
            when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
            when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
            AtomicLong requestIds = new AtomicLong(1);
            when(client.newRequestId()).thenAnswer(invocation -> requestIds.getAndIncrement());
            when(client.newConsumerId()).thenReturn(1L);

            // Block the single external thread BEFORE constructing the consumer so a message arriving during
            // super-constructor grabCnx() queues up with inFlight == 1 before subclass construction completes.
            executorProvider.getExecutor().execute(() -> {
                externalBlocked.countDown();
                try {
                    if (!releaseExternal.await(20, TimeUnit.SECONDS)) {
                        blockerDone.completeExceptionally(new AssertionError("Timed out releasing ctor blocker"));
                    } else {
                        blockerDone.complete(null);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    blockerDone.completeExceptionally(e);
                }
            });
            assertThat(externalBlocked.await(5, TimeUnit.SECONDS)).isTrue();

            Connection connection = new Connection();
            connection.subscribeReply.complete(null);
            AtomicReference<ConsumerImpl<byte[]>> registeredConsumer = new AtomicReference<>();
            doAnswer(invocation -> {
                registeredConsumer.set(invocation.getArgument(1));
                return null;
            }).when(connection.cnx).registerConsumer(anyLong(), any());
            AtomicBoolean injectedDuringCtor = new AtomicBoolean(false);
            connection.onFlowSent = () -> {
                if (injectedDuringCtor.compareAndSet(false, true)) {
                    ConsumerImpl<byte[]> c = registeredConsumer.get();
                    assertThat(c).isNotNull();
                    deliverSingleMessage(c, connection.cnx, 1, 1, 0, "during-ctor");
                    try {
                        // Ensure triggerZeroQueueSizeListener incremented inFlight BEFORE super() returns.
                        internalExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            when(client.getConnection(anyString(), anyInt()))
                    .thenReturn(CompletableFuture.completedFuture(Pair.of(connection.cnx, false)));

            ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
            conf.setSubscriptionName("sync-ctor-sub");
            conf.setSubscriptionMode(SubscriptionMode.NonDurable);
            conf.setSubscriptionType(SubscriptionType.Exclusive);
            conf.setReceiverQueueSize(0);
            conf.setAutoScaledReceiverQueueSizeEnabled(false);
            conf.setMessageListener((c, msg) -> {
                receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
                listenerRan.countDown();
            });

            CompletableFuture<Consumer<byte[]>> subscribeFuture = new CompletableFuture<>();
            ZeroQueueConsumerImpl<byte[]> consumer = (ZeroQueueConsumerImpl<byte[]>) ConsumerImpl.newConsumerImpl(
                    client, "non-persistent://public/default/sync-ctor-topic",
                    conf, executorProvider, -1, false, subscribeFuture,
                    null, Schema.BYTES, null, true);

            assertThat(injectedDuringCtor.get()).isTrue();
            assertThat(subscribeFuture.get(5, TimeUnit.SECONDS)).isSameAs(consumer);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            assertThat(listenerRan.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(consumer);

            assertThat(receivedValues).containsExactly("during-ctor");
            assertThat(connection.sentPermits.get())
                    .as("inFlight incremented during super() must not be reset to 0 after super() returns")
                    .isEqualTo(2);
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        } finally {
            releaseExternal.countDown();
            internalExecutor.shutdownNow();
            executorProvider.shutdownNow();
            client.timer().stop();
        }
    }

    @Test(timeOut = 30000)
    public void testStaleEpochDropReleasesPooledMessageAndDoesNotDoubleRelease() throws Exception {
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch epoch1Delivered = new CountDownLatch(1);
        AtomicReference<ByteBuf> capturedPayload = new AtomicReference<>();

        ConsumerInterceptor<byte[]> capturePayloadInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (capturedPayload.get() == null && message instanceof MessageImpl<byte[]> impl) {
                    capturedPayload.set(impl.getDataBuffer());
                }
                return message;
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, capturePayloadInterceptor, (c, msg) -> {
            try {
                receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            } finally {
                msg.release();
                epoch1Delivered.countDown();
            }
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "stale-0");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            ByteBuf pooledPayload = capturedPayload.get();
            assertThat(pooledPayload).isNotNull();
            assertThat(pooledPayload.refCnt()).as("pooled payload retained while queued").isGreaterThan(0);

            fixture.consumer.redeliverUnacknowledgedMessages();
            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(pooledPayload.refCnt()).as("stale pooled message released").isZero();
            assertThat(receivedValues).isEmpty();
            assertThat(connection.sentPermits.get())
                    .as("initial permit (1) + stale drop refund (1)").isEqualTo(2);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 1, "fresh-1");
            assertThat(epoch1Delivered.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(fixture.consumer);
            assertThat(receivedValues).containsExactly("fresh-1");
            assertThat(connection.sentPermits.get()).isEqualTo(3);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testOnArrivalCustomWrapperPreservesTransportEpochAndReleasesOnce() throws Exception {
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch epoch1Delivered = new CountDownLatch(1);
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();

        ConsumerInterceptor<byte[]> wrappingInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (wrappedPayload.get() == null && message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, null);
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Failover, wrappingInterceptor, (c, msg) -> {
            try {
                receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            } finally {
                msg.release();
                epoch1Delivered.countDown();
            }
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "wrapped-stale-0");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            fixture.consumer.redeliverUnacknowledgedMessages();
            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(receivedValues).isEmpty();
            assertThat(wrapperReleases.get()).as("wrapper released exactly once").isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(connection.sentPermits.get()).isEqualTo(2);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 1, "wrapped-fresh-1");
            assertThat(epoch1Delivered.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(fixture.consumer);
            assertThat(receivedValues).containsExactly("wrapped-fresh-1");
            assertThat(wrapperReleases.get()).isEqualTo(2);
            assertThat(connection.sentPermits.get()).isEqualTo(3);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testOnArrivalReplacedMessageImplPreservesTransportEpoch() throws Exception {
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch epoch1Delivered = new CountDownLatch(1);

        ConsumerInterceptor<byte[]> replacingInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                byte[] copy = message.getValue();
                MessageId id = message.getMessageId();
                message.release();
                ByteBuf tempBuf = Unpooled.wrappedBuffer(copy);
                try {
                    // Replacement MessageImpl has DEFAULT_CONSUMER_EPOCH (-1) and null cnx.
                    return new MessageImpl<>(consumer.getTopic(), (MessageIdImpl) id, new MessageMetadata(),
                            tempBuf, null, Schema.BYTES);
                } finally {
                    tempBuf.release();
                }
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                false, SubscriptionType.Exclusive, replacingInterceptor, (c, msg) -> {
            receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            epoch1Delivered.countDown();
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "replaced-stale-0");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            fixture.consumer.redeliverUnacknowledgedMessages();
            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(receivedValues).isEmpty();
            assertThat(connection.sentPermits.get()).isEqualTo(2);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 1, "replaced-fresh-1");
            assertThat(epoch1Delivered.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(fixture.consumer);
            assertThat(receivedValues).containsExactly("replaced-fresh-1");
            assertThat(connection.sentPermits.get()).isEqualTo(3);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseAsyncInClosingStateSkipsQueuedCallbackWithoutDeferringPermit() throws Exception {
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        AtomicReference<ByteBuf> capturedPayload = new AtomicReference<>();

        ConsumerInterceptor<byte[]> capturePayloadInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    capturedPayload.set(impl.getDataBuffer());
                }
                return message;
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, capturePayloadInterceptor, (c, msg) -> {
            receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            msg.release();
        })) {
            Connection connection = new Connection();
            connection.holdCloseResponse = true;
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "before-close");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            // Start closeAsync() while still connected so consumer stays in State.Closing until broker responds.
            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(fixture.consumer.getState()).isEqualTo(HandlerState.State.Closing);

            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(receivedValues).as("closing consumer must not deliver queued message").isEmpty();
            assertThat(capturedPayload.get().refCnt()).isZero();
            assertThat(connection.sentPermits.get()).isEqualTo(1);
            assertThat(fixture.consumer.getAvailablePermits())
                    .as("closeAsync() must not defer a permit in Closing state").isZero();

            connection.closeReply.complete(null);
            closeFuture.get(5, TimeUnit.SECONDS);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testDifferentConnectionOldMessageDoesNotOverGrantAndPreservesDelivery() throws Exception {
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        CountDownLatch internalBlocked = new CountDownLatch(1);
        CountDownLatch releaseInternal = new CountDownLatch(1);
        CompletableFuture<Void> internalBlockerDone = new CompletableFuture<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> externalBlockerDone = new CompletableFuture<>();

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, null, (c, msg) -> {
            try {
                receivedValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            } finally {
                msg.release();
            }
        })) {
            Connection oldConnection = new Connection();
            CompletableFuture<Void> firstOpen = fixture.consumer.connectionOpened(oldConnection.cnx);
            oldConnection.subscribeReply.complete(null);
            firstOpen.get(5, TimeUnit.SECONDS);
            assertThat(oldConnection.sentPermits.get()).isEqualTo(1);

            // Hold internalPinnedExecutor so old-connection message runs R -> I -> F after reconnect.
            fixture.consumer.internalPinnedExecutor.execute(() -> {
                internalBlocked.countDown();
                try {
                    if (!releaseInternal.await(20, TimeUnit.SECONDS)) {
                        internalBlockerDone.completeExceptionally(new AssertionError("internal blocker timeout"));
                    } else {
                        internalBlockerDone.complete(null);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    internalBlockerDone.completeExceptionally(e);
                }
            });
            assertThat(internalBlocked.await(5, TimeUnit.SECONDS)).isTrue();

            deliverSingleMessage(fixture.consumer, oldConnection.cnx, 1, 1, 0, "old-cnx-msg");

            // Reconnect on a different connection; it grants 1 initial permit while inFlight == 0.
            assertThat(fixture.consumer.changeToConnecting()).isTrue();
            Connection newConnection = new Connection();
            CompletableFuture<Void> reopen = fixture.consumer.connectionOpened(newConnection.cnx);
            newConnection.subscribeReply.complete(null);
            reopen.get(5, TimeUnit.SECONDS);
            assertThat(newConnection.sentPermits.get()).isEqualTo(1);

            // Release internal executor: old-connection message completes without over-granting newConnection.
            releaseInternal.countDown();
            internalBlockerDone.get(5, TimeUnit.SECONDS);
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(receivedValues).containsExactly("old-cnx-msg");
            assertThat(newConnection.sentPermits.get())
                    .as("old-connection message finishing after reconnect must not over-grant newConnection")
                    .isEqualTo(1);

            // Also verify handoff when a new-connection message finishes before a trailing message that
            // genuinely carries oldConnection.cnx (constructed with oldConnection.cnx, not cnx()).
            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, externalBlockerDone);
            ByteBuf newPayload = Unpooled.copiedBuffer("new-cnx-msg", StandardCharsets.UTF_8);
            ByteBuf oldPayload = Unpooled.copiedBuffer("trailing-old-cnx-msg", StandardCharsets.UTF_8);
            MessageImpl<byte[]> newCnxMessage;
            MessageImpl<byte[]> trailingOldMessage;
            try {
                newCnxMessage = MessageImpl.create(fixture.consumer.getTopic(), new MessageIdImpl(1, 2, -1),
                        new MessageMetadata().setProducerName("p").setSequenceId(2)
                                .setPublishTime(System.currentTimeMillis()),
                        newPayload, Optional.empty(), newConnection.cnx, Schema.BYTES, 0, true, 0);
                trailingOldMessage = MessageImpl.create(fixture.consumer.getTopic(), new MessageIdImpl(1, 3, -1),
                        new MessageMetadata().setProducerName("p").setSequenceId(3)
                                .setPublishTime(System.currentTimeMillis()),
                        oldPayload, Optional.empty(), oldConnection.cnx, Schema.BYTES, 0, true, 0);
            } finally {
                newPayload.release();
                oldPayload.release();
            }
            assertThat(newCnxMessage.getCnx()).isSameAs(newConnection.cnx);
            assertThat(trailingOldMessage.getCnx()).isSameAs(oldConnection.cnx);
            fixture.consumer.internalPinnedExecutor.submit(() -> {
                fixture.consumer.enqueueMessageAndCheckBatchReceive(newCnxMessage);
                fixture.consumer.enqueueMessageAndCheckBatchReceive(trailingOldMessage);
            }).get(5, TimeUnit.SECONDS);

            releaseExternal.countDown();
            externalBlockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(receivedValues).containsExactly("old-cnx-msg", "new-cnx-msg", "trailing-old-cnx-msg");
            assertThat(newConnection.sentPermits.get())
                    .as("permit ownership handed off from new-cnx-msg to trailing-old-cnx-msg refunds exactly 1")
                    .isEqualTo(2);
        } finally {
            releaseInternal.countDown();
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testExecutorShutdownNowReleasesDiscardedQueuedPooledMessage() throws Exception {
        AtomicInteger listenerCalls = new AtomicInteger();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        AtomicReference<ByteBuf> capturedPayload = new AtomicReference<>();

        ConsumerInterceptor<byte[]> capturePayloadInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    capturedPayload.set(impl.getDataBuffer());
                }
                return message;
            }
        };

        TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, capturePayloadInterceptor, (c, msg) -> {
            listenerCalls.incrementAndGet();
            msg.release();
        });
        try {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);

            AtomicBoolean blockerInterrupted = new AtomicBoolean(false);
            fixture.consumer.externalPinnedExecutor.get().execute(() -> {
                externalBlocked.countDown();
                try {
                    assertThat(releaseExternal.await(20, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    blockerInterrupted.set(true);
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(externalBlocked.await(5, TimeUnit.SECONDS)).isTrue();

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "discarded-on-shutdown");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            ByteBuf pooledPayload = capturedPayload.get();
            assertThat(pooledPayload).isNotNull();
            assertThat(pooledPayload.refCnt()).isGreaterThan(0);

            // Shut down the executor while the task is still queued (never executed normally).
            fixture.executorProvider.shutdownNow();

            assertThat(blockerInterrupted.get()).isTrue();
            assertThat(listenerCalls.get()).as("discarded cleanup task must not invoke listener").isZero();
            assertThat(pooledPayload.refCnt()).as("CleanupTask must release discarded pooled payload").isZero();
            assertThat(connection.sentPermits.get()).isEqualTo(1);
        } finally {
            releaseExternal.countDown();
            fixture.close();
        }
    }

    @Test(timeOut = 30000)
    public void testListenerReleasesMessageThenThrowsDoesNotDoubleReleaseOrUseAfterRecycle() throws Exception {
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();
        CountDownLatch listenerRan = new CountDownLatch(1);

        ConsumerInterceptor<byte[]> wrappingInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, null);
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, wrappingInterceptor, (c, msg) -> {
            msg.release();
            listenerRan.countDown();
            throw new RuntimeException("simulated listener failure after release");
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "release-then-throw");
            assertThat(listenerRan.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(fixture.consumer);

            assertThat(wrapperReleases.get()).as("must not double-release after listener already released")
                    .isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(connection.sentPermits.get()).isEqualTo(2);
        }
    }

    @Test(timeOut = 30000)
    public void testPreDeliveryExceptionReleasesPooledMessageAndWithholdsPermit() throws Exception {
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicInteger faultTriggered = new AtomicInteger();
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();
        AtomicInteger listenerCalls = new AtomicInteger();

        ConsumerInterceptor<byte[]> failingBeforeDeliveryInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, null) {
                    @Override
                    public int getRedeliveryCount() {
                        faultTriggered.incrementAndGet();
                        throw new IllegalStateException("pre-delivery tracking failure");
                    }
                };
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, failingBeforeDeliveryInterceptor, (c, msg) -> {
            listenerCalls.incrementAndGet();
            msg.release();
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "pre-delivery-error");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(faultTriggered.get()).isEqualTo(1);
            assertThat(listenerCalls.get()).isZero();
            assertThat(wrapperReleases.get()).as("undelivered message must be released once").isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(connection.sentRedelivers.get())
                    .as("persistent pre-delivery failure must not trigger an infinite redelivery loop")
                    .isZero();
            assertThat(connection.sentPermits.get())
                    .as("pre-delivery failure must withhold FLOW so later messages cannot skip undelivered message")
                    .isEqualTo(1);

            // Reconnection cleanly re-grants 1 permit because inFlight returned to 0.
            assertThat(fixture.consumer.changeToConnecting()).isTrue();
            Connection reconnected = new Connection();
            CompletableFuture<Void> reopen = fixture.consumer.connectionOpened(reconnected.cnx);
            reconnected.subscribeReply.complete(null);
            reopen.get(5, TimeUnit.SECONDS);
            assertThat(reconnected.sentPermits.get()).isEqualTo(1);
        }
    }

    @Test(timeOut = 30000)
    public void testPreDeliveryFailureAfterReconnectStillSendsDeferredInitialPermit() throws Exception {
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicInteger faultTriggered = new AtomicInteger();
        AtomicInteger listenerCalls = new AtomicInteger();
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();

        ConsumerInterceptor<byte[]> failingBeforeDeliveryInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, null) {
                    @Override
                    public int getRedeliveryCount() {
                        faultTriggered.incrementAndGet();
                        throw new IllegalStateException("old-connection pre-delivery failure");
                    }
                };
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, failingBeforeDeliveryInterceptor, (c, msg) -> {
            listenerCalls.incrementAndGet();
            msg.release();
        })) {
            Connection oldConnection = new Connection();
            CompletableFuture<Void> firstOpen = fixture.consumer.connectionOpened(oldConnection.cnx);
            oldConnection.subscribeReply.complete(null);
            firstOpen.get(5, TimeUnit.SECONDS);
            assertThat(oldConnection.sentPermits.get()).isEqualTo(1);

            // I: Queue old-connection message on externalPinnedExecutor (inFlight == 1).
            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);
            deliverSingleMessage(fixture.consumer, oldConnection.cnx, 1, 1, 0, "old-fail-after-reconnect");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            // R: Reconnect completes while old task is still queued; initial permit is deferred to the task.
            assertThat(fixture.consumer.changeToConnecting()).isTrue();
            Connection newConnection = new Connection();
            CompletableFuture<Void> reopen = fixture.consumer.connectionOpened(newConnection.cnx);
            newConnection.subscribeReply.complete(null);
            reopen.get(5, TimeUnit.SECONDS);
            assertThat(newConnection.sentPermits.get())
                    .as("reconnect defers initial permit while old task is still in flight")
                    .isZero();

            // F: Old task fails before delivery; it must release the old message and still grant the
            // new connection's deferred initial permit so the consumer does not permanently stall.
            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(faultTriggered.get()).isEqualTo(1);
            assertThat(listenerCalls.get()).isZero();
            assertThat(wrapperReleases.get()).isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(newConnection.sentRedelivers.get()).isZero();
            assertThat(newConnection.sentPermits.get())
                    .as("new connection must receive its deferred initial permit after old task finishes")
                    .isEqualTo(1);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testReleaseExceptionOnStaleDropDoesNotDoubleRelease() throws Exception {
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicInteger listenerCalls = new AtomicInteger();
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();
        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();

        ConsumerInterceptor<byte[]> throwingReleaseInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, null) {
                    @Override
                    public void release() {
                        super.release();
                        throw new IllegalStateException("wrapper release cleanup failure");
                    }
                };
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, throwingReleaseInterceptor, (c, msg) -> {
            listenerCalls.incrementAndGet();
            msg.release();
        })) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);

            blockExternalExecutor(fixture.consumer, externalBlocked, releaseExternal, blockerDone);
            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "stale-throw-release");
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            fixture.consumer.redeliverUnacknowledgedMessages();
            releaseExternal.countDown();
            blockerDone.get(5, TimeUnit.SECONDS);
            awaitExternalExecutor(fixture.consumer);

            assertThat(listenerCalls.get()).isZero();
            assertThat(wrapperReleases.get())
                    .as("throwing release() must not be invoked a second time")
                    .isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(connection.sentPermits.get()).isEqualTo(2);
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 30000)
    public void testBeforeConsumeReplacementPreservesDecryptFailListenerDispatch() throws Exception {
        List<String> decryptFailValues = new CopyOnWriteArrayList<>();
        List<String> normalListenerValues = new CopyOnWriteArrayList<>();
        CountDownLatch decryptFailCalled = new CountDownLatch(1);

        ConsumerInterceptor<byte[]> stripEncryptionCtxInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> beforeConsume(Consumer<byte[]> consumer, Message<byte[]> message) {
                return new DelegatingMessageWrapper(message, new AtomicInteger(), null) {
                    @Override
                    public Optional<EncryptionContext> getEncryptionCtx() {
                        return Optional.empty();
                    }
                };
            }
        };

        DecryptFailListener<byte[]> decryptFailListener = (c, msg) -> {
            try {
                decryptFailValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            } finally {
                msg.release();
                decryptFailCalled.countDown();
            }
        };

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, stripEncryptionCtxInterceptor, (c, msg) -> {
            normalListenerValues.add(new String(msg.getValue(), StandardCharsets.UTF_8));
            msg.release();
        }, null, decryptFailListener)) {
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);

            EncryptionContext encryptedCtx = new EncryptionContext();
            encryptedCtx.setEncrypted(true);
            ByteBuf payload = Unpooled.copiedBuffer("encrypted-payload", StandardCharsets.UTF_8);
            MessageImpl<byte[]> encryptedMessage;
            try {
                encryptedMessage = MessageImpl.create(fixture.consumer.getTopic(), new MessageIdImpl(1, 1, -1),
                        new MessageMetadata().setProducerName("p").setSequenceId(1)
                                .setPublishTime(System.currentTimeMillis()),
                        payload, Optional.of(encryptedCtx), connection.cnx, Schema.BYTES, 0, true, 0);
            } finally {
                payload.release();
            }

            fixture.consumer.internalPinnedExecutor.submit(() ->
                    fixture.consumer.enqueueMessageAndCheckBatchReceive(encryptedMessage)).get(5, TimeUnit.SECONDS);
            assertThat(decryptFailCalled.await(5, TimeUnit.SECONDS)).isTrue();
            awaitExternalExecutor(fixture.consumer);

            assertThat(decryptFailValues).containsExactly("encrypted-payload");
            assertThat(normalListenerValues).isEmpty();
            assertThat(connection.sentPermits.get()).isEqualTo(2);
        }
    }

    @Test(timeOut = 30000)
    public void testSubmissionFailureReleasesWrapperOutsideIncomingQueueLock() throws Exception {
        AtomicInteger wrapperReleases = new AtomicInteger();
        AtomicBoolean releasedWithoutIncomingQueueLock = new AtomicBoolean(false);
        AtomicReference<ByteBuf> wrappedPayload = new AtomicReference<>();
        AtomicReference<ZeroQueueConsumerImpl<byte[]>> consumerRef = new AtomicReference<>();

        ConsumerInterceptor<byte[]> wrappingInterceptor = new NoOpInterceptor() {
            @Override
            public Message<byte[]> onArrival(Consumer<byte[]> consumer, Message<byte[]> message) {
                if (message instanceof MessageImpl<byte[]> impl) {
                    wrappedPayload.set(impl.getDataBuffer());
                }
                return new DelegatingMessageWrapper(message, wrapperReleases, () -> {
                    ZeroQueueConsumerImpl<byte[]> c = consumerRef.get();
                    // Verify incomingQueueLock is genuinely NOT held by this thread (tryLock() would be a
                    // false positive on ReentrantLock) and consumer monitor can be acquired safely.
                    boolean heldByCurrent = ((ReentrantLock) c.incomingQueueLock).isHeldByCurrentThread();
                    synchronized (c) {
                        releasedWithoutIncomingQueueLock.set(!heldByCurrent);
                    }
                });
            }
        };

        ExecutorService rejectingExecutor = mock(ExecutorService.class);
        when(rejectingExecutor.isShutdown()).thenReturn(false);
        doAnswer(invocation -> {
            throw new RejectedExecutionException("simulated rejection");
        }).when(rejectingExecutor).execute(any(Runnable.class));

        ExecutorProvider rejectingProvider = mock(ExecutorProvider.class);
        when(rejectingProvider.isShutdown()).thenReturn(false);
        when(rejectingProvider.getExecutor()).thenReturn(rejectingExecutor);
        when(rejectingProvider.getExecutor(any())).thenReturn(rejectingExecutor);

        try (TestZeroQueueConsumer fixture = new TestZeroQueueConsumer(
                true, SubscriptionType.Exclusive, wrappingInterceptor, (c, msg) -> { }, rejectingProvider, null)) {
            consumerRef.set(fixture.consumer);
            Connection connection = new Connection();
            CompletableFuture<Void> opened = fixture.consumer.connectionOpened(connection.cnx);
            connection.subscribeReply.complete(null);
            opened.get(5, TimeUnit.SECONDS);
            assertThat(connection.sentPermits.get()).isEqualTo(1);

            deliverSingleMessage(fixture.consumer, connection.cnx, 1, 1, 0, "rejected-submit");
            // Wait deterministically for the uncaught exception handler on the exiting worker thread.
            Throwable uncaught = fixture.firstUncaughtInternalException.get(5, TimeUnit.SECONDS);
            fixture.consumer.internalPinnedExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            assertThat(uncaught)
                    .isInstanceOf(RejectedExecutionException.class)
                    .hasMessage("simulated rejection");
            assertThat(wrapperReleases.get()).isEqualTo(1);
            assertThat(wrappedPayload.get().refCnt()).isZero();
            assertThat(releasedWithoutIncomingQueueLock.get())
                    .as("custom wrapper.release() must run after incomingQueueLock is unlocked")
                    .isTrue();
            assertThat(connection.sentRedelivers.get())
                    .as("executor rejection must not trigger an infinite redelivery loop")
                    .isZero();
            assertThat(connection.sentPermits.get())
                    .as("executor rejection must withhold FLOW so later messages cannot skip undelivered message")
                    .isEqualTo(1);

            // Reconnection cleanly re-grants 1 permit because inFlight returned to 0.
            assertThat(fixture.consumer.changeToConnecting()).isTrue();
            Connection reconnected = new Connection();
            CompletableFuture<Void> reopen = fixture.consumer.connectionOpened(reconnected.cnx);
            reconnected.subscribeReply.complete(null);
            reopen.get(5, TimeUnit.SECONDS);
            assertThat(reconnected.sentPermits.get()).isEqualTo(1);
        }
    }

    private static void blockExternalExecutor(ConsumerImpl<?> consumer,
                                              CountDownLatch blocked,
                                              CountDownLatch release,
                                              CompletableFuture<Void> done) throws Exception {
        consumer.externalPinnedExecutor.get().execute(() -> {
            blocked.countDown();
            try {
                if (!release.await(20, TimeUnit.SECONDS)) {
                    done.completeExceptionally(new AssertionError("Timed out waiting to release external executor"));
                } else {
                    done.complete(null);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                done.completeExceptionally(e);
            }
        });
        assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
    }

    private static void awaitExternalExecutor(ConsumerImpl<?> consumer) throws Exception {
        CompletableFuture<Void> done = new CompletableFuture<>();
        consumer.externalPinnedExecutor.get().execute(() -> done.complete(null));
        done.get(5, TimeUnit.SECONDS);
    }

    private static void deliverSingleMessage(ConsumerImpl<byte[]> consumer, ClientCnx cnx,
                                             long ledgerId, long entryId, long epoch, String value) {
        ByteBuf payload = Unpooled.copiedBuffer(value, StandardCharsets.UTF_8);
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("p")
                .setSequenceId(entryId)
                .setPublishTime(System.currentTimeMillis());
        ByteBuf headersAndPayload = Commands.serializeMetadataAndPayload(
                Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();
        CommandMessage cmd = new CommandMessage()
                .setConsumerId(consumer.consumerId)
                .setRedeliveryCount(0)
                .setConsumerEpoch(epoch);
        cmd.setMessageId().setLedgerId(ledgerId).setEntryId(entryId);
        try {
            consumer.messageReceived(cmd, headersAndPayload, cnx);
        } finally {
            headersAndPayload.release();
        }
    }

    private static class NoOpInterceptor implements ConsumerInterceptor<byte[]> {
        @Override
        public void close() {
        }

        @Override
        public Message<byte[]> beforeConsume(Consumer<byte[]> consumer, Message<byte[]> message) {
            return message;
        }

        @Override
        public void onAcknowledge(Consumer<byte[]> consumer, MessageId messageId, Throwable exception) {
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

    private static class DelegatingMessageWrapper implements Message<byte[]> {
        private final Message<byte[]> delegate;
        private final AtomicInteger releaseCalls;
        private final Runnable onRelease;

        private DelegatingMessageWrapper(Message<byte[]> delegate, AtomicInteger releaseCalls, Runnable onRelease) {
            this.delegate = delegate;
            this.releaseCalls = releaseCalls;
            this.onRelease = onRelease;
        }

        @Override
        public Map<String, String> getProperties() {
            return delegate.getProperties();
        }

        @Override
        public boolean hasProperty(String name) {
            return delegate.hasProperty(name);
        }

        @Override
        public String getProperty(String name) {
            return delegate.getProperty(name);
        }

        @Override
        public byte[] getData() {
            return delegate.getData();
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public byte[] getValue() {
            return delegate.getValue();
        }

        @Override
        public MessageId getMessageId() {
            return delegate.getMessageId();
        }

        @Override
        public long getPublishTime() {
            return delegate.getPublishTime();
        }

        @Override
        public long getEventTime() {
            return delegate.getEventTime();
        }

        @Override
        public long getSequenceId() {
            return delegate.getSequenceId();
        }

        @Override
        public String getProducerName() {
            return delegate.getProducerName();
        }

        @Override
        public boolean hasKey() {
            return delegate.hasKey();
        }

        @Override
        public String getKey() {
            return delegate.getKey();
        }

        @Override
        public boolean hasBase64EncodedKey() {
            return delegate.hasBase64EncodedKey();
        }

        @Override
        public byte[] getKeyBytes() {
            return delegate.getKeyBytes();
        }

        @Override
        public boolean hasOrderingKey() {
            return delegate.hasOrderingKey();
        }

        @Override
        public byte[] getOrderingKey() {
            return delegate.getOrderingKey();
        }

        @Override
        public String getTopicName() {
            return delegate.getTopicName();
        }

        @Override
        public Optional<EncryptionContext> getEncryptionCtx() {
            return delegate.getEncryptionCtx();
        }

        @Override
        public int getRedeliveryCount() {
            return delegate.getRedeliveryCount();
        }

        @Override
        public byte[] getSchemaVersion() {
            return delegate.getSchemaVersion();
        }

        @Override
        public Optional<byte[]> getSchemaId() {
            return delegate.getSchemaId();
        }

        @Override
        public boolean isReplicated() {
            return delegate.isReplicated();
        }

        @Override
        public String getReplicatedFrom() {
            return delegate.getReplicatedFrom();
        }

        @Override
        public void release() {
            if (onRelease != null) {
                onRelease.run();
            }
            releaseCalls.incrementAndGet();
            delegate.release();
        }

        @Override
        public boolean hasBrokerPublishTime() {
            return delegate.hasBrokerPublishTime();
        }

        @Override
        public Optional<Long> getBrokerPublishTime() {
            return delegate.getBrokerPublishTime();
        }

        @Override
        public boolean hasIndex() {
            return delegate.hasIndex();
        }

        @Override
        public Optional<Long> getIndex() {
            return delegate.getIndex();
        }
    }

    private static final class TestZeroQueueConsumer implements AutoCloseable {
        private final ExecutorProvider executorProvider;
        private final boolean ownsExecutorProvider;
        private final CompletableFuture<Throwable> firstUncaughtInternalException = new CompletableFuture<>();
        private final ExecutorService internalExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "zero-queue-internal-test");
            thread.setUncaughtExceptionHandler((t, e) -> firstUncaughtInternalException.complete(e));
            return thread;
        });
        private final PulsarClientImpl client;
        private final ZeroQueueConsumerImpl<byte[]> consumer;

        TestZeroQueueConsumer(boolean poolMessages, SubscriptionType subscriptionType,
                              ConsumerInterceptor<byte[]> interceptor, MessageListener<byte[]> listener) {
            this(poolMessages, subscriptionType, interceptor, listener, null, null);
        }

        TestZeroQueueConsumer(boolean poolMessages, SubscriptionType subscriptionType,
                              ConsumerInterceptor<byte[]> interceptor, MessageListener<byte[]> listener,
                              ExecutorProvider customExecutorProvider,
                              DecryptFailListener<byte[]> decryptFailListener) {
            if (customExecutorProvider != null) {
                this.executorProvider = customExecutorProvider;
                this.ownsExecutorProvider = false;
            } else {
                this.executorProvider = new ExecutorProvider(1, "zero-queue-listener-test");
                this.ownsExecutorProvider = true;
            }
            client = ClientTestFixtures.createPulsarClientMock(executorProvider, internalExecutor);
            client.getConfiguration().setStatsIntervalSeconds(0);
            when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
            when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
            when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
            AtomicLong requestIds = new AtomicLong(1);
            when(client.newRequestId()).thenAnswer(invocation -> requestIds.getAndIncrement());
            when(client.newConsumerId()).thenReturn(1L);

            ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
            conf.setSubscriptionName("zero-queue-listener-test");
            conf.setSubscriptionMode(SubscriptionMode.NonDurable);
            conf.setSubscriptionType(subscriptionType);
            conf.setReceiverQueueSize(0);
            conf.setAutoScaledReceiverQueueSizeEnabled(false);
            conf.setPoolMessages(poolMessages);
            conf.setMessageListener(listener);
            if (decryptFailListener != null) {
                conf.setDecryptFailListener(decryptFailListener);
            }

            CompletableFuture<Consumer<byte[]>> subscribeFuture = new CompletableFuture<>();
            ConsumerInterceptors<byte[]> interceptors = interceptor == null
                    ? null : new ConsumerInterceptors<>(Collections.singletonList(interceptor));
            consumer = (ZeroQueueConsumerImpl<byte[]>) ConsumerImpl.newConsumerImpl(
                    client, "non-persistent://public/default/zero-queue-listener-test",
                    conf, executorProvider, -1, false, subscribeFuture,
                    null, Schema.BYTES, interceptors, true);
        }

        @Override
        public void close() {
            try {
                if (consumer.getState() != HandlerState.State.Closed) {
                    consumer.closeAsync().get(5, TimeUnit.SECONDS);
                }
            } catch (Exception ignored) {
                // Best-effort close for tests that intentionally hold responses or shut down executors early.
            } finally {
                internalExecutor.shutdownNow();
                if (ownsExecutorProvider) {
                    executorProvider.shutdownNow();
                }
                client.timer().stop();
            }
        }
    }

    private static final class Connection {
        private final ClientCnx cnx = mock(ClientCnx.class);
        private final AtomicInteger sentPermits = new AtomicInteger();
        private final AtomicInteger sentRedelivers = new AtomicInteger();
        private final CompletableFuture<ProducerResponse> subscribeReply = new CompletableFuture<>();
        private final CompletableFuture<ProducerResponse> closeReply = new CompletableFuture<>();
        private boolean holdCloseResponse;
        private Runnable onFlowSent;

        Connection() {
            ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
            Channel channel = mock(Channel.class);
            ChannelPromise voidPromise = mock(ChannelPromise.class);
            ChannelFuture writeFuture = mock(ChannelFuture.class);
            when(cnx.ctx()).thenReturn(ctx);
            when(cnx.channel()).thenReturn(channel);
            when(cnx.getMaxMessageSize()).thenReturn(Commands.DEFAULT_MAX_MESSAGE_SIZE);
            when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(20);
            when(ctx.channel()).thenReturn(channel);
            when(ctx.voidPromise()).thenReturn(voidPromise);
            when(channel.isActive()).thenReturn(true);
            when(ctx.writeAndFlush(any(), any(ChannelPromise.class))).thenAnswer(invocation -> {
                ByteBuf frame = invocation.getArgument(0);
                boolean isFlow = false;
                try {
                    BaseCommand command = parseCommand(frame);
                    if (command.getType() == BaseCommand.Type.FLOW) {
                        sentPermits.addAndGet(command.getFlow().getMessagePermits());
                        isFlow = true;
                    } else if (command.getType() == BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES) {
                        sentRedelivers.incrementAndGet();
                    }
                } finally {
                    frame.release();
                }
                if (isFlow && onFlowSent != null) {
                    onFlowSent.run();
                }
                return writeFuture;
            });
            when(cnx.sendRequestWithId(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
                ByteBuf frame = invocation.getArgument(0);
                try {
                    BaseCommand command = parseCommand(frame);
                    if (command.getType() == BaseCommand.Type.SUBSCRIBE) {
                        return subscribeReply;
                    }
                    if (command.getType() == BaseCommand.Type.CLOSE_CONSUMER && holdCloseResponse) {
                        return closeReply;
                    }
                } finally {
                    frame.release();
                }
                return CompletableFuture.completedFuture(null);
            });
            doAnswer(invocation -> null).when(cnx).registerConsumer(anyLong(), any());
            doAnswer(invocation -> null).when(cnx).removeConsumer(anyLong());
        }

        private static BaseCommand parseCommand(ByteBuf frame) {
            ByteBuf duplicate = frame.duplicate();
            duplicate.skipBytes(4);
            int cmdSize = duplicate.readInt();
            BaseCommand command = new BaseCommand();
            command.parseFrom(duplicate, cmdSize);
            return command;
        }
    }
}
