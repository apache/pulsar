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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.policies.data.ConsumerStats;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ZeroQueueListenerEpochTest extends SharedPulsarBaseTest {

    @DataProvider(name = "epochSubscriptionTypes")
    public static Object[][] epochSubscriptionTypes() {
        return new Object[][] {{SubscriptionType.Exclusive}, {SubscriptionType.Failover}};
    }

    @Test(dataProvider = "epochSubscriptionTypes", timeOut = 60000)
    public void testQueuedZeroQueueListenerFiltersStaleEpochAndSendsSingleFlow(SubscriptionType subscriptionType)
            throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch listenerReceived = new CountDownLatch(1);
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        List<Long> receivedEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "0".equals(msg.getValue()), firstArrived);

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(subscriptionType)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         long epoch = ((MessageImpl<String>) msg).getConsumerEpoch();
                         receivedValues.add(msg.getValue());
                         receivedEpochs.add(epoch);
                         ackFutures.add(c.acknowledgeAsync(msg));
                         listenerReceived.countDown();
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("0");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            // Barrier ensures onArrival and canEnqueueMessage finished queueing the listener task.
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, null)) {
                consumer.redeliverUnacknowledgedMessages();
                releaseExternal.countDown();
                blockerDone.get(10, TimeUnit.SECONDS);

                assertThat(listenerReceived.await(10, TimeUnit.SECONDS)).isTrue();
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();

                // Exact wire sequence: REDELIVER -> FLOW(1) -> MESSAGE(epoch=1) -> ACK -> FLOW(1).
                assertThat(gate.eventTypes()).containsExactly(
                        BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES,
                        BaseCommand.Type.FLOW,
                        BaseCommand.Type.MESSAGE,
                        BaseCommand.Type.ACK,
                        BaseCommand.Type.FLOW);
                assertThat(gate.flowPermitsBefore(BaseCommand.Type.MESSAGE))
                        .as("stale epoch drop refunds exactly one FLOW permit for %s", subscriptionType)
                        .isEqualTo(1);
                gate.assertPermitBalanceBounded(1);
                assertThat(receivedValues).containsExactly("0");
                assertThat(receivedEpochs).containsExactly(1L);
                assertThat(consumer.getStats().getNumMsgsReceived())
                        .as("dropped stale epoch message must not be counted as received")
                        .isEqualTo(1L);
                consumer.getLastMessageIdsAsync().get(10, TimeUnit.SECONDS);
                assertThat(getBrokerAvailablePermits(topic, subName, consumer.getConsumerName())).isEqualTo(1);
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(dataProvider = "epochSubscriptionTypes", timeOut = 60000)
    public void testBeforeConsumeRedeliveryFiltersStaleEpochMessage(SubscriptionType subscriptionType)
            throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch enteredBeforeConsume = new CountDownLatch(1);
        CountDownLatch releaseBeforeConsume = new CountDownLatch(1);
        CompletableFuture<Void> beforeConsumeWait = new CompletableFuture<>();
        CountDownLatch listenerReceived = new CountDownLatch(1);
        List<Long> receivedEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = new NoOpStringInterceptor() {
            @Override
            public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
                if ("0".equals(message.getValue()) && enteredBeforeConsume.getCount() > 0) {
                    enteredBeforeConsume.countDown();
                    try {
                        if (!releaseBeforeConsume.await(20, TimeUnit.SECONDS)) {
                            beforeConsumeWait.completeExceptionally(
                                    new AssertionError("Timed out waiting to release beforeConsume"));
                        } else {
                            beforeConsumeWait.complete(null);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        beforeConsumeWait.completeExceptionally(e);
                    }
                }
                return message;
            }
        };

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(subscriptionType)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         receivedEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                         ackFutures.add(c.acknowledgeAsync(msg));
                         listenerReceived.countDown();
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            producer.send("0");
            assertThat(enteredBeforeConsume.await(10, TimeUnit.SECONDS)).isTrue();

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, null)) {
                consumer.redeliverUnacknowledgedMessages();
                releaseBeforeConsume.countDown();
                beforeConsumeWait.get(10, TimeUnit.SECONDS);

                assertThat(listenerReceived.await(10, TimeUnit.SECONDS)).isTrue();
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();

                assertThat(gate.eventTypes()).containsExactly(
                        BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES,
                        BaseCommand.Type.FLOW,
                        BaseCommand.Type.MESSAGE,
                        BaseCommand.Type.ACK,
                        BaseCommand.Type.FLOW);
                assertThat(gate.flowPermitsBefore(BaseCommand.Type.MESSAGE)).isEqualTo(1);
                gate.assertPermitBalanceBounded(1);
                assertThat(receivedEpochs).containsExactly(1L);
                assertThat(consumer.getStats().getNumMsgsReceived()).isEqualTo(1L);
            } finally {
                releaseBeforeConsume.countDown();
            }
        } finally {
            releaseBeforeConsume.countDown();
        }
    }

    @Test(dataProvider = "epochSubscriptionTypes", timeOut = 60000)
    public void testQueuedZeroQueueListenerCumulativeAckDoesNotLoseMessages(SubscriptionType subscriptionType)
            throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch msg0Delivered = new CountDownLatch(1);
        CountDownLatch releaseMsg0 = new CountDownLatch(1);
        CompletableFuture<Void> msg0Wait = new CompletableFuture<>();
        CountDownLatch msg1Arrived = new CountDownLatch(1);
        CountDownLatch redeliveryDone = new CountDownLatch(2);
        AtomicBoolean redeliverPhase = new AtomicBoolean(false);
        List<String> postRedeliveryValues = new CopyOnWriteArrayList<>();
        List<Long> postRedeliveryEpochs = new CopyOnWriteArrayList<>();
        List<Throwable> listenerErrors = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "1".equals(msg.getValue()), msg1Arrived);

        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(subscriptionType)
                .receiverQueueSize(0)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .intercept(interceptor)
                .messageListener((c, msg) -> {
                    if (!redeliverPhase.get()) {
                        // Leave "0" unacknowledged to simulate processing failure, then block before "1" runs.
                        msg0Delivered.countDown();
                        try {
                            if (!releaseMsg0.await(20, TimeUnit.SECONDS)) {
                                msg0Wait.completeExceptionally(new AssertionError("Timed out releasing msg0"));
                            } else {
                                msg0Wait.complete(null);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            msg0Wait.completeExceptionally(e);
                        }
                        return;
                    }
                    postRedeliveryValues.add(msg.getValue());
                    postRedeliveryEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                    try {
                        c.acknowledgeCumulative(msg);
                    } catch (Throwable t) {
                        listenerErrors.add(t);
                    } finally {
                        redeliveryDone.countDown();
                    }
                })
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        try {
            producer.send("0");
            assertThat(msg0Delivered.await(10, TimeUnit.SECONDS)).isTrue();

            // Queue a blocker immediately behind "0" so "1" (epoch 0) queues behind the blocker on external executor.
            CountDownLatch secondBlockerEntered = new CountDownLatch(1);
            CountDownLatch releaseSecondBlocker = new CountDownLatch(1);
            CompletableFuture<Void> secondBlockerDone = new CompletableFuture<>();
            consumer.externalPinnedExecutor.get().execute(() -> {
                secondBlockerEntered.countDown();
                try {
                    if (!releaseSecondBlocker.await(20, TimeUnit.SECONDS)) {
                        secondBlockerDone.completeExceptionally(
                                new AssertionError("Timed out releasing second blocker"));
                    } else {
                        secondBlockerDone.complete(null);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    secondBlockerDone.completeExceptionally(e);
                }
            });
            try {
                releaseMsg0.countDown();
                msg0Wait.get(10, TimeUnit.SECONDS);
                assertThat(secondBlockerEntered.await(10, TimeUnit.SECONDS)).isTrue();

                // "0" returned its permit without acking; broker now dispatches "1" with epoch 0.
                producer.send("1");
                assertThat(msg1Arrived.await(10, TimeUnit.SECONDS)).isTrue();
                consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

                // Bump epoch to 1 while "1" (epoch 0) is queued on externalPinnedExecutor.
                redeliverPhase.set(true);
                consumer.redeliverUnacknowledgedMessages();
            } finally {
                releaseSecondBlocker.countDown();
            }
            secondBlockerDone.get(10, TimeUnit.SECONDS);

            assertThat(redeliveryDone.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(listenerErrors).isEmpty();
            assertThat(postRedeliveryValues).containsExactly("0", "1");
            assertThat(postRedeliveryEpochs).containsExactly(1L, 1L);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(admin.topics().getStats(topic).getSubscriptions().get(subName).getMsgBacklog())
                            .isZero());
        } finally {
            releaseMsg0.countDown();
        }
    }

    @Test(timeOut = 60000)
    public void testQueuedZeroQueueListenerStaleEpochWhilePausedAndResumed() throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch listenerReceived = new CountDownLatch(1);
        List<Long> receivedEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "0".equals(msg.getValue()), firstArrived);

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(SubscriptionType.Exclusive)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         receivedEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                         ackFutures.add(c.acknowledgeAsync(msg));
                         listenerReceived.countDown();
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("0");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, null)) {
                consumer.pause();
                consumer.redeliverUnacknowledgedMessages();
                releaseExternal.countDown();
                blockerDone.get(10, TimeUnit.SECONDS);

                awaitListenerTasks(consumer);
                gate.awaitWrites();

                assertThat(gate.eventTypes()).containsExactly(BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES);
                assertThat(gate.permits.get()).as("paused stale drop must not send FLOW").isZero();
                assertThat(consumer.getAvailablePermits()).isEqualTo(1);
                assertThat(receivedEpochs).isEmpty();

                consumer.resume();
                assertThat(listenerReceived.await(10, TimeUnit.SECONDS)).isTrue();
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();

                assertThat(gate.eventTypes()).containsExactly(
                        BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES,
                        BaseCommand.Type.FLOW,
                        BaseCommand.Type.MESSAGE,
                        BaseCommand.Type.ACK,
                        BaseCommand.Type.FLOW);
                assertThat(gate.flowPermitsBefore(BaseCommand.Type.MESSAGE)).isEqualTo(1);
                gate.assertPermitBalanceBounded(1);
                assertThat(receivedEpochs).containsExactly(1L);
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    @DataProvider(name = "queuedReconnectCases")
    public static Object[][] queuedReconnectCases() {
        return new Object[][] {
                {false, false},
                {false, true},
                {true, false},
                {true, true}
        };
    }

    @Test(dataProvider = "queuedReconnectCases", timeOut = 60000)
    public void testQueuedListenerReconnectPreservesSinglePermit(boolean staleEpoch,
                                                                 boolean callbackFinishesBeforeSubscribe)
            throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        CompletableFuture<Message<String>> secondReceived = new CompletableFuture<>();
        List<Long> firstEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "first".equals(msg.getValue()), firstArrived);

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(SubscriptionType.Exclusive)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         ackFutures.add(c.acknowledgeAsync(msg));
                         if ("first".equals(msg.getValue())) {
                             firstEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                         } else if ("second".equals(msg.getValue())) {
                             secondReceived.complete(msg);
                         }
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("first");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, BaseCommand.Type.SUBSCRIBE)) {
                admin.topics().unload(topic);
                gate.responseHeld.get(10, TimeUnit.SECONDS);
                assertThat(consumer.getState()).isEqualTo(HandlerState.State.Connecting);

                if (staleEpoch) {
                    consumer.redeliverUnacknowledgedMessages();
                }

                if (callbackFinishesBeforeSubscribe) {
                    releaseExternal.countDown();
                    blockerDone.get(10, TimeUnit.SECONDS);
                    awaitListenerTasks(consumer);
                    gate.awaitWrites();
                    assertThat(gate.permits.get()).as("no FLOW before SUBSCRIBE completes").isZero();
                }

                gate.completeResponse();
                assertThat(consumer.isConnected()).isTrue();
                if (!callbackFinishesBeforeSubscribe) {
                    gate.awaitWrites();
                    assertThat(gate.permits.get())
                            .as("queued callback still owns the single listener permit").isZero();
                    releaseExternal.countDown();
                    blockerDone.get(10, TimeUnit.SECONDS);
                    awaitListenerTasks(consumer);
                }

                if (staleEpoch) {
                    Awaitility.await().atMost(10, TimeUnit.SECONDS)
                            .untilAsserted(() -> assertThat(firstEpochs).containsExactly(1L));
                } else {
                    Awaitility.await().atMost(10, TimeUnit.SECONDS)
                            .untilAsserted(() -> assertThat(firstEpochs).contains(0L));
                    assertThat(firstEpochs).allMatch(epoch -> epoch == 0L);
                }
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();

                // True wire-level permit balance (FLOW - inbound MESSAGE) must stay in [0, 1].
                gate.assertPermitBalanceBounded(1);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertThat(getBrokerAvailablePermits(topic, subName, consumer.getConsumerName()))
                                .isEqualTo(1));

                producer.send("second");
                Message<String> second = secondReceived.get(10, TimeUnit.SECONDS);
                assertThat(second.getValue()).isEqualTo("second");
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();
                gate.assertPermitBalanceBounded(1);
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    @DataProvider(name = "pausedFlags")
    public static Object[][] pausedFlags() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "pausedFlags", timeOut = 60000)
    public void testQueuedZeroQueueListenerStaleEpochPreservesDeferredPermitOnFailedUnsubscribe(boolean paused)
            throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        List<Long> receivedEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "0".equals(msg.getValue()), firstArrived);

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .consumerName("active-listener")
                     .priorityLevel(0)
                     .subscriptionType(SubscriptionType.Failover)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         receivedEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                         ackFutures.add(c.acknowledgeAsync(msg));
                     })
                     .subscribe();
             // Lower-priority standby Failover consumer causes broker to reject unsubscribeAsync(false).
             Consumer<String> standby = client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .consumerName("standby")
                     .priorityLevel(1)
                     .subscriptionType(SubscriptionType.Failover)
                     .receiverQueueSize(0)
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("0");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            if (paused) {
                consumer.pause();
            }

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, BaseCommand.Type.UNSUBSCRIBE)) {
                CompletableFuture<Void> unsubscribe = consumer.unsubscribeAsync(false);
                gate.responseHeld.get(10, TimeUnit.SECONDS);
                assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closing);

                // Bump epoch while unsubscribe is in flight (State.Closing) and let the queued callback drop it.
                consumer.redeliverUnacknowledgedMessages();
                releaseExternal.countDown();
                blockerDone.get(10, TimeUnit.SECONDS);
                awaitListenerTasks(consumer);
                gate.awaitWrites();

                assertThat(gate.permits.get()).as("permit remains deferred while unsubscribe is pending").isZero();
                assertThat(consumer.getAvailablePermits()).isEqualTo(1);
                assertThat(receivedEpochs).isEmpty();

                gate.completeResponse();
                assertThatThrownBy(() -> unsubscribe.get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.BrokerMetadataException.class);
                assertThat(consumer.isConnected()).isTrue();

                if (paused) {
                    gate.awaitWrites();
                    assertThat(gate.permits.get()).as("unsubscribe failure preserves pause").isZero();
                    assertThat(consumer.getAvailablePermits()).isEqualTo(1);
                    consumer.resume();
                }

                // Verify exactly 1 deferred FLOW permit is flushed back to broker upon returning to Ready.
                gate.awaitWrites();
                assertThat(gate.permits.get()).isEqualTo(1);
                assertThat(consumer.getAvailablePermits()).isZero();
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertThat(getBrokerAvailablePermits(topic, subName, consumer.getConsumerName()))
                                .isEqualTo(1));
                assertThat(receivedEpochs).as("stale epoch-0 message was never delivered").isEmpty();
                awaitAckFutures(ackFutures);
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(timeOut = 60000)
    public void testQueuedZeroQueueListenerStaleEpochWithPooledMessages() throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch listenerReceived = new CountDownLatch(1);
        List<Long> receivedEpochs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> ackFutures = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> interceptor = arrivalLatchInterceptor(
                msg -> "0".equals(msg.getValue()), firstArrived);

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(SubscriptionType.Exclusive)
                     .receiverQueueSize(0)
                     .poolMessages(true)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(interceptor)
                     .messageListener((c, msg) -> {
                         try {
                             receivedEpochs.add(((MessageImpl<String>) msg).getConsumerEpoch());
                             ackFutures.add(c.acknowledgeAsync(msg));
                         } finally {
                             msg.release();
                             listenerReceived.countDown();
                         }
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("0");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, null)) {
                consumer.redeliverUnacknowledgedMessages();
                releaseExternal.countDown();
                blockerDone.get(10, TimeUnit.SECONDS);

                assertThat(listenerReceived.await(10, TimeUnit.SECONDS)).isTrue();
                awaitListenerTasks(consumer);
                awaitAckFutures(ackFutures);
                gate.awaitWrites();

                assertThat(gate.eventTypes()).containsExactly(
                        BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES,
                        BaseCommand.Type.FLOW,
                        BaseCommand.Type.MESSAGE,
                        BaseCommand.Type.ACK,
                        BaseCommand.Type.FLOW);
                assertThat(gate.flowPermitsBefore(BaseCommand.Type.MESSAGE)).isEqualTo(1);
                gate.assertPermitBalanceBounded(1);
                assertThat(receivedEpochs).containsExactly(1L);
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    @Test(dataProvider = "epochSubscriptionTypes", timeOut = 60000)
    public void testPreDeliveryExceptionWithholdsPermitPreventsSkipAndRecoversOnReconnect(
            SubscriptionType subscriptionType) throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        AtomicBoolean failPreDelivery = new AtomicBoolean(true);
        AtomicInteger preDeliveryFailureTriggered = new AtomicInteger();
        CountDownLatch faultInjected = new CountDownLatch(1);
        CountDownLatch allReceived = new CountDownLatch(2);
        List<String> receivedValues = new CopyOnWriteArrayList<>();
        List<Throwable> listenerErrors = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> preDeliveryFailureInterceptor = new NoOpStringInterceptor() {
            @Override
            public Message<String> onArrival(Consumer<String> consumer, Message<String> message) {
                if ("0".equals(message.getValue()) && failPreDelivery.get()) {
                    return new FailingRedeliveryCountWrapper(message, () -> {
                        preDeliveryFailureTriggered.incrementAndGet();
                        faultInjected.countDown();
                    });
                }
                return message;
            }
        };

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .subscriptionType(subscriptionType)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(preDeliveryFailureInterceptor)
                     .messageListener((c, msg) -> {
                         receivedValues.add(msg.getValue());
                         try {
                             c.acknowledgeCumulative(msg);
                         } catch (Throwable t) {
                             listenerErrors.add(t);
                         } finally {
                             allReceived.countDown();
                         }
                     })
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, null)) {
                producer.send("0");
                producer.send("1");

                assertThat(faultInjected.await(10, TimeUnit.SECONDS)).isTrue();
                awaitListenerTasks(consumer);
                gate.awaitWrites();
                consumer.getLastMessageIdsAsync().get(10, TimeUnit.SECONDS);

                // Verify the pre-delivery fault genuinely fired once and caused neither a FLOW
                // (which would advance "1" ahead of undelivered "0") nor a REDELIVER livelock.
                assertThat(preDeliveryFailureTriggered.get()).isEqualTo(1);
                assertThat(gate.eventTypes()).containsExactly(BaseCommand.Type.MESSAGE);
                assertThat(gate.permits.get()).isZero();
                assertThat(receivedValues).isEmpty();
                assertThat(getBrokerAvailablePermits(topic, subName, consumer.getConsumerName())).isZero();
            }

            // Clearing the fault and reconnecting must re-grant 1 permit and redeliver "0" then "1" intact.
            failPreDelivery.set(false);
            admin.topics().unload(topic);

            assertThat(allReceived.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(listenerErrors).isEmpty();
            assertThat(receivedValues).containsExactly("0", "1");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(admin.topics().getStats(topic).getSubscriptions().get(subName).getMsgBacklog())
                            .isZero());
        }
    }

    @Test(timeOut = 60000)
    public void testPreDeliveryExceptionDuringFailedUnsubscribeDoesNotDeferPermit() throws Exception {
        final String topic = newTopicName();
        final String subName = "sub";

        CountDownLatch externalBlocked = new CountDownLatch(1);
        CountDownLatch releaseExternal = new CountDownLatch(1);
        CompletableFuture<Void> blockerDone = new CompletableFuture<>();
        CountDownLatch firstArrived = new CountDownLatch(1);
        AtomicInteger preDeliveryFailureTriggered = new AtomicInteger();
        List<String> receivedValues = new CopyOnWriteArrayList<>();

        ConsumerInterceptor<String> failingInterceptor = new NoOpStringInterceptor() {
            @Override
            public Message<String> onArrival(Consumer<String> consumer, Message<String> message) {
                if ("0".equals(message.getValue()) && firstArrived.getCount() > 0) {
                    firstArrived.countDown();
                    return new FailingRedeliveryCountWrapper(message, preDeliveryFailureTriggered::incrementAndGet);
                }
                return message;
            }
        };

        try (PulsarClient client = newPulsarClient();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .consumerName("active-listener")
                     .priorityLevel(0)
                     .subscriptionType(SubscriptionType.Failover)
                     .receiverQueueSize(0)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                     .intercept(failingInterceptor)
                     .messageListener((c, msg) -> {
                         receivedValues.add(msg.getValue());
                         c.acknowledgeAsync(msg);
                     })
                     .subscribe();
             Consumer<String> standby = client.newConsumer(Schema.STRING)
                     .topic(topic)
                     .subscriptionName(subName)
                     .consumerName("standby")
                     .priorityLevel(1)
                     .subscriptionType(SubscriptionType.Failover)
                     .receiverQueueSize(0)
                     .subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            blockExternalExecutor(consumer, externalBlocked, releaseExternal, blockerDone);

            producer.send("0");
            producer.send("1");
            assertThat(firstArrived.await(10, TimeUnit.SECONDS)).isTrue();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

            try (ConsumerCommandGate gate = new ConsumerCommandGate(consumer, BaseCommand.Type.UNSUBSCRIBE)) {
                CompletableFuture<Void> unsubscribe = consumer.unsubscribeAsync(false);
                gate.responseHeld.get(10, TimeUnit.SECONDS);
                assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closing);

                releaseExternal.countDown();
                blockerDone.get(10, TimeUnit.SECONDS);
                awaitListenerTasks(consumer);

                assertThat(preDeliveryFailureTriggered.get()).isEqualTo(1);
                assertThat(consumer.getAvailablePermits())
                        .as("pre-delivery failure during Closing must not defer a permit")
                        .isZero();

                gate.completeResponse();
                assertThatThrownBy(() -> unsubscribe.get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.BrokerMetadataException.class);
                assertThat(consumer.isConnected()).isTrue();

                gate.awaitWrites();
                consumer.getLastMessageIdsAsync().get(10, TimeUnit.SECONDS);
                assertThat(gate.eventTypes()).doesNotContain(BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES);
                assertThat(gate.permits.get())
                        .as("failed unsubscribe recovery must not flush a permit that would advance '1' past '0'")
                        .isZero();
                assertThat(receivedValues).isEmpty();
                assertThat(getBrokerAvailablePermits(topic, subName, consumer.getConsumerName())).isZero();
            } finally {
                releaseExternal.countDown();
            }
        } finally {
            releaseExternal.countDown();
        }
    }

    private static final class FailingRedeliveryCountWrapper implements Message<String> {
        private final Message<String> delegate;
        private final Runnable onFailure;

        private FailingRedeliveryCountWrapper(Message<String> delegate, Runnable onFailure) {
            this.delegate = delegate;
            this.onFailure = onFailure;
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
        public String getValue() {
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
            onFailure.run();
            throw new IllegalStateException("simulated pre-delivery failure");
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

    private static void blockExternalExecutor(ConsumerImpl<?> consumer,
                                              CountDownLatch blocked,
                                              CountDownLatch release,
                                              CompletableFuture<Void> done) throws Exception {
        consumer.externalPinnedExecutor.get().execute(() -> {
            blocked.countDown();
            try {
                if (!release.await(30, TimeUnit.SECONDS)) {
                    done.completeExceptionally(new AssertionError("Timed out waiting to release external executor"));
                } else {
                    done.complete(null);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                done.completeExceptionally(e);
            }
        });
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();
    }

    private static void awaitListenerTasks(ConsumerImpl<?> consumer) throws Exception {
        CompletableFuture<Void> done = new CompletableFuture<>();
        consumer.externalPinnedExecutor.get().execute(() -> done.complete(null));
        done.get(10, TimeUnit.SECONDS);
    }

    private static void awaitAckFutures(List<CompletableFuture<Void>> ackFutures) throws Exception {
        for (CompletableFuture<Void> future : ackFutures) {
            future.get(10, TimeUnit.SECONDS);
        }
    }

    private int getBrokerAvailablePermits(String topicName, String subName, String consumerName) throws Exception {
        List<? extends ConsumerStats> consumers = admin.topics().getStats(topicName)
                .getSubscriptions().get(subName).getConsumers();
        return consumers.stream()
                .filter(c -> consumerName.equals(c.getConsumerName()))
                .findFirst().orElseThrow()
                .getAvailablePermits();
    }

    private static ConsumerInterceptor<String> arrivalLatchInterceptor(Predicate<Message<String>> predicate,
                                                                       CountDownLatch arrived) {
        return new NoOpStringInterceptor() {
            @Override
            public Message<String> onArrival(Consumer<String> consumer, Message<String> message) {
                if (predicate.test(message) && arrived.getCount() > 0) {
                    arrived.countDown();
                }
                return message;
            }
        };
    }

    private static class NoOpStringInterceptor implements ConsumerInterceptor<String> {
        @Override
        public void close() {
        }

        @Override
        public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
            return message;
        }

        @Override
        public void onAcknowledge(Consumer<String> consumer, MessageId messageId, Throwable exception) {
        }

        @Override
        public void onAcknowledgeCumulative(Consumer<String> consumer, MessageId messageId, Throwable exception) {
        }

        @Override
        public void onNegativeAcksSend(Consumer<String> consumer, Set<MessageId> messageIds) {
        }

        @Override
        public void onAckTimeoutSend(Consumer<String> consumer, Set<MessageId> messageIds) {
        }
    }

    private record WireEvent(BaseCommand.Type type, int permits) {
    }

    // Intercept outbound FLOW/ACK/REDELIVER and inbound MESSAGE (and optionally gate SUBSCRIBE/UNSUBSCRIBE)
    // on the real Netty channel so tests can verify exact wire-level permit balance.
    private static final class ConsumerCommandGate extends ChannelDuplexHandler implements AutoCloseable {
        private final ClientCnx cnx;
        private final long consumerId;
        private final BaseCommand.Type gatedRequestType;
        private final CompletableFuture<Void> responseHeld = new CompletableFuture<>();
        private final List<WireEvent> events = new CopyOnWriteArrayList<>();
        private final AtomicInteger permits = new AtomicInteger();
        private volatile boolean recording;
        private long requestId = -1;
        private ByteBuf response;
        private ChannelHandlerContext context;

        private ConsumerCommandGate(ConsumerImpl<?> consumer, BaseCommand.Type gatedRequestType) throws Exception {
            this.cnx = consumer.getClientCnx();
            this.consumerId = consumer.consumerId;
            this.gatedRequestType = gatedRequestType;
            this.recording = gatedRequestType == null;
            cnx.channel().eventLoop().submit(() -> cnx.channel().pipeline()
                    .addBefore(cnx.ctx().name(), "zero-queue-command-gate", this)).get(10, TimeUnit.SECONDS);
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            if (msg instanceof ByteBuf frame) {
                ByteBuf view = frame.duplicate();
                view.skipBytes(Integer.BYTES);
                BaseCommand command = readCommand(view);
                if (gatedRequestType != null && command.getType() == gatedRequestType) {
                    if (gatedRequestType == BaseCommand.Type.SUBSCRIBE
                            && command.getSubscribe().getConsumerId() == consumerId) {
                        requestId = command.getSubscribe().getRequestId();
                        recording = true;
                    } else if (gatedRequestType == BaseCommand.Type.UNSUBSCRIBE
                            && command.getUnsubscribe().getConsumerId() == consumerId) {
                        requestId = command.getUnsubscribe().getRequestId();
                        recording = true;
                    }
                } else if (recording) {
                    if (command.getType() == BaseCommand.Type.FLOW
                            && command.getFlow().getConsumerId() == consumerId) {
                        int delta = command.getFlow().getMessagePermits();
                        events.add(new WireEvent(BaseCommand.Type.FLOW, delta));
                        permits.addAndGet(delta);
                    } else if (command.getType() == BaseCommand.Type.ACK
                            && command.getAck().getConsumerId() == consumerId) {
                        events.add(new WireEvent(BaseCommand.Type.ACK, 0));
                    } else if (command.getType() == BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES
                            && command.getRedeliverUnacknowledgedMessages().getConsumerId() == consumerId) {
                        events.add(new WireEvent(BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES, 0));
                    }
                }
            }
            super.write(ctx, msg, promise);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            BaseCommand command = readCommand(((ByteBuf) msg).duplicate());
            if (recording && command.getType() == BaseCommand.Type.MESSAGE
                    && command.getMessage().getConsumerId() == consumerId) {
                events.add(new WireEvent(BaseCommand.Type.MESSAGE, 0));
            }
            long responseRequestId = switch (command.getType()) {
                case SUCCESS -> command.getSuccess().getRequestId();
                case ERROR -> command.getError().getRequestId();
                default -> -1;
            };
            if (requestId != -1 && responseRequestId == requestId) {
                response = (ByteBuf) msg;
                context = ctx;
                responseHeld.complete(null);
            } else {
                super.channelRead(ctx, msg);
            }
        }

        private List<BaseCommand.Type> eventTypes() {
            return events.stream().map(WireEvent::type).toList();
        }

        private int flowPermitsBefore(BaseCommand.Type marker) {
            int sum = 0;
            boolean found = false;
            for (WireEvent event : events) {
                if (event.type() == marker) {
                    found = true;
                    break;
                }
                if (event.type() == BaseCommand.Type.FLOW) {
                    sum += event.permits();
                }
            }
            assertThat(found).as("expected marker command %s in recorded wire events %s", marker, eventTypes())
                    .isTrue();
            return sum;
        }

        private void assertPermitBalanceBounded(int expectedMaxBalance) {
            int maxBalance = 0;
            int minBalance = 0;
            int balance = 0;
            for (WireEvent event : events) {
                if (event.type() == BaseCommand.Type.FLOW) {
                    balance += event.permits();
                    maxBalance = Math.max(maxBalance, balance);
                } else if (event.type() == BaseCommand.Type.MESSAGE) {
                    balance -= 1;
                    minBalance = Math.min(minBalance, balance);
                }
            }
            assertThat(minBalance)
                    .as("observed inbound MESSAGE must not exceed granted FLOW permits in %s", events)
                    .isGreaterThanOrEqualTo(0);
            assertThat(maxBalance)
                    .as("observed permit balance must stay bounded by %d in %s", expectedMaxBalance, events)
                    .isEqualTo(expectedMaxBalance);
        }

        private static BaseCommand readCommand(ByteBuf view) {
            int commandSize = view.readInt();
            BaseCommand command = new BaseCommand();
            command.parseFrom(view, commandSize);
            return command;
        }

        private void awaitWrites() throws Exception {
            cnx.channel().eventLoop().submit(() -> { }).get(10, TimeUnit.SECONDS);
        }

        private void completeResponse() throws Exception {
            cnx.channel().eventLoop().submit(() -> {
                ByteBuf frame = response;
                response = null;
                context.fireChannelRead(frame);
            }).get(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            cnx.channel().eventLoop().submit(() -> {
                if (response != null) {
                    response.release();
                    response = null;
                }
                cnx.channel().pipeline().remove(this);
            }).get(10, TimeUnit.SECONDS);
        }
    }
}
