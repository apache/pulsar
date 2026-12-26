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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.channel.ChannelHandlerContext;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.common.util.JsonUtil;
import org.apache.pulsar.client.impl.ConsumerBase;
import org.apache.pulsar.client.impl.PartitionedProducerImpl;
import org.apache.pulsar.client.impl.ProducerBase;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse.LookupType;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.Metadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.CommandUtils;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class ClientErrorsTest {

    MockBrokerService mockBrokerService;
    private static final int ASYNC_EVENT_COMPLETION_WAIT = 100;

    private static final String ASSERTION_ERROR = "AssertionError";

    @BeforeClass(alwaysRun = true)
    public void setup() {
        mockBrokerService = new MockBrokerService();
        mockBrokerService.start();
    }

    @AfterClass(alwaysRun = true)
    public void teardown() {
        if (mockBrokerService != null) {
            mockBrokerService.stop();
        }
    }

    @Test
    public void testMockBrokerService() throws PulsarClientException {
        // test default actions of mock broker service
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        try {
            Consumer<byte[]> consumer = client.newConsumer().topic("persistent://prop/ns/t1")
                    .subscriptionName("sub1").subscribe();

            Producer<byte[]> producer = client.newProducer().topic("persistent://prop/ns/t1").create();
            Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);
            producer.send("message".getBytes());
            Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

            consumer.unsubscribe();

            producer.close();
            consumer.close();
        } catch (Exception e) {
            fail("None of the mocked operations should throw a client side exception");
        }
    }

    @DataProvider(name = "legacyFailoverMetadata")
    public Object[][] legacyFailoverMetadata() {
        return new Object[][]{{false, 0, 1000}, {true, 0, 1024}, {false, 2, 1000}, {true, 2, 1024}};
    }

    @Test(dataProvider = "legacyFailoverMetadata")
    public void testFailoverMetadataWithLegacyBroker(boolean hasFeatureFlags, int partitions, int applicationSize)
            throws Exception {
        Map<String, String> properties = Map.of("k", "x".repeat(applicationSize - 1));
        Map<String, Map<String, String>> receivedMetadata = new ConcurrentHashMap<>();
        mockBrokerService.setHandleConnect((ctx, connect) -> {
            BaseCommand response = new BaseCommand().setType(BaseCommand.Type.CONNECTED);
            response.setConnected().setServerVersion("legacy").setProtocolVersion(connect.getProtocolVersion());
            if (hasFeatureFlags) {
                response.getConnected().setFeatureFlags().setSupportsTopicWatchers(true);
            }
            ctx.writeAndFlush(Commands.serializeWithSize(response));
        });
        mockBrokerService.setHandlePartitionLookup((ctx, request) ->
                ctx.writeAndFlush(Commands.newPartitionMetadataResponse(partitions, request.getRequestId())));
        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            Map<String, String> metadata = CommandUtils.metadataFromCommand(subscribe);
            receivedMetadata.put(subscribe.getTopic(), metadata);
            try {
                // Legacy brokers charge the entire wire metadata map against the application limit.
                Metadata.validateMetadata(metadata, 1024);
                ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
            } catch (IllegalArgumentException e) {
                ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.MetadataError,
                        e.getMessage()));
            }
        });
        try (PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(5, TimeUnit.SECONDS).build()) {
            try (Consumer<byte[]> consumer = client.newConsumer().topic("persistent://prop/ns/failover-legacy")
                    .subscriptionName("sub1").subscriptionType(SubscriptionType.Failover)
                    .properties(properties).subscribe()) {
                assertThat(consumer.isConnected()).isTrue();
                assertThat(receivedMetadata).hasSize(partitions == 0 ? 1 : partitions)
                        .allSatisfy((topic, metadata) -> assertThat(metadata).isEqualTo(properties));
            }
        } finally {
            mockBrokerService.resetHandleConnect();
            mockBrokerService.resetHandlePartitionLookup();
            mockBrokerService.resetHandleSubscribe();
        }
    }

    @Test
    public void testFailoverInstanceIdSurvivesLegacyBrokerReconnect() throws Exception {
        String applicationKey = "__pulsar_consumer_instance_id";
        Map<String, String> properties = Map.of(applicationKey, "x".repeat(1024 - applicationKey.length()));
        Map<String, Map<String, String>> receivedMetadata = new ConcurrentHashMap<>();
        Map<String, String> instanceIds = new ConcurrentHashMap<>();
        AtomicBoolean hasFeatureFlags = new AtomicBoolean(true);
        AtomicReference<ChannelHandlerContext> channel = new AtomicReference<>();
        AtomicInteger subscriptions = new AtomicInteger();
        mockBrokerService.setHandleConnect((ctx, connect) -> {
            channel.set(ctx);
            BaseCommand response = new BaseCommand().setType(BaseCommand.Type.CONNECTED);
            response.setConnected().setServerVersion("legacy").setProtocolVersion(connect.getProtocolVersion());
            if (hasFeatureFlags.get()) {
                response.getConnected().setFeatureFlags().setSupportsTopicWatchers(true);
            }
            ctx.writeAndFlush(Commands.serializeWithSize(response));
        });
        mockBrokerService.setHandlePartitionLookup((ctx, request) ->
                ctx.writeAndFlush(Commands.newPartitionMetadataResponse(2, request.getRequestId())));
        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            Map<String, String> metadata = CommandUtils.metadataFromCommand(subscribe);
            receivedMetadata.put(subscribe.getTopic(), metadata);
            instanceIds.put(subscribe.getTopic(), subscribe.getConsumerInstanceId());
            try {
                // Legacy brokers ignore the optional identity field and validate the unchanged metadata map.
                Metadata.validateMetadata(metadata, 1024);
                ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
                subscriptions.incrementAndGet();
            } catch (IllegalArgumentException e) {
                ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.MetadataError,
                        e.getMessage()));
            }
        });
        try (PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(5, TimeUnit.SECONDS).build()) {
            try (Consumer<byte[]> consumer = client.newConsumer().topic("persistent://prop/ns/failover-reconnect")
                    .subscriptionName("sub1").subscriptionType(SubscriptionType.Failover)
                    .properties(properties).subscribe()) {
                assertThat(instanceIds).hasSize(2);
                String instanceId = instanceIds.values().iterator().next();
                assertThat(instanceId).hasSize(Commands.MAX_CONSUMER_INSTANCE_ID_LENGTH);
                assertThat(instanceIds.values()).containsOnly(instanceId);
                for (int phase = 0; phase < 2; phase++) {
                    hasFeatureFlags.set(phase != 0);
                    channel.get().close().sync();
                    int expectedSubscriptions = (phase + 2) * 2;
                    Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                        assertThat(subscriptions.get()).isGreaterThanOrEqualTo(expectedSubscriptions);
                        assertThat(consumer.isConnected()).isTrue();
                        assertThat(instanceIds.values()).containsOnly(instanceId);
                        assertThat(receivedMetadata.values()).allSatisfy(metadata ->
                                assertThat(metadata).isEqualTo(properties));
                    });
                }
            }
        } finally {
            mockBrokerService.resetHandleConnect();
            mockBrokerService.resetHandlePartitionLookup();
            mockBrokerService.resetHandleSubscribe();
        }
    }

    @Test
    public void testProducerCreateFailWithoutRetry() throws Exception {
        producerCreateFailWithoutRetry("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedProducerCreateFailWithoutRetry() throws Exception {
        producerCreateFailWithoutRetry("persistent://prop/ns/part-t1");
    }

    private void producerCreateFailWithoutRetry(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (counter.incrementAndGet() == 2) {
                // piggyback unknown error to relay assertion failure
                ctx.writeAndFlush(
                        Commands.newError(producer.getRequestId(), ServerError.UnknownError, ASSERTION_ERROR));
                return;
            }
            ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, "msg"));
        });

        try {
            client.newProducer().topic(topic).create();
        } catch (Exception e) {
            if (e.getMessage().equals(ASSERTION_ERROR)) {
                fail("Producer create should not retry on auth error");
            }
            assertTrue(e instanceof PulsarClientException.AuthorizationException);
        }
        mockBrokerService.resetHandleProducer();
    }

    @Test
    public void testProducerCreateSuccessAfterRetry() throws Exception {
        producerCreateSuccessAfterRetry("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedProducerCreateSuccessAfterRetry() throws Exception {
        producerCreateSuccessAfterRetry("persistent://prop/ns/part-t1");
    }

    private void producerCreateSuccessAfterRetry(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (counter.incrementAndGet() == 2) {
                ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                        SchemaVersion.Empty));
                return;
            }
            ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.ServiceNotReady, "msg"));
        });

        try {
            client.newProducer().topic(topic).create();
        } catch (Exception e) {
            fail("Should not fail");
        }

        mockBrokerService.resetHandleProducer();
    }

    @Test
    public void testProducerCreateFailAfterRetryTimeout() throws Exception {
        producerCreateFailAfterRetryTimeout("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedProducerCreateFailAfterRetryTimeout() throws Exception {
        producerCreateFailAfterRetryTimeout("persistent://prop/ns/part-t1");
    }

    private void producerCreateFailAfterRetryTimeout(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(1, TimeUnit.SECONDS).build();
        final AtomicInteger counter = new AtomicInteger(0);
        final AtomicInteger closeProducerCounter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (counter.incrementAndGet() == 2) {
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException e) {
                    // do nothing
                }
            }
            ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.ServiceNotReady, "msg"));
        });

        mockBrokerService.setHandleCloseProducer((ctx, closeProducer) -> {
            closeProducerCounter.incrementAndGet();
        });

        try {
            client.newProducer().topic(topic).create();
            fail("Should have failed");
        } catch (Exception e) {
            // we fail even on the retriable error
            assertTrue(e instanceof PulsarClientException);
        }
        // There is a small race condition here because the producer's timeout both fails the client creation
        // and triggers sending CloseProducer.
        Awaitility.await().until(() -> closeProducerCounter.get() == 1);
        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleCloseProducer();
    }

    @Test
    public void testCreatedProducerSendsCloseProducerAfterTimeout() throws Exception {
        producerCreatedThenFailsRetryTimeout("persistent://prop/ns/t1");
    }

    @Test
    public void testCreatedPartitionedProducerSendsCloseProducerAfterTimeout() throws Exception {
        producerCreatedThenFailsRetryTimeout("persistent://prop/ns/part-t1");
    }

    private void producerCreatedThenFailsRetryTimeout(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(1, TimeUnit.SECONDS).build();
        final AtomicInteger producerCounter = new AtomicInteger(0);
        final AtomicInteger closeProducerCounter = new AtomicInteger(0);
        final AtomicReference<Runnable> triggerReconnect = new AtomicReference<>();

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            int producerCount = producerCounter.incrementAndGet();
            if (producerCount == 1) {
                long producerId = producer.getProducerId();
                triggerReconnect.set(() -> ctx.writeAndFlush(Commands.newCloseProducer(producerId, -1)));
                ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "producer1",
                        SchemaVersion.Empty));
            } else if (producerCount != 2) {
                // Respond to subsequent requests to prevent timeouts
                ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "producer1",
                        SchemaVersion.Empty));
            }
            // Don't respond to the second Producer command to ensure timeout
        });

        mockBrokerService.setHandleCloseProducer((ctx, closeProducer) -> {
            closeProducerCounter.incrementAndGet();
            ctx.writeAndFlush(Commands.newSuccess(closeProducer.getRequestId()));
        });

        // Finish initial creation before triggering reconnect. Closing with the first success can supersede the
        // queued resend task and make initial creation time out instead of testing a reconnect timeout.
        client.newProducer().topic(topic).create();
        triggerReconnect.get().run();
        // The reconnect request times out and triggers CloseProducer. The third Producer command may arrive
        // before the assertion, so either 2 or 3 requests is valid.
        Awaitility.await().until(() -> closeProducerCounter.get() == 1);
        Awaitility.await().until(() -> producerCounter.get() == 2 || producerCounter.get() == 3);
        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleCloseProducer();
    }

    @Test
    public void testCreatedConsumerSendsCloseConsumerAfterTimeout() throws Exception {
        consumerCreatedThenFailsRetryTimeout("persistent://prop/ns/t1");
    }

    @Test
    public void testCreatedPartitionedConsumerSendsCloseConsumerAfterTimeout() throws Exception {
        consumerCreatedThenFailsRetryTimeout("persistent://prop/ns/part-t1");
    }

    private void consumerCreatedThenFailsRetryTimeout(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(1, TimeUnit.SECONDS).build();
        final AtomicInteger subscribeCounter = new AtomicInteger(0);
        final AtomicInteger closeConsumerCounter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            int subscribeCount = subscribeCounter.incrementAndGet();
            if (subscribeCount == 1) {
                ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
                // Trigger reconnect
                ctx.writeAndFlush(Commands.newCloseConsumer(subscribe.getConsumerId(), -1, null, null));
            } else if (subscribeCount != 2) {
                // Respond to subsequent requests to prevent timeouts
                ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
            }
            // Don't respond to the second Subscribe command to ensure timeout
        });

        mockBrokerService.setHandleCloseConsumer((ctx, closeConsumer) -> {
            closeConsumerCounter.incrementAndGet();
            ctx.writeAndFlush(Commands.newSuccess(closeConsumer.getRequestId()));
        });

        // Create consumer (subscribe) should succeed then upon closure, it should reattempt creation. The first
        // request will time out, which triggers CloseConsumer. The client might send the third Subscribe command before
        // the below assertion, so we pass with 2 or 3.
        client.newConsumer().topic(topic).subscriptionName("test").subscribe();
        Awaitility.await().until(() -> closeConsumerCounter.get() == 1);
        Awaitility.await().until(() -> subscribeCounter.get() == 2 || subscribeCounter.get() == 3);
        mockBrokerService.resetHandleSubscribe();
        mockBrokerService.resetHandleCloseConsumer();
    }

    @Test
    public void testProducerFailDoesNotFailOtherProducer() throws Exception {
        producerFailDoesNotFailOtherProducer("persistent://prop/ns/t1", "persistent://prop/ns/t2");
    }

    @Test
    public void testPartitionedProducerFailDoesNotFailOtherProducer() throws Exception {
        producerFailDoesNotFailOtherProducer("persistent://prop/ns/part-t1", "persistent://prop/ns/part-t2");
    }

    private void producerFailDoesNotFailOtherProducer(String topic1, String topic2) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (counter.incrementAndGet() == 2) {
                // fail second producer
                ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                    SchemaVersion.Empty));

        });

        ProducerBase<byte[]> producer1 = (ProducerBase<byte[]>) client.newProducer().topic(topic1).create();

        ProducerBase<byte[]> producer2 = null;
        try {
            producer2 = (ProducerBase<byte[]>) client.newProducer().topic(topic2).create();
            fail("Should have failed");
        } catch (Exception e) {
            // ok
        }

        assertTrue(producer1.isConnected());
        assertFalse(producer2 != null && producer2.isConnected());

        mockBrokerService.resetHandleProducer();
    }

    @Test
    public void testProducerContinuousRetryAfterSendFail() throws Exception {
        producerContinuousRetryAfterSendFail("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedProducerContinuousRetryAfterSendFail() throws Exception {
        producerContinuousRetryAfterSendFail("persistent://prop/ns/part-t1");
    }

    private void producerContinuousRetryAfterSendFail(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            int i = counter.incrementAndGet();
            if (i == 1 || i == 5) {
                // succeed on 1st and 5th attempts
                ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                        SchemaVersion.Empty));
                return;
            }
            ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.PersistenceError, "msg"));
        });

        final AtomicInteger msgCounter = new AtomicInteger(0);
        mockBrokerService.setHandleSend((ctx, send, headersAndPayload) -> {
            // fail send once, but succeed later
            if (msgCounter.incrementAndGet() == 1) {
                ctx.writeAndFlush(Commands.newSendError(0, 0, ServerError.PersistenceError, "Send Failed"));
                return;
            }
            ctx.writeAndFlush(Commands.newSendReceipt(0, 0, 0, 1, 1));
        });

        try {
            Producer<byte[]> producer = client.newProducer().topic(topic).create();
            producer.send("message".getBytes());
        } catch (Exception e) {
            fail("Should not fail");
        }

        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleSend();
    }

    @Test
    public void testSubscribeFailWithoutRetry() throws Exception {
        subscribeFailWithoutRetry("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedSubscribeFailWithoutRetry() throws Exception {
        subscribeFailWithoutRetry("persistent://prop/ns/part-t1");
    }

    @Test
    public void testLookupWithDisconnection() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);
        String topic = "persistent://prop/ns/t1";

        mockBrokerService.setHandlePartitionLookup((ctx, lookup) -> {
            ctx.writeAndFlush(Commands.newPartitionMetadataResponse(0, lookup.getRequestId()));
        });

        mockBrokerService.setHandleLookup((ctx, lookup) -> {
            if (counter.incrementAndGet() == 1) {
                // piggyback unknown error to relay assertion failure
                ctx.close();
                return;
            }
            ctx.writeAndFlush(
                    Commands.newLookupResponse(mockBrokerService.getBrokerAddress(), null, true, LookupType.Connect,
                            lookup.getRequestId(), false));
        });

        try {
            client.newConsumer().topic(topic).subscriptionName("sub1").subscribe();
        } catch (Exception e) {
            if (e.getMessage().equals(ASSERTION_ERROR)) {
                fail("Subscribe should not retry on persistence error");
            }
            assertTrue(e instanceof PulsarClientException.BrokerPersistenceException);
        }
        mockBrokerService.resetHandlePartitionLookup();
        mockBrokerService.resetHandleLookup();

    }

    private void subscribeFailWithoutRetry(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(1, TimeUnit.SECONDS).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            if (counter.incrementAndGet() == 2) {
                // piggyback unknown error to relay assertion failure
                ctx.writeAndFlush(
                        Commands.newError(subscribe.getRequestId(), ServerError.UnknownError, ASSERTION_ERROR));
                return;
            }
            ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.PersistenceError, "msg"));
        });

        try {
            client.newConsumer().topic(topic).subscriptionName("sub1").subscribe();
        } catch (Exception e) {
            if (e.getMessage().equals(ASSERTION_ERROR)) {
                fail("Subscribe should not retry on persistence error");
            }
            assertTrue(e instanceof PulsarClientException.BrokerPersistenceException);
        }
        mockBrokerService.resetHandleSubscribe();
    }

    @Test
    public void testSubscribeSuccessAfterRetry() throws Exception {
        subscribeSuccessAfterRetry("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedSubscribeSuccessAfterRetry() throws Exception {
        subscribeSuccessAfterRetry("persistent://prop/ns/part-t1");
    }

    private void subscribeSuccessAfterRetry(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            if (counter.incrementAndGet() == 2) {
                ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
                return;
            }
            ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.ServiceNotReady, "msg"));
        });

        try {
            client.newConsumer().topic(topic).subscriptionName("sub1").subscribe();
        } catch (Exception e) {
            fail("Should not fail");
        }

        mockBrokerService.resetHandleSubscribe();
    }

    @Test
    public void testSubscribeFailAfterRetryTimeout() throws Exception {
        subscribeFailAfterRetryTimeout("persistent://prop/ns/t1");
    }

    @Test
    public void testPartitionedSubscribeFailAfterRetryTimeout() throws Exception {
        subscribeFailAfterRetryTimeout("persistent://prop/ns/part-t1");
    }

    private void subscribeFailAfterRetryTimeout(String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress())
                .operationTimeout(200, TimeUnit.MILLISECONDS).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            if (counter.incrementAndGet() == 2) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    // do nothing
                }
            }
            ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.ServiceNotReady, "msg"));
        });

        try {
            client.newConsumer().topic(topic).subscriptionName("sub1").subscribe();
            fail("Should have failed");
        } catch (Exception e) {
            // we fail even on the retriable error
            assertTrue(e instanceof PulsarClientException);
        }

        mockBrokerService.resetHandleSubscribe();
    }

    @Test
    public void testSubscribeFailDoesNotFailOtherConsumer() throws Exception {
        subscribeFailDoesNotFailOtherConsumer("persistent://prop/ns/t1", "persistent://prop/ns/t2");
    }

    @Test
    public void testPartitionedSubscribeFailDoesNotFailOtherConsumer() throws Exception {
        subscribeFailDoesNotFailOtherConsumer("persistent://prop/ns/part-t1", "persistent://prop/ns/part-t2");
    }

    private void subscribeFailDoesNotFailOtherConsumer(String topic1, String topic2) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        final AtomicInteger counter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            if (counter.incrementAndGet() == 2) {
                // fail second producer
                ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));

        });

        ConsumerBase<byte[]> consumer1 = (ConsumerBase<byte[]>) client.newConsumer().topic(topic1)
                .subscriptionName("sub1").subscribe();

        ConsumerBase<byte[]> consumer2 = null;
        try {
            consumer2 = (ConsumerBase<byte[]>) client.newConsumer().topic(topic2).subscriptionName("sub1").subscribe();
            fail("Should have failed");
        } catch (Exception e) {
            // ok
        }

        assertTrue(consumer1.isConnected());
        assertFalse(consumer2 != null && consumer2.isConnected());

        mockBrokerService.resetHandleSubscribe();
    }

    // failed to connect to partition at initialization step if a producer which connects to broker as lazy-loading mode
    @Test
    public void testPartitionedProducerFailOnInitialization() throws Throwable {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getHttpAddress()).build();
        final AtomicInteger producerCounter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (producerCounter.incrementAndGet() == 1) {
                ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                    SchemaVersion.Empty));
        });

        try {
            client.newProducer()
                    .enableLazyStartPartitionedProducers(true)
                    .accessMode(ProducerAccessMode.Shared)
                    .topic("persistent://prop/ns/multi-part-t1").create();
            fail("Should have failed with an authorization error");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.AuthorizationException);
        }
        assertEquals(producerCounter.get(), 1);

        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleCloseProducer();
    }
    @SuppressWarnings("deprecation")

    // failed to connect to partition at sending step if a producer which connects to broker as lazy-loading mode
    @Test
    public void testPartitionedProducerFailOnSending() throws Throwable {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getHttpAddress()).build();
        final AtomicInteger producerCounter = new AtomicInteger(0);
        final AtomicInteger closeCounter = new AtomicInteger(0);
        final String topicName = "persistent://prop/ns/multi-part-t1";

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (producerCounter.incrementAndGet() == 2) {
                ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                    SchemaVersion.Empty));
        });

        mockBrokerService.setHandleSend((ctx, send, headersAndPayload) ->
            ctx.writeAndFlush(Commands.newSendReceipt(send.getProducerId(), send.getSequenceId(),
                    send.getHighestSequenceId(), 0L, 0L))
        );

        mockBrokerService.setHandleCloseProducer((ctx, closeProducer) -> {
            ctx.writeAndFlush(Commands.newSuccess(closeProducer.getRequestId()));
            closeCounter.incrementAndGet();
        });

        final PartitionedProducerImpl<byte[]> producer = (PartitionedProducerImpl<byte[]>) client.newProducer()
                .enableLazyStartPartitionedProducers(true)
                .accessMode(ProducerAccessMode.Shared)
                .topic(topicName)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.RoundRobinPartition)
                .create();

        try {
            producer.send("msg".getBytes());
            fail("Should have failed with an not connected exception");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.NotConnectedException);
            assertEquals(producer.getProducers().size(), 1);
        }

        try {
            // recreate failed producer
            for (int i = 0; i < client.getPartitionsForTopic(topicName).get().size(); i++) {
                producer.send("msg".getBytes());
            }
            assertEquals(producer.getProducers().size(), client.getPartitionsForTopic(topicName).get().size());
            assertEquals(producerCounter.get(), 5);
        } catch (Exception e) {
            fail();
        }

        // should not call close
        assertEquals(closeCounter.get(), 0);

        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleCloseProducer();
    }

    // if a producer which doesn't connect as lazy-loading mode fails to connect while creating partitioned producer,
    // it should close all successful connections of other producers and fail
    @Test
    public void testOneProducerFailShouldCloseAllProducersInPartitionedProducer() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getHttpAddress()).build();
        final AtomicInteger producerCounter = new AtomicInteger(0);
        final AtomicInteger closeCounter = new AtomicInteger(0);

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            if (producerCounter.incrementAndGet() == 3) {
                ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                    SchemaVersion.Empty));
        });

        mockBrokerService.setHandleCloseProducer((ctx, closeProducer) -> {
            ctx.writeAndFlush(Commands.newSuccess(closeProducer.getRequestId()));
            closeCounter.incrementAndGet();
        });

        try {
            client.newProducer().topic("persistent://prop/ns/multi-part-t1").create();
            fail("Should have failed with an authorization error");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.AuthorizationException);
            // should call close for 3 partitions
            assertEquals(closeCounter.get(), 3);
        }

        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleCloseProducer();
    }

    // if a consumer fails to subscribe while creating partitioned consumer, it should close all successful connections
    // of other consumers and fail
    @Test
    public void testOneConsumerFailShouldCloseAllConsumersInPartitionedConsumer() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getHttpAddress()).build();
        final AtomicInteger subscribeCounter = new AtomicInteger(0);
        final AtomicInteger closeCounter = new AtomicInteger(0);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            System.err.println("subscribeCounter: " + subscribeCounter.get());
            if (subscribeCounter.incrementAndGet() == 3) {
                ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.AuthorizationError, "msg"));
                return;
            }
            ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
        });

        mockBrokerService.setHandleCloseConsumer((ctx, closeConsumer) -> {
            ctx.writeAndFlush(Commands.newSuccess(closeConsumer.getRequestId()));
            closeCounter.incrementAndGet();
        });

        try {
            client.newConsumer().topic("persistent://prop/ns/multi-part-t1").subscriptionName("sub1").subscribe();
            fail("Should have failed with an authorization error");
        } catch (PulsarClientException.AuthorizationException e) {
        }

        // should call close for 3 partitions
        assertEquals(closeCounter.get(), 3);

        mockBrokerService.resetHandleSubscribe();
        mockBrokerService.resetHandleCloseConsumer();
    }

    @Test
    public void testFlowSendWhenPartitionedSubscribeCompletes() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getHttpAddress()).build();

        AtomicInteger subscribed = new AtomicInteger();
        AtomicBoolean fail = new AtomicBoolean(false);

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            subscribed.incrementAndGet();
            ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));

        });

        mockBrokerService.setHandleFlow((ctx, sendFlow) -> {
            if (subscribed.get() != 4) {
                fail.set(true);
            }
        });

        client.newConsumer().topic("persistent://prop/ns/multi-part-t1").subscriptionName("sub1").subscribe();

        if (fail.get()) {
            fail("Flow command should have been sent after all 4 partitions subscribe successfully");
        }

        mockBrokerService.resetHandleSubscribe();
        mockBrokerService.resetHandleFlow();
    }

    // Run this test multiple times to reproduce race conditions on reconnection logic
    @Test(invocationCount = 10, groups = "broker-api")
    public void testProducerReconnect() throws Exception {
        AtomicInteger numOfConnections = new AtomicInteger();
        AtomicReference<ChannelHandlerContext> channelCtx = new AtomicReference<>();
        AtomicBoolean msgSent = new AtomicBoolean();
        mockBrokerService.setHandleConnect((ctx, connect) -> {
            channelCtx.set(ctx);
            ctx.writeAndFlush(Commands.newConnected(connect.getProtocolVersion(), false, false));
            if (numOfConnections.incrementAndGet() == 2) {
                // close the cnx immediately when trying to connect the 2nd time
                ctx.channel().close();
            }
        });

        mockBrokerService.setHandleProducer((ctx, produce) -> {
            ctx.writeAndFlush(Commands.newProducerSuccess(produce.getRequestId(), "default-producer",
                    SchemaVersion.Empty));
        });

        mockBrokerService.setHandleSend((ctx, sendCmd, headersAndPayload) -> {
            msgSent.set(true);
            ctx.writeAndFlush(Commands.newSendReceipt(0, 0, 0, 1, 1));
        });

        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        Producer<byte[]> producer = client.newProducer().topic("persistent://prop/ns/t1").create();

        // close the cnx after creating the producer
        channelCtx.get().channel().close().get();

        producer.send(new byte[0]);

        assertTrue(msgSent.get());
        assertTrue(numOfConnections.get() >= 3);

        mockBrokerService.resetHandleConnect();
        mockBrokerService.resetHandleProducer();
        mockBrokerService.resetHandleSend();
    }

    @Test
    public void testConsumerReconnect() throws Exception {
        AtomicInteger numOfConnections = new AtomicInteger();
        AtomicReference<ChannelHandlerContext> channelCtx = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        mockBrokerService.setHandleConnect((ctx, connect) -> {
            channelCtx.set(ctx);
            ctx.writeAndFlush(Commands.newConnected(connect.getProtocolVersion(), false, false));
            if (numOfConnections.incrementAndGet() == 2) {
                // close the cnx immediately when trying to connect the 2nd time
                ctx.channel().close();
            }
            if (numOfConnections.get() == 3) {
                latch.countDown();
            }
        });

        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            ctx.writeAndFlush(Commands.newSuccess(subscribe.getRequestId()));
        });

        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
        client.newConsumer().topic("persistent://prop/ns/t1").subscriptionName("sub1").subscribe();

        // close the cnx after creating the producer
        channelCtx.get().channel().close();
        latch.await(5, TimeUnit.SECONDS);

        assertEquals(numOfConnections.get(), 3);

        mockBrokerService.resetHandleConnect();
        mockBrokerService.resetHandleSubscribe();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCommandErrorMessageIsNull() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();

        mockBrokerService.setHandleProducer((ctx, producer) -> {
            try {
                ctx.writeAndFlush(Commands.newError(producer.getRequestId(), ServerError.AuthorizationError, null));
            } catch (Exception e) {
                fail("Send error command failed", e);
            }
        });

        try {
            client.newProducer().topic("persistent://prop/ns/t1").create();
            fail();
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.AuthorizationException);
            Map<String, String> map = JsonUtil.fromJson(e.getMessage(), Map.class);
            assertEquals(map.get("errorMsg"), "");
        }
        mockBrokerService.resetHandleProducer();
    }

    @DataProvider
    public Object[][] pendingCreations() {
        // The number of requests that wait for the broker: a partitioned producer starts with its first partition
        return new Object[][] {
                {"producer", 0, 1}, {"producer", 2, 1},
                {"consumer", 0, 1}, {"consumer", 2, 2},
                {"multi-topics consumer", 0, 2}, {"multi-topics consumer", 2, 4},
                {"reader", 0, 1}, {"reader", 2, 2},
        };
    }

    @Test(dataProvider = "pendingCreations", timeOut = 60_000)
    public void testClientCloseFailsPendingCreation(String kind, int partitions, int requests) throws Exception {
        CountDownLatch pendingRequests = new CountDownLatch(requests);
        mockBrokerService.setHandlePartitionLookup((ctx, request) ->
                ctx.writeAndFlush(Commands.newPartitionMetadataResponse(partitions, request.getRequestId())));
        mockBrokerService.setHandleProducer((ctx, producer) -> {
            // The producer has to wait until the current exclusive producer is gone
            ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer", -1,
                    SchemaVersion.Empty, Optional.empty(), false));
            pendingRequests.countDown();
        });
        // The broker doesn't answer
        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> pendingRequests.countDown());
        try {
            @Cleanup
            PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                    .serviceUrl(mockBrokerService.getBrokerAddress()).listenerThreads(1).build();
            keepListenerThreadBusy(client);
            CompletableFuture<?> creation = createAsync(client, kind);
            assertThat(pendingRequests.await(10, TimeUnit.SECONDS)).as("requests reached the broker").isTrue();
            assertThat(creation).as("creation while the broker has not completed it").isNotDone();

            client.close();

            assertThat(creation).as("creation after the client was closed").failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        } finally {
            mockBrokerService.resetHandlePartitionLookup();
            mockBrokerService.resetHandleProducer();
            mockBrokerService.resetHandleSubscribe();
        }
    }

    // The thread that runs the message listeners can be busy until the client interrupts it
    private static void keepListenerThreadBusy(PulsarClientImpl client) {
        client.externalExecutorProvider().getExecutor().execute(() -> {
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static CompletableFuture<?> createAsync(PulsarClient client, String kind) {
        String topic = "persistent://prop/ns/close-t1";
        return switch (kind) {
            case "producer" -> client.newProducer().topic(topic)
                    .accessMode(ProducerAccessMode.WaitForExclusive).createAsync();
            case "consumer" -> client.newConsumer().topic(topic).subscriptionName("sub1").subscribeAsync();
            case "multi-topics consumer" -> client.newConsumer().topic(topic, "persistent://prop/ns/close-t2")
                    .subscriptionName("sub1").subscribeAsync();
            case "reader" -> client.newReader().topic(topic).startMessageId(MessageId.earliest).createAsync();
            default -> throw new IllegalArgumentException(kind);
        };
    }

    // The client uses one connection to the broker, so it has handled everything that the broker sent before the answer
    private static void awaitAnswersHandled(PulsarClient client) throws Exception {
        client.getPartitionsForTopic("persistent://prop/ns/close-t1").get(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] rejectedSubscribes() {
        return new Object[][] {{"consumer", 2, 2}, {"multi-topics consumer", 0, 2}, {"reader", 2, 2}};
    }

    // The subscribe has failed already when the client closes, but its cleanup still waits for the listener thread
    @Test(dataProvider = "rejectedSubscribes", timeOut = 60_000)
    public void testClientCloseCompletesRejectedSubscribe(String kind, int partitions, int requests) throws Exception {
        CountDownLatch rejectedRequests = new CountDownLatch(requests);
        mockBrokerService.setHandlePartitionLookup((ctx, request) ->
                ctx.writeAndFlush(Commands.newPartitionMetadataResponse(partitions, request.getRequestId())));
        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.AuthorizationError, "msg"));
            rejectedRequests.countDown();
        });
        try {
            @Cleanup
            PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                    .serviceUrl(mockBrokerService.getBrokerAddress()).listenerThreads(1).build();
            keepListenerThreadBusy(client);
            CompletableFuture<?> creation = createAsync(client, kind);
            assertThat(rejectedRequests.await(10, TimeUnit.SECONDS)).as("requests reached the broker").isTrue();
            awaitAnswersHandled(client);
            assertThat(creation).as("creation while the listener thread is busy").isNotDone();

            client.close();

            assertThat(creation).as("creation after the client was closed").failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.AuthorizationException.class);
        } finally {
            mockBrokerService.resetHandlePartitionLookup();
            mockBrokerService.resetHandleSubscribe();
        }
    }

    // The close fails the creation of a new partition's producer that the partition update still waits for
    @Test(timeOut = 120_000)
    public void testCloseProducerDuringPartitionUpdate() throws Exception {
        AtomicInteger partitions = new AtomicInteger(2);
        CountDownLatch pendingRequest = new CountDownLatch(1);
        Map<Long, String> topics = new ConcurrentHashMap<>();
        List<Runnable> closesOfNewProducers = new CopyOnWriteArrayList<>();
        mockBrokerService.setHandlePartitionLookup((ctx, request) ->
                ctx.writeAndFlush(Commands.newPartitionMetadataResponse(partitions.get(), request.getRequestId())));
        mockBrokerService.setHandleProducer((ctx, producer) -> {
            topics.put(producer.getProducerId(), producer.getTopic());
            if (producer.getTopic().endsWith("-partition-2")) {
                // The broker doesn't answer
                pendingRequest.countDown();
            } else {
                ctx.writeAndFlush(Commands.newProducerSuccess(producer.getRequestId(), "default-producer",
                        SchemaVersion.Empty));
            }
        });
        mockBrokerService.setHandleCloseProducer((ctx, closeProducer) -> {
            long requestId = closeProducer.getRequestId();
            Runnable answer = () -> ctx.writeAndFlush(Commands.newSuccess(requestId));
            if (TopicName.getPartitionIndex(topics.get(closeProducer.getProducerId())) < 2) {
                answer.run();
            } else {
                closesOfNewProducers.add(answer);
            }
        });
        try {
            @Cleanup
            PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
            PartitionedProducerImpl<byte[]> producer = (PartitionedProducerImpl<byte[]>) client.newProducer()
                    .topic("persistent://prop/ns/close-t1")
                    .autoUpdatePartitionsInterval(1, TimeUnit.SECONDS).create();
            partitions.set(6);
            assertThat(pendingRequest.await(10, TimeUnit.SECONDS)).as("request reached the broker").isTrue();
            Awaitility.await().untilAsserted(() ->
                    assertThat(producer.getProducers()).filteredOn(ProducerImpl::isConnected).hasSize(5));

            CompletableFuture<Void> close = producer.closeAsync();

            Awaitility.await().untilAsserted(() -> assertThat(closesOfNewProducers).hasSize(3));
            awaitAnswersHandled(client);
            assertThat(close).as("close while the broker has not closed the new producers").isNotDone();
            closesOfNewProducers.forEach(Runnable::run);
            assertThat(close).succeedsWithin(Duration.ofSeconds(10));
        } finally {
            mockBrokerService.resetHandlePartitionLookup();
            mockBrokerService.resetHandleProducer();
            mockBrokerService.resetHandleCloseProducer();
        }
    }

    // When the subscribe of a partition fails, the consumers of the topic's other partitions are closed
    @Test(timeOut = 30_000)
    public void testSubscribeErrorIsNotHiddenByPendingSubscribe() throws Exception {
        String topic = "persistent://prop/ns/close-t1";
        CountDownLatch pendingRequest = new CountDownLatch(1);
        mockBrokerService.setHandleSubscribe((ctx, subscribe) -> {
            if (subscribe.getTopic().endsWith("-partition-0")) {
                // The broker doesn't answer
                pendingRequest.countDown();
            } else {
                ctx.writeAndFlush(Commands.newError(subscribe.getRequestId(), ServerError.AuthorizationError, "msg"));
            }
        });
        try {
            @Cleanup
            PulsarClient client = PulsarClient.builder().serviceUrl(mockBrokerService.getBrokerAddress()).build();
            CompletableFuture<Consumer<byte[]>> creation = client.newConsumer()
                    .topic(topic + "-partition-0", topic + "-partition-1").subscriptionName("sub1").subscribeAsync();

            assertThat(creation).failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.AuthorizationException.class);
            assertThat(pendingRequest.getCount()).as("subscribe requests of partition 0 to come").isZero();
        } finally {
            mockBrokerService.resetHandleSubscribe();
        }
    }
}
