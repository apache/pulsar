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
import io.netty.channel.Channel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.common.api.proto.CommandSuccess;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ProducerCloseTest extends SharedPulsarBaseTest {

    /**
     * Param1: Producer enableBatch or not
     * Param2: Send in async way or not.
     */
    @DataProvider(name = "produceConf")
    public Object[][] produceConf() {
        return new Object[][]{
                {true, true},
                {true, false},
                {false, true},
                {false, false}
        };
    }

    /**
     * Param1: Producer enableBatch or not
     * Param2: Send in async way or not.
     */
    @DataProvider(name = "brokenPipeline")
    public Object[][] brokenPipeline() {
        return new Object[][]{
            {true},
            {false}
        };
    }

    @Test(dataProvider = "brokenPipeline")
    public void testProducerCloseCallback2(boolean brokenPipeline) throws Exception {
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) client.newProducer()
                .topic(newTopicName())
                .sendTimeout(5, TimeUnit.SECONDS)
                .maxPendingMessages(0)
                .enableBatching(false)
                .create();
        final TypedMessageBuilder<byte[]> messageBuilder = producer.newMessage();
        final TypedMessageBuilder<byte[]> value = messageBuilder.value("test-msg".getBytes(StandardCharsets.UTF_8));
        producer.getClientCnx().channel().config().setAutoRead(false);
        final CompletableFuture<MessageId> completableFuture = value.sendAsync();
        producer.closeAsync();
        Thread.sleep(3000);
        if (brokenPipeline) {
            producer.getClientCnx().channel().close();
        } else {
            producer.getClientCnx().channel().config().setAutoRead(true);
        }
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            Assert.assertTrue(completableFuture.isDone());
        });
    }

    @Test(timeOut = 10_000)
    public void testProducerCloseCallback() throws Exception {
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) client.newProducer()
                .topic(newTopicName())
                .sendTimeout(5, TimeUnit.SECONDS)
                .maxPendingMessages(0)
                .enableBatching(false)
                .create();
        final TypedMessageBuilder<byte[]> messageBuilder = producer.newMessage();
        final TypedMessageBuilder<byte[]> value = messageBuilder.value("test-msg".getBytes(StandardCharsets.UTF_8));
        producer.getClientCnx().channel().config().setAutoRead(false);
        final CompletableFuture<MessageId> completableFuture = value.sendAsync();
        producer.closeAsync();
        final CommandSuccess commandSuccess = new CommandSuccess();
        PulsarClientImpl clientImpl = (PulsarClientImpl) client;
        commandSuccess.setRequestId(clientImpl.newRequestId() - 1);
        producer.getClientCnx().handleSuccess(commandSuccess);
        Thread.sleep(3000);
        Assert.assertEquals(completableFuture.isDone(), true);
    }

    @Test
    public void testCloseTimeoutFailsPendingSends() throws Exception {
        try (PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder().serviceUrl(getBrokerServiceUrl())
                .operationTimeout(2, TimeUnit.SECONDS).build();
             ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) client.newProducer().topic(newTopicName())
                     .enableBatching(false).sendTimeout(3, TimeUnit.SECONDS).create()) {
            // Withhold both send receipts and the close response without disconnecting.
            ClientCnx cnx = producer.getClientCnx();
            var channel = cnx.channel();
            channel.eventLoop().submit(() -> channel.config().setAutoRead(false)).get(10, TimeUnit.SECONDS);
            List<CompletableFuture<MessageId>> sends = List.of(producer.sendAsync(new byte[1]),
                    producer.sendAsync(new byte[1]));
            assertThat(producer.getPendingQueueSize()).isEqualTo(2);
            assertThat(client.getMemoryLimitController().currentUsage()).isPositive();

            assertThat(producer.closeAsync()).failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.TimeoutException.class);
            assertThat(cnx.channel().isActive()).isTrue();
            assertThat(sends).allSatisfy(send -> assertThat(send).failsWithin(Duration.ZERO)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class));
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(client.producersCount()).isZero();
            assertThat(client.getMemoryLimitController().currentUsage()).isZero();
            producer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testPartitionedProducerCloseTimeoutRemovesProducerFromClient() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        try (PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl()).operationTimeout(2, TimeUnit.SECONDS).build()) {
            PartitionedProducerImpl<byte[]> producer = (PartitionedProducerImpl<byte[]>) client.newProducer()
                    .topic(topic).enableBatching(false).create();
            assertThat(client.producersCount()).isEqualTo(1);
            // Withhold the partition close responses without disconnecting.
            Set<ClientCnx> connections = new HashSet<>();
            for (ProducerImpl<byte[]> partitionProducer : producer.getProducers()) {
                connections.add(partitionProducer.getClientCnx());
            }
            for (ClientCnx cnx : connections) {
                Channel channel = cnx.channel();
                channel.eventLoop().submit(() -> channel.config().setAutoRead(false)).get(10, TimeUnit.SECONDS);
            }

            assertThat(producer.closeAsync()).failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.TimeoutException.class);
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Failed);
            assertThat(client.producersCount()).isZero();
        }
    }

    @Test(timeOut = 10_000)
    public void testProducerCloseFailsPendingBatchWhenPreviousStateNotReadyCallback() throws Exception {
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) client.newProducer()
                .topic(newTopicName())
                .maxPendingMessages(10)
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS)
                .batchingMaxBytes(Integer.MAX_VALUE)
                .enableBatching(true)
                .create();
        CompletableFuture<MessageId> completableFuture = producer.newMessage()
            .value("test-msg".getBytes(StandardCharsets.UTF_8))
            .sendAsync();
        // By setting the state to Failed, the close method will exit early because the previous state was not Ready.
        producer.setState(HandlerState.State.Failed);
        producer.closeAsync();
        Assert.assertTrue(completableFuture.isCompletedExceptionally());
        try {
            completableFuture.get();
        } catch (ExecutionException e) {
            Assert.assertTrue(e.getCause() instanceof PulsarClientException.AlreadyClosedException);
        }
    }

    @Test(timeOut = 10_000, dataProvider = "produceConf")
    public void brokerCloseTopicTest(boolean enableBatch, boolean isAsyncSend) throws Exception {
        @Cleanup
        PulsarClient longBackOffClient = PulsarClient.builder()
                .startingBackoffInterval(5, TimeUnit.SECONDS)
                .maxBackoffInterval(5, TimeUnit.SECONDS)
                .serviceUrl(getBrokerServiceUrl())
                .build();
        String topic = newTopicName();
        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) longBackOffClient.newProducer()
                .topic(topic)
                .enableBatching(enableBatch)
                .create();
        producer.newMessage().value("test".getBytes()).send();

        Optional<Topic> topicOptional = getTopicReference(TopicName.get(topic).getPartitionedTopicName());
        Assert.assertTrue(topicOptional.isPresent());
        topicOptional.get().close(true).get();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(producer.getState(), HandlerState.State.Connecting));
        if (isAsyncSend) {
            producer.newMessage().value("test".getBytes()).sendAsync().get();
        } else {
            producer.newMessage().value("test".getBytes()).send();
        }
    }
}
