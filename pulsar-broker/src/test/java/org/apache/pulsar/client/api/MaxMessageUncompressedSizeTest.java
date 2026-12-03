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
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class MaxMessageUncompressedSizeTest extends SharedPulsarBaseTest {

    @Test(timeOut = 60000)
    public void testConsumerDiscardsMessageAboveMaxUncompressedSize() throws Exception {
        assertConsumerDiscardsMessageAbove1000Bytes(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .maxMessageUncompressedSize(1000, SizeUnit.BYTES));
    }

    /**
     * When maxMessageUncompressedSize is not set, the limit is 50% of the client memory limit.
     */
    @Test(timeOut = 60000)
    public void testMaxUncompressedSizeDefaultsToHalfOfMemoryLimit() throws Exception {
        assertConsumerDiscardsMessageAbove1000Bytes(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .memoryLimit(2000, SizeUnit.BYTES));
    }

    private void assertConsumerDiscardsMessageAbove1000Bytes(ClientBuilder clientBuilder) throws Exception {
        String topic = newTopicName();
        try (PulsarClient client = clientBuilder.build();
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer()
                     .topic(topic)
                     .compressionType(CompressionType.LZ4)
                     .compressionMinMsgBodySize(0)
                     .enableBatching(false)
                     .create()) {
            producer.send(new byte[1001]);
            producer.send(new byte[1000]);

            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getData()).hasSize(1000);
            consumer.acknowledge(message);
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        }
    }

    /**
     * A discarded batch returns the permits of all of its messages, so the consumer keeps receiving.
     */
    @Test(timeOut = 60000)
    public void testConsumerReceivesAfterDiscardedBatch() throws Exception {
        String topic = newTopicName();
        try (PulsarClient client = PulsarClient.builder()
                     .serviceUrl(getBrokerServiceUrl())
                     .maxMessageUncompressedSize(1000, SizeUnit.BYTES)
                     .build();
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub")
                     .receiverQueueSize(10)
                     .subscribe();
             Producer<byte[]> batchProducer = pulsarClient.newProducer()
                     .topic(topic)
                     .compressionType(CompressionType.LZ4)
                     .compressionMinMsgBodySize(0)
                     .batchingMaxMessages(20)
                     .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                     .create();
             Producer<byte[]> producer = pulsarClient.newProducer()
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            // one batch of 20 messages of 100 bytes, above the limit
            List<CompletableFuture<MessageId>> sends = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                sends.add(batchProducer.sendAsync(new byte[100]));
            }
            FutureUtil.waitForAll(sends).get();
            producer.send(new byte[10]);

            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getData()).hasSize(10);
        }
    }

    /**
     * A discarded batch of which some messages were already acknowledged returns only the permits of the
     * messages the broker sent.
     */
    @Test(timeOut = 60000)
    public void testDiscardedPartiallyAcknowledgedBatchReturnsChargedPermits() throws Exception {
        String topic = newTopicName();
        try (Producer<byte[]> batchProducer = pulsarClient.newProducer()
                     .topic(topic)
                     .compressionType(CompressionType.LZ4)
                     .compressionMinMsgBodySize(0)
                     .batchingMaxMessages(20)
                     .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                     .create();
             Producer<byte[]> producer = pulsarClient.newProducer()
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .enableBatchIndexAcknowledgment(true)
                    .subscribe()) {
                // one batch of 20 messages of 100 bytes, above the limit of the second consumer
                List<CompletableFuture<MessageId>> sends = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    sends.add(batchProducer.sendAsync(new byte[100]));
                }
                FutureUtil.waitForAll(sends).get();
                // acknowledge all but 2 messages of the batch
                for (int i = 0; i < 20; i++) {
                    Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                    assertThat(message).isNotNull();
                    if (i < 18) {
                        consumer.acknowledge(message);
                    }
                }
            }

            int receiverQueueSize = 10;
            try (PulsarClient client = PulsarClient.builder()
                         .serviceUrl(getBrokerServiceUrl())
                         .maxMessageUncompressedSize(1000, SizeUnit.BYTES)
                         .build();
                 Consumer<byte[]> consumer = client.newConsumer()
                         .topic(topic)
                         .subscriptionName("sub")
                         .subscriptionType(SubscriptionType.Shared)
                         .enableBatchIndexAcknowledgment(true)
                         .receiverQueueSize(receiverQueueSize)
                         .subscribe()) {
                Awaitility.await().untilAsserted(() -> assertThat(
                        admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog()).isZero());
                producer.send(new byte[10]);
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(10);
                assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getConsumers().get(0)
                        .getAvailablePermits()).isLessThanOrEqualTo(receiverQueueSize);
            }
        }
    }

    /**
     * A chunked message may be up to maxMessageUncompressedSize for each of its chunks.
     */
    @Test(timeOut = 60000)
    public void testMaxUncompressedSizeAppliesToEachChunk() throws Exception {
        String topic = newTopicName();
        // random data does not compress: 4000 bytes are sent in 4 chunks of at most 1024 bytes
        byte[] chunkedPayload = new byte[4000];
        new Random(1).nextBytes(chunkedPayload);
        try (Producer<byte[]> producer = pulsarClient.newProducer()
                     .topic(topic)
                     .compressionType(CompressionType.LZ4)
                     .compressionMinMsgBodySize(0)
                     .enableBatching(false)
                     .enableChunking(true)
                     .chunkMaxMessageSize(1024)
                     .create()) {
            assertReceivedPayloadSizes(topic, producer, chunkedPayload, 1000, 4000, 10);
            assertReceivedPayloadSizes(topic, producer, chunkedPayload, 900, 10);
        }
    }

    private void assertReceivedPayloadSizes(String topic, Producer<byte[]> producer, byte[] chunkedPayload,
                                            long maxMessageUncompressedSize, int... expectedSizes)
            throws Exception {
        try (PulsarClient client = PulsarClient.builder()
                     .serviceUrl(getBrokerServiceUrl())
                     .maxMessageUncompressedSize(maxMessageUncompressedSize, SizeUnit.BYTES)
                     .build();
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub-" + maxMessageUncompressedSize)
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Latest)
                     .subscribe()) {
            producer.send(chunkedPayload);
            producer.send(new byte[10]);
            for (int expectedSize : expectedSizes) {
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(expectedSize);
                consumer.acknowledge(message);
            }
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        }
    }
}
