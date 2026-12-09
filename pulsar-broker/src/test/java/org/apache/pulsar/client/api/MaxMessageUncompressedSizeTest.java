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
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class MaxMessageUncompressedSizeTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        // the default on later branches; testPartiallyAcknowledgedBatchAboveMaxUncompressedSizeStaysInSubscription
        // acknowledges single messages of a batch
        conf.setAcknowledgmentAtBatchIndexLevelEnabled(true);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private String getBrokerServiceUrl() {
        return pulsar.getBrokerServiceUrl();
    }

    @DataProvider
    public Object[][] subscriptionTypes() {
        return new Object[][] {{SubscriptionType.Shared}, {SubscriptionType.Exclusive}, {SubscriptionType.Failover}};
    }

    /**
     * A message above maxMessageUncompressedSize is not delivered. The consumer skips it without acknowledging it, so
     * it stays in the subscription and a consumer with a higher limit receives it.
     */
    @Test(dataProvider = "subscriptionTypes", timeOut = 60000)
    public void testMessageAboveMaxUncompressedSizeStaysInSubscription(SubscriptionType subscriptionType)
            throws Exception {
        String topic = newTopicName();
        try (Producer<byte[]> producer = newCompressedProducer(topic)) {
            try (PulsarClient client = newClientWithMaxUncompressedSize(1000);
                 Consumer<byte[]> consumer = client.newConsumer()
                         .topic(topic)
                         .subscriptionName("sub")
                         .subscriptionType(subscriptionType)
                         .subscribe()) {
                producer.send(new byte[1001]);
                producer.send(new byte[1000]);

                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(1000);
                consumer.acknowledge(message);
                // the skipped message is not redelivered to the consumer
                assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
            }

            // the default limit is far above the size of the message
            try (Consumer<byte[]> consumerWithDefaultLimit = pulsarClient.newConsumer()
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscriptionType(subscriptionType)
                    .subscribe()) {
                Message<byte[]> redelivered = consumerWithDefaultLimit.receive(10, TimeUnit.SECONDS);
                assertThat(redelivered).isNotNull();
                assertThat(redelivered.getData()).hasSize(1001);
                consumerWithDefaultLimit.acknowledge(redelivered);
                assertThat(consumerWithDefaultLimit.receive(1, TimeUnit.SECONDS)).isNull();
            }
        }
    }

    /**
     * When maxMessageUncompressedSize is not set, the limit does not depend on the client memory limit.
     */
    @Test(timeOut = 60000)
    public void testMaxUncompressedSizeDefaultDoesNotDependOnMemoryLimit() throws Exception {
        String topic = newTopicName();
        try (PulsarClient client = PulsarClient.builder()
                     .serviceUrl(getBrokerServiceUrl())
                     .memoryLimit(2000, SizeUnit.BYTES)
                     .build();
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscribe();
             Producer<byte[]> producer = newCompressedProducer(topic)) {
            producer.send(new byte[1001]);

            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getData()).hasSize(1001);
        }
    }

    /**
     * The consumer returns the permits of a batch it skips, so it keeps receiving. The batch isn't redelivered and
     * doesn't cause the other messages to be delivered again, also on Exclusive and Failover subscriptions; it stays in
     * the subscription.
     */
    @Test(dataProvider = "subscriptionTypes", timeOut = 60000)
    public void testConsumerKeepsReceivingAfterSkippingBatchAboveMaxUncompressedSize(
            SubscriptionType subscriptionType) throws Exception {
        String topic = newTopicName();
        int receiverQueueSize = 10;
        try (PulsarClient client = newClientWithMaxUncompressedSize(1000);
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscriptionType(subscriptionType)
                     .receiverQueueSize(receiverQueueSize)
                     .subscribe();
             Producer<byte[]> batchProducer = newCompressedBatchProducer(topic);
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            // one batch of 20 messages of 100 bytes, above the limit
            List<CompletableFuture<MessageId>> sends = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                sends.add(batchProducer.sendAsync(new byte[100]));
            }
            FutureUtil.waitForAll(sends).get();

            // more messages than the receiver queue holds, so the consumer needs the permits of the batch back
            int numMessages = 20;
            List<String> received = new ArrayList<>();
            for (int i = 0; i < numMessages; i++) {
                producer.send("msg-" + i);
            }
            for (int i = 0; i < numMessages; i++) {
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).as("received so far: %s", received).isNotNull();
                assertThat(message.getData()).hasSizeLessThan(100);
                consumer.acknowledge(message);
                received.add(new String(message.getData()));
            }
            // each message is received once: the skipped batch didn't cause a redelivery
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
            assertThat(received).doesNotHaveDuplicates().hasSize(numMessages);
            assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getConsumers().get(0)
                    .getAvailablePermits()).isLessThanOrEqualTo(receiverQueueSize);
        }

        // the batch stays in the subscription
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(subscriptionType)
                .subscribe()) {
            for (int i = 0; i < 20; i++) {
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(100);
                consumer.acknowledge(message);
            }
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        }
    }

    /**
     * A batch of which some messages were already acknowledged stays in the subscription with its other messages when
     * it is above the limit, and the consumer only returns the permits of the messages the broker sent.
     */
    @Test(timeOut = 60000)
    public void testPartiallyAcknowledgedBatchAboveMaxUncompressedSizeStaysInSubscription() throws Exception {
        String topic = newTopicName();
        try (Producer<byte[]> batchProducer = newCompressedBatchProducer(topic);
             Producer<byte[]> producer = pulsarClient.newProducer()
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {
            try (Consumer<byte[]> consumer = newSharedConsumer(pulsarClient, topic).subscribe()) {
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
            try (PulsarClient client = newClientWithMaxUncompressedSize(1000);
                 Consumer<byte[]> consumer = newSharedConsumer(client, topic)
                         .receiverQueueSize(receiverQueueSize)
                         .subscribe()) {
                producer.send(new byte[10]);
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(10);
                consumer.acknowledge(message);
                assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getConsumers().get(0)
                        .getAvailablePermits()).isLessThanOrEqualTo(receiverQueueSize);
            }

            try (Consumer<byte[]> consumer = newSharedConsumer(pulsarClient, topic).subscribe()) {
                for (int i = 0; i < 2; i++) {
                    Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                    assertThat(message).isNotNull();
                    assertThat(message.getData()).hasSize(100);
                    consumer.acknowledge(message);
                }
                assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
            }
        }
    }

    /**
     * A chunked message may be up to maxMessageUncompressedSize for each of its chunks. A chunked message above the
     * limit stays in the subscription.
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
                     .enableBatching(false)
                     .enableChunking(true)
                     .chunkMaxMessageSize(1024)
                     .create()) {
            assertReceivedPayloadSizes(topic, producer, chunkedPayload, 1000, 4000, 10);
            assertReceivedPayloadSizes(topic, producer, chunkedPayload, 900, 10);
        }
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub-900")
                .subscribe()) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getData()).isEqualTo(chunkedPayload);
        }
    }

    private void assertReceivedPayloadSizes(String topic, Producer<byte[]> producer, byte[] chunkedPayload,
                                            long maxMessageUncompressedSize, int... expectedSizes)
            throws Exception {
        try (PulsarClient client = newClientWithMaxUncompressedSize(maxMessageUncompressedSize);
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub-" + maxMessageUncompressedSize)
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Latest)
                     .subscriptionType(SubscriptionType.Shared)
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

    /**
     * The limit is never lower than the broker's maxMessageSize: a message above a lower limit is still received when
     * it is not above maxMessageSize.
     */
    @Test(timeOut = 60000)
    public void testMaxUncompressedSizeIsAtLeastMaxMessageSize() throws Exception {
        String topic = newTopicName();
        try (PulsarClient client = PulsarClient.builder()
                     .serviceUrl(getBrokerServiceUrl())
                     .maxMessageUncompressedSize(1000, SizeUnit.BYTES)
                     .build();
             Consumer<byte[]> consumer = client.newConsumer()
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscribe();
             Producer<byte[]> producer = newCompressedProducer(topic)) {
            int maxMessageSize = pulsar.getConfiguration().getMaxMessageSize();
            producer.send(new byte[maxMessageSize]);
            producer.send(new byte[maxMessageSize + 1]);
            producer.send(new byte[10]);

            for (int expectedSize : new int[] {maxMessageSize, 10}) {
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getData()).hasSize(expectedSize);
                consumer.acknowledge(message);
            }
        }
    }

    /**
     * Creates a client with the given maxMessageUncompressedSize, connected while the broker has the same
     * maxMessageSize, so that the limit is not raised to the broker's default maxMessageSize. The broker reads
     * maxMessageSize when a connection opens and tells the client; it is restored right away.
     */
    private PulsarClient newClientWithMaxUncompressedSize(long maxMessageUncompressedSize) throws Exception {
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .maxMessageUncompressedSize(maxMessageUncompressedSize, SizeUnit.BYTES)
                .build();
        int previousMaxMessageSize = pulsar.getConfiguration().getMaxMessageSize();
        pulsar.getConfiguration().setMaxMessageSize((int) maxMessageUncompressedSize);
        try {
            client.getConnectionToServiceUrl().get();
        } catch (Exception e) {
            client.close();
            throw e;
        } finally {
            pulsar.getConfiguration().setMaxMessageSize(previousMaxMessageSize);
        }
        return client;
    }

    private Producer<byte[]> newCompressedProducer(String topic) throws PulsarClientException {
        return pulsarClient.newProducer()
                .topic(topic)
                .compressionType(CompressionType.LZ4)
                .enableBatching(false)
                .create();
    }

    private Producer<byte[]> newCompressedBatchProducer(String topic) throws PulsarClientException {
        return pulsarClient.newProducer()
                .topic(topic)
                .compressionType(CompressionType.LZ4)
                .batchingMaxMessages(20)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
    }

    private static ConsumerBuilder<byte[]> newSharedConsumer(PulsarClient client, String topic) {
        return client.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .enableBatchIndexAcknowledgment(true);
    }
}
