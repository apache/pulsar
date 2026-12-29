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
import io.netty.channel.Channel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A producer, consumer or reader must not change when its builder is used again for the next one. */
@Test(groups = "broker-impl")
public class BuilderReuseTest extends ProducerConsumerBase {

    private static final String KEYS = "file:./src/test/resources/certificate/";
    private static final Map<String, String> PUBLIC_KEYS = Map.of(
            "client-rsa.pem", KEYS + "public-key.client-rsa.pem",
            "client-ecdsa.pem", KEYS + "public-key.client-ecdsa.pem");
    private static final String LARGE = "x".repeat(10_000);

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /** Default settings, and only another topic, or also another name, for the second producer. */
    @Test(timeOut = 60_000)
    public void testDefaultsWithAnotherTopicAndName() throws Exception {
        String topic = newTopicName();
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic);
        @Cleanup
        ProducerImpl<String> first = (ProducerImpl<String>) builder.create();
        String name = first.getProducerName();
        String otherTopic = newTopicName();
        @Cleanup
        Producer<String> second = builder.topic(otherTopic).producerName("second").create();
        first.send("1");
        admin.topics().unload(topic);
        first.send("2");
        second.send("3");
        assertThat(received(topic)).containsExactly("1", "2");
        assertThat(received(otherTopic)).containsExactly("3");
        assertThat(first.getProducerName()).isEqualTo(name);
        assertThat(admin.topics().getStats(topic).getPublishers()).singleElement()
                .satisfies(publisher -> assertThat(publisher.getProducerName()).isEqualTo(name));
        assertThat(first.getConfiguration().getTopicName()).isEqualTo(topic);
    }

    @DataProvider
    public Object[][] compressions() {
        // batching, delayed message, compression of the first and of the second producer
        return new Object[][] {
                {true, false, CompressionType.NONE, CompressionType.LZ4},
                {true, true, CompressionType.NONE, CompressionType.LZ4},
                {true, false, CompressionType.LZ4, CompressionType.ZSTD},
                {false, false, CompressionType.NONE, CompressionType.LZ4},
                {false, false, CompressionType.LZ4, CompressionType.ZSTD},
                {false, false, CompressionType.LZ4, CompressionType.NONE},
        };
    }

    @Test(dataProvider = "compressions", timeOut = 60_000)
    public void testCompression(boolean batching, boolean delayed, CompressionType before, CompressionType after)
            throws Exception {
        String topic = newTopicName();
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(batching).compressionType(before);
        @Cleanup
        Producer<String> first = builder.create();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Shared).subscribe();
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).compressionType(after).create();
        var message = first.newMessage().value(LARGE);
        if (delayed) {
            message.deliverAfter(100, TimeUnit.MILLISECONDS);
        }
        message.send();
        Message<String> received = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(received).as("message").isNotNull();
        assertThat(received.getValue().equals(LARGE)).as("content").isTrue();
    }

    @Test(timeOut = 60_000)
    public void testBatchingTurnedOn() throws Exception {
        String topic = newTopicName();
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false);
        @Cleanup
        ProducerImpl<String> first = (ProducerImpl<String>) builder.create();
        first.send("1");
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).enableBatching(true).create();
        try {
            assertThat(first.sendAsync("2")).succeedsWithin(Duration.ofSeconds(10));
        } finally {
            // The first producer couldn't be closed otherwise, if it shared the configuration
            builder.enableBatching(false);
        }
        assertThat(received(topic)).containsExactly("1", "2");
    }

    @DataProvider
    public Object[][] deduplication() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * The first message waits in a batch when the second producer turns batching off. If the first producer shared the
     * builder's configuration, the next message would overtake the batch. Batching is turned on again before the
     * flush only so that the waiting batch would then still be sent, too late, instead of never.
     */
    @Test(dataProvider = "deduplication", timeOut = 60_000)
    public void testBatchingTurnedOff(boolean deduplication) throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.topicPolicies().setDeduplicationStatus(topic, deduplication);
        Awaitility.await().untilAsserted(() -> assertThat(
                admin.topicPolicies().getDeduplicationStatus(topic)).isEqualTo(deduplication));
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS);
        @Cleanup
        Producer<String> first = builder.create();
        first.send("0");
        CompletableFuture<MessageId> inBatch = first.sendAsync("1");
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).enableBatching(false).create();
        CompletableFuture<MessageId> next = first.sendAsync("2");
        builder.enableBatching(true);
        first.flush();
        // The second producer couldn't be closed otherwise, if it shared the configuration
        builder.enableBatching(false);
        assertThat(inBatch).succeedsWithin(Duration.ofSeconds(20));
        assertThat(next).succeedsWithin(Duration.ofSeconds(20));
        assertThat(received(topic)).containsExactly("0", "1", "2");
    }

    @Test(timeOut = 60_000)
    public void testBatchingDelay() throws Exception {
        String topic = newTopicName();
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic);
        @Cleanup
        Producer<String> first = builder.create();
        first.send("0");
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).batchingMaxPublishDelay(1, TimeUnit.HOURS).create();
        assertThat(first.sendAsync("1")).succeedsWithin(Duration.ofSeconds(20));
    }

    /** The next producer has no send timeout. The first one's messages must not time out because of that. */
    @Test(timeOut = 60_000)
    public void testSendTimeoutTurnedOff() throws Exception {
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(newTopicName());
        @Cleanup
        ProducerImpl<String> first = (ProducerImpl<String>) builder.create();
        first.send("0");
        setReading(first, false);
        CompletableFuture<MessageId> send = first.sendAsync("1");
        try {
            Awaitility.await().until(() -> first.getPendingQueueSize() == 1);
            builder.sendTimeout(0, TimeUnit.SECONDS);
            // As the timer does at the latest 30 seconds after the first producer was created
            first.triggerSendTimer();
            assertThat(send).as("send, less than 30 s old").isNotDone();
        } finally {
            setReading(first, true);
        }
        assertThat(send).succeedsWithin(Duration.ofSeconds(10));
    }

    /** Without reading from its connection, a producer gets no receipts, so its messages stay pending. */
    private static void setReading(ProducerImpl<?> producer, boolean reading) throws Exception {
        Channel channel = producer.getClientCnx().ctx().channel();
        // On the event loop, so that a read that has started is over before this returns
        channel.eventLoop().submit(() -> channel.config().setAutoRead(reading)).get(10, TimeUnit.SECONDS);
    }

    @Test(timeOut = 60_000)
    public void testBlockIfQueueFullTurnedOn() throws Exception {
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(newTopicName())
                .maxPendingMessages(1).enableBatching(false);
        @Cleanup
        ProducerImpl<String> first = (ProducerImpl<String>) builder.create();
        setReading(first, false);
        CompletableFuture<MessageId> pending = first.sendAsync("1");
        try {
            builder.blockIfQueueFull(true);
            CompletableFuture<CompletableFuture<MessageId>> call =
                    CompletableFuture.supplyAsync(() -> first.sendAsync("2"));
            assertThat(call).as("the call returns at once").succeedsWithin(Duration.ofSeconds(10));
            assertThatThrownBy(() -> call.join().get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.ProducerQueueIsFullError.class);
        } finally {
            setReading(first, true);
        }
        pending.get(10, TimeUnit.SECONDS);
    }

    /** The share of a partition of the first topic must not limit the producer of the second one. */
    @Test(timeOut = 60_000)
    public void testMaxPendingMessagesAcrossPartitions() throws Exception {
        String largeTopic = newTopicName();
        admin.topics().createPartitionedTopic(largeTopic, 10);
        String smallTopic = newTopicName();
        admin.topics().createPartitionedTopic(smallTopic, 2);
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(largeTopic)
                .maxPendingMessagesAcrossPartitions(100);
        @Cleanup
        ProducerBase<String> first = (ProducerBase<String>) builder.create();
        assertThat(first.getConfiguration().getMaxPendingMessages()).isEqualTo(10);
        @Cleanup
        ProducerBase<String> ofClone = (ProducerBase<String>) builder.clone().topic(smallTopic).create();
        assertThat(ofClone.getConfiguration().getMaxPendingMessages()).isEqualTo(50);
        @Cleanup
        ProducerBase<String> second = (ProducerBase<String>) builder.topic(smallTopic).create();
        assertThat(second.getConfiguration().getMaxPendingMessages()).isEqualTo(50);
    }

    @DataProvider
    public Object[][] encryption() {
        return new Object[][] {{false}, {true}};
    }

    /** The second producer encrypts for one more recipient. */
    @Test(dataProvider = "encryption", timeOut = 60_000)
    public void testEncryptionKeys(boolean encrypted) throws Exception {
        String topic = newTopicName();
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(topic);
        if (encrypted) {
            builder.addEncryptionKey("client-rsa.pem").defaultCryptoKeyReader(PUBLIC_KEYS);
        }
        @Cleanup
        Producer<String> first = builder.create();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).subscribe();
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).addEncryptionKey("client-ecdsa.pem")
                .defaultCryptoKeyReader(PUBLIC_KEYS).create();
        first.send("1");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        List<String> keys = message.getEncryptionCtx().map(context -> List.copyOf(context.getKeys().keySet()))
                .orElse(List.of());
        assertThat(keys).as("recipients of the first producer's message")
                .containsExactlyElementsOf(encrypted ? List.of("client-rsa.pem") : List.of());
    }

    @Test(timeOut = 60_000)
    public void testConsumerSubscriptionType() throws Exception {
        String topic = newTopicName();
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub");
        @Cleanup
        Consumer<String> first = builder.subscribe();
        builder.subscriptionName("other").subscriptionType(SubscriptionType.Shared);
        admin.topics().unload(topic);
        Awaitility.await().untilAsserted(() -> assertThat(
                admin.topics().getStats(topic).getSubscriptions().get("sub").getConsumers()).hasSize(1));
        assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getType()).isEqualTo("Exclusive");
    }

    /** topic() adds a topic, so the second consumer has both. The first one has only its own, a partitioned topic. */
    @Test(timeOut = 60_000)
    public void testConsumerWithAnotherTopic() throws Exception {
        String topic = newTopicName();
        String otherTopic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        @Cleanup
        LookupHoldingClient client = new LookupHoldingClient();
        ConsumerBuilder<String> builder = client.newConsumer(Schema.STRING).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared);
        CompletableFuture<Consumer<String>> creation = builder.topic(topic).subscribeAsync();
        CompletableFuture<Consumer<String>> otherCreation = builder.topic(otherTopic).subscribeAsync();
        client.answerLookups();
        @Cleanup
        Consumer<String> second = otherCreation.get(20, TimeUnit.SECONDS);
        @Cleanup
        Consumer<String> first = creation.get(20, TimeUnit.SECONDS);
        assertThat(((MultiTopicsConsumerImpl<String>) first).getConsumers()).extracting(ConsumerImpl::getTopic)
                .containsExactlyInAnyOrder(topic + "-partition-0", topic + "-partition-1");
        assertThat(((MultiTopicsConsumerImpl<String>) second).getConsumers()).extracting(ConsumerImpl::getTopic)
                .containsExactlyInAnyOrder(topic + "-partition-0", topic + "-partition-1", otherTopic);
    }

    /**
     * The next subscription uses the default retry topic of the first one. Another name would leave retries behind that
     * still wait in the topic used so far.
     */
    @Test(timeOut = 60_000)
    public void testRetryTopicOfTwoSubscriptions() throws Exception {
        String topic = newTopicName();
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).topic(topic).enableRetry(true)
                .subscriptionType(SubscriptionType.Shared);
        for (String subscription : List.of("a", "b")) {
            @Cleanup
            Consumer<String> consumer = builder.subscriptionName(subscription).subscribe();
            assertThat(((MultiTopicsConsumerImpl<String>) consumer).getConsumers()).extracting(ConsumerImpl::getTopic)
                    .containsExactlyInAnyOrder(topic, topic + "-a-RETRY");
        }
    }

    @Test(timeOut = 60_000)
    public void testTopicsPatternOfTwoSubscriptions() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).topicsPattern(topic + ".*");
        for (String subscription : List.of("a", "b")) {
            @Cleanup
            Consumer<String> consumer = builder.subscriptionName(subscription).subscribe();
            assertThat(((MultiTopicsConsumerImpl<String>) consumer).getConsumers()).extracting(ConsumerImpl::getTopic)
                    .containsExactly(topic);
        }
    }

    /** A subscription to a non-persistent topic isn't durable. The next one, to a persistent topic, has to be. */
    @Test(timeOut = 60_000)
    public void testDurableSubscriptionAfterNonPersistentTopic() throws Exception {
        String topic = newTopicName();
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared);
        @Cleanup
        Consumer<String> first = builder.topic(newTopicName().replace("persistent://", "non-persistent://"))
                .subscribe();
        Consumer<String> second = builder.topic(topic).subscribe();
        assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").isDurable()).isTrue();
        second.close();
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("while disconnected");
        }
        @Cleanup
        Consumer<String> third = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).subscribe();
        assertThat(third.receive(10, TimeUnit.SECONDS)).isNotNull();
    }

    @Test(timeOut = 60_000)
    public void testInterceptorAddedLater() throws Exception {
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(newTopicName())
                .intercept(new CountingInterceptor());
        @Cleanup
        Producer<String> first = builder.create();
        CountingInterceptor added = new CountingInterceptor();
        @Cleanup
        Producer<String> second = builder.topic(newTopicName()).intercept(added).create();
        first.send("1");
        assertThat(added.messages).hasValue(0);
        second.send("2");
        assertThat(added.messages).hasValue(1);
    }

    @Test(timeOut = 60_000)
    public void testMessageRouterSetLater() throws Exception {
        ProducerBuilder<String> builder = pulsarClient.newProducer(Schema.STRING).topic(newTopicName());
        @Cleanup
        Producer<String> first = builder.create();
        String partitionedTopic = newTopicName();
        admin.topics().createPartitionedTopic(partitionedTopic, 2);
        @Cleanup
        Producer<String> second = builder.topic(partitionedTopic).messageRouter(new MessageRouter() {
            @Override
            public int choosePartition(Message<?> msg, TopicMetadata metadata) {
                return 1;
            }
        }).create();
        second.send("1");
    }

    @Test(timeOut = 60_000)
    public void testDecryptFailListenerSetLater() throws Exception {
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).topic(newTopicName())
                .subscriptionName("sub");
        @Cleanup
        Consumer<String> first = builder.subscribe();
        @Cleanup
        Consumer<String> second = builder.subscriptionName("other").messageListener((consumer, message) -> { })
                .decryptFailListener((consumer, message) -> { }).subscribe();
    }

    /** The second creation starts before the first one is done, as in a loop over topics with createAsync(). */
    @Test(timeOut = 60_000)
    public void testReadersCreatedAtTheSameTime() throws Exception {
        String topic = newTopicName();
        String otherTopic = newTopicName();
        @Cleanup
        LookupHoldingClient client = new LookupHoldingClient();
        ReaderBuilder<String> builder = client.newReader(Schema.STRING).startMessageId(MessageId.earliest);
        CompletableFuture<Reader<String>> creation = builder.topic(topic).createAsync();
        CompletableFuture<Reader<String>> otherCreation = builder.topic(otherTopic).createAsync();
        client.answerLookups();
        @Cleanup
        Reader<String> first = creation.get(20, TimeUnit.SECONDS);
        @Cleanup
        Reader<String> second = otherCreation.get(20, TimeUnit.SECONDS);
        assertThat(List.of(first.getTopic(), second.getTopic())).containsExactly(topic, otherTopic);
    }

    @Test(timeOut = 60_000)
    public void testProducersCreatedAtTheSameTime() throws Exception {
        String topic = newTopicName();
        String otherTopic = newTopicName();
        @Cleanup
        LookupHoldingClient client = new LookupHoldingClient();
        ProducerBuilder<String> builder = client.newProducer(Schema.STRING);
        CompletableFuture<Producer<String>> creation = builder.topic(topic).producerName("first").createAsync();
        CompletableFuture<Producer<String>> otherCreation =
                builder.topic(otherTopic).producerName("second").createAsync();
        client.answerLookups();
        @Cleanup
        Producer<String> first = creation.get(20, TimeUnit.SECONDS);
        @Cleanup
        Producer<String> second = otherCreation.get(20, TimeUnit.SECONDS);
        assertThat(List.of(first.getTopic(), second.getTopic())).containsExactly(topic, otherTopic);
        assertThat(List.of(first.getProducerName(), second.getProducerName())).containsExactly("first", "second");
    }

    @Test(timeOut = 60_000)
    public void testConsumersCreatedAtTheSameTime() throws Exception {
        String topic = newTopicName();
        @Cleanup
        LookupHoldingClient client = new LookupHoldingClient();
        ConsumerBuilder<String> builder = client.newConsumer(Schema.STRING).topic(topic);
        CompletableFuture<Consumer<String>> creation = builder.subscriptionName("first").subscribeAsync();
        CompletableFuture<Consumer<String>> otherCreation = builder.subscriptionName("second").subscribeAsync();
        client.answerLookups();
        assertThat(creation).succeedsWithin(Duration.ofSeconds(20));
        assertThat(otherCreation).succeedsWithin(Duration.ofSeconds(20));
        @Cleanup
        Consumer<String> first = creation.get();
        @Cleanup
        Consumer<String> second = otherCreation.get();
        assertThat(List.of(first.getSubscription(), second.getSubscription())).containsExactly("first", "second");
    }

    @Test(timeOut = 60_000)
    public void testLoopOverTopics() throws Exception {
        List<String> topics = List.of(newTopicName(), newTopicName(), newTopicName());
        @Cleanup
        LookupHoldingClient client = new LookupHoldingClient();
        ProducerBuilder<String> producerBuilder = client.newProducer(Schema.STRING);
        ReaderBuilder<String> readerBuilder = client.newReader(Schema.STRING).startMessageId(MessageId.earliest);
        List<CompletableFuture<Producer<String>>> producers = new ArrayList<>();
        List<CompletableFuture<Reader<String>>> readers = new ArrayList<>();
        for (String topic : topics) {
            producers.add(producerBuilder.topic(topic).createAsync());
            readers.add(readerBuilder.topic(topic).createAsync());
        }
        client.answerLookups();
        for (int i = 0; i < topics.size(); i++) {
            @Cleanup
            Producer<String> producer = producers.get(i).get(20, TimeUnit.SECONDS);
            @Cleanup
            Reader<String> reader = readers.get(i).get(20, TimeUnit.SECONDS);
            producer.send(topics.get(i));
            assertThat(reader.getTopic()).isEqualTo(topics.get(i));
            assertThat(reader.readNext(10, TimeUnit.SECONDS).getValue()).isEqualTo(topics.get(i));
        }
    }

    /** Answers no topic lookup until told to, so that the next creation starts before the first one is done. */
    private class LookupHoldingClient extends PulsarClientImpl {
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        LookupHoldingClient() throws PulsarClientException {
            super(configuration(lookupUrl.toString()));
        }

        void answerLookups() {
            release.complete(null);
        }

        @Override
        public CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadata(
                String topic, boolean metadataAutoCreationEnabled, boolean useFallbackForNonPIP344Brokers) {
            return release.thenCompose(__ -> super.getPartitionedTopicMetadata(topic, metadataAutoCreationEnabled,
                    useFallbackForNonPIP344Brokers));
        }
    }

    private static ClientConfigurationData configuration(String serviceUrl) {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl(serviceUrl);
        return conf;
    }

    private static class CountingInterceptor implements ProducerInterceptor {
        private final AtomicInteger messages = new AtomicInteger();

        @Override
        public void close() {
        }

        @Override
        public boolean eligible(Message message) {
            return true;
        }

        @Override
        public Message beforeSend(Producer producer, Message message) {
            messages.incrementAndGet();
            return message;
        }

        @Override
        public void onSendAcknowledgement(Producer producer, Message message, MessageId msgId, Throwable exception) {
        }
    }

    private List<String> received(String topic) throws Exception {
        List<String> values = new ArrayList<>();
        try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic).subscriptionName("check")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            for (Message<String> message = consumer.receive(5, TimeUnit.SECONDS); message != null;
                    message = consumer.receive(1, TimeUnit.SECONDS)) {
                values.add(message.getValue());
            }
        }
        return values;
    }
}
