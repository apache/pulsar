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
package org.apache.pulsar.client.processor;

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.common.api.EncryptionContext;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Test for {@link MessagePayloadProcessor}.
 */
@CustomLog
@Test(groups = "broker-impl")
public class MessagePayloadProcessorTest extends SharedPulsarBaseTest {

    private static final String CERTIFICATE_DIR = "file:./src/test/resources/certificate/";
    private static final String RSA_PUBLIC_KEY = CERTIFICATE_DIR + "public-key.client-rsa.pem";
    private static final String RSA_PRIVATE_KEY = CERTIFICATE_DIR + "private-key.client-rsa.pem";
    private static final String MISMATCHED_RSA_PRIVATE_KEY = CERTIFICATE_DIR + "private-key.client-mismatch-rsa.pem";
    private static final String ECDSA_PUBLIC_KEY = CERTIFICATE_DIR + "public-key.client-ecdsa.pem";

    @DataProvider
    public static Object[][] config() {
        return new Object[][] {
                // numPartitions / enableBatching / batchingMaxMessages
                { 1, true, 1 },
                { 1, true, 4 },
                { 1, false, 1 },
                { 3, false, 1 }
        };
    }

    @DataProvider
    public static Object[][] customBatchConfig() {
        return new Object[][] {
                // numMessages / batchingMaxMessages
                { 10, 1 },
                { 10, 4 }
        };
    }

    @DataProvider
    public static Object[][] undecryptableConfig() {
        return new Object[][] {
                // enableBatching / privateKey / receiverQueueSize
                { true, MISMATCHED_RSA_PRIVATE_KEY, 1000 },
                { true, null, 1000 },
                { true, MISMATCHED_RSA_PRIVATE_KEY, 0 },
                { false, MISMATCHED_RSA_PRIVATE_KEY, 1000 },
                { false, null, 1000 }
        };
    }

    @Test(dataProvider = "config")
    public void testDefaultProcessor(int numPartitions, boolean enableBatching, int batchingMaxMessages)
            throws Exception {
        final String topic = newTopicName();
        final int numMessages = 10;
        final String messagePrefix = "msg-";

        if (numPartitions > 1) {
            admin.topics().createPartitionedTopic(topic, numPartitions);
        }

        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatching)
                .batchingMaxMessages(batchingMaxMessages)
                .batchingMaxPublishDelay(100, TimeUnit.MILLISECONDS)
                .messageRouter(new MessageRouter() {
                    int i = 0;

                    @Override
                    public int choosePartition(Message<?> msg, TopicMetadata metadata) {
                        return i++ % metadata.numPartitions();
                    }
                })
                .create();
        for (int i = 0; i < numMessages; i++) {
            final String value = messagePrefix + i;
            producer.sendAsync(value).whenComplete((id, e) -> {
                if (e == null) {
                    log.info().attr("send", value).attr("topic", topic).attr("id", id).log("Send to");
                } else {
                    log.error().attr("value", value).exceptionMessage(e).log("Failed to send");
                }
            });
        }

        final DefaultProcessorWithRefCnt processor = new DefaultProcessorWithRefCnt();
        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .messagePayloadProcessor(processor)
                .subscribe();
        final List<String> values = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            final Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            Assert.assertNotNull(message);
            values.add(message.getValue());
            consumer.acknowledge(message.getMessageId());
        }

        if (numPartitions > 1) {
            // messages are out of order across multiple partitions
            Collections.sort(values);
        }
        for (int i = 0; i < numMessages; i++) {
            Assert.assertEquals(values.get(i), messagePrefix + i);
        }

        // Each buffer's refCnt is 2 because after retrieving the refCnt, there will be two release for the ByteBuf:
        // 1. ConsumerImpl#processPayloadByProcessor
        // 2. PulsarDecoder#channelRead
        if (enableBatching) {
            int numBatches = numMessages / batchingMaxMessages;
            numBatches += (numMessages % batchingMaxMessages == 0) ? 0 : 1;
            Assert.assertEquals(processor.getTotalRefCnt(), 2 * numBatches);
        } else {
            Assert.assertEquals(processor.getTotalRefCnt(), 2 * numMessages);
        }
    }

    @Test
    public void testCustomBatchFormat() {
        final List<List<String>> inputs = new ArrayList<>();
        inputs.add(Collections.emptyList());
        inputs.add(Collections.singletonList("java"));
        inputs.add(Arrays.asList("hello", "world", "java"));

        for (List<String> input : inputs) {
            final ByteBuf buf = CustomBatchFormat.serialize(input);

            final CustomBatchFormat.Metadata metadata = CustomBatchFormat.readMetadata(buf);
            final List<String> parsedTokens = new ArrayList<>();
            for (int i = 0; i < metadata.getNumMessages(); i++) {
                parsedTokens.add(Schema.STRING.decode(CustomBatchFormat.readMessage(buf)));
            }

            Assert.assertEquals(parsedTokens, input);
            Assert.assertEquals(parsedTokens.size(), input.size());

            Assert.assertEquals(buf.refCnt(), 1);
            buf.release();
        }
    }

    @Test(dataProvider = "customBatchConfig")
    public void testCustomProcessor(final int numMessages, final int batchingMaxMessages) throws Exception {
        // Disable dedup: CustomBatchProducer writes directly to managed ledger without
        // producer name/sequence ID, causing NPE in MessageDeduplication
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        final String topic = newTopicName();

        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .messagePayloadProcessor(new CustomBatchPayloadProcessor())
                .subscribe();

        final PersistentTopic persistentTopic =
                (PersistentTopic) getTopicIfExists(topic).get().orElse(null);
        Assert.assertNotNull(persistentTopic);

        final String messagePrefix = "msg-";
        final CustomBatchProducer producer = new CustomBatchProducer(persistentTopic, batchingMaxMessages);
        for (int i = 0; i < numMessages; i++) {
            producer.sendAsync(messagePrefix + i);
        }
        producer.flush();

        for (int i = 0; i < numMessages; i++) {
            final Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            Assert.assertNotNull(message);
            Assert.assertEquals(message.getValue(), messagePrefix + i);
            consumer.acknowledge(message.getMessageId());
        }
    }

    @Test(dataProvider = "undecryptableConfig")
    public void testConsumeUndecryptableEntry(boolean enableBatching, String privateKey, int receiverQueueSize)
            throws Exception {
        final String topic = newTopicName();
        final DefaultProcessorWithRefCnt processor = new DefaultProcessorWithRefCnt();
        final ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .receiverQueueSize(receiverQueueSize)
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .messagePayloadProcessor(processor);
        if (privateKey != null) {
            consumerBuilder.defaultCryptoKeyReader(privateKey);
        }
        @Cleanup
        final Consumer<byte[]> consumer = consumerBuilder.subscribe();

        sendEncryptedEntry(topic, RSA_PUBLIC_KEY, enableBatching, "msg-0", "msg-1", "msg-2");

        // A consumer with a receiver queue size of 0 doesn't support receive() with a timeout
        final Message<byte[]> message = consumer.receiveAsync().get(10, TimeUnit.SECONDS);
        final EncryptionContext encryptionContext = message.getEncryptionCtx().orElseThrow();
        assertThat(encryptionContext.isEncrypted()).as("isEncrypted").isTrue();
        assertThat(encryptionContext.getBatchSize()).as("batch size")
                .isEqualTo(enableBatching ? Optional.of(3) : Optional.empty());
        assertThat(processor.getTotalRefCnt()).as("payloads passed to the processor").isZero();

        assertThat(getBacklog(topic)).as("backlog before the application acknowledges").isEqualTo(1);
        consumer.acknowledge(message);
        Awaitility.await().untilAsserted(() ->
                assertThat(getBacklog(topic)).as("backlog after the application acknowledged").isZero());
    }

    @Test
    public void testDecryptFailListenerReceivesUndecryptableBatch() throws Exception {
        final String topic = newTopicName();
        final BlockingQueue<Message<String>> decrypted = new LinkedBlockingQueue<>();
        final BlockingQueue<Message<String>> undecryptable = new LinkedBlockingQueue<>();
        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .defaultCryptoKeyReader(RSA_PRIVATE_KEY)
                .messageListener((c, message) -> decrypted.add(message))
                .decryptFailListener((c, message) -> undecryptable.add(message))
                .messagePayloadProcessor(MessagePayloadProcessor.DEFAULT)
                .subscribe();

        sendEncryptedEntry(topic, ECDSA_PUBLIC_KEY, true, "other-0", "other-1", "other-2");
        sendEncryptedEntry(topic, RSA_PUBLIC_KEY, true, "msg-0", "msg-1", "msg-2");

        // The processor still handles the batch that can be decrypted
        for (int i = 0; i < 3; i++) {
            final Message<String> message = decrypted.poll(10, TimeUnit.SECONDS);
            assertThat(message).as("message %d of the decrypted batch", i).isNotNull();
            assertThat(message.getValue()).isEqualTo("msg-" + i);
            assertThat(message.getEncryptionCtx().orElseThrow().isEncrypted()).as("isEncrypted").isFalse();
        }
        // The entries are delivered in order, so the listener has already received the first one
        assertThat(undecryptable).singleElement().satisfies(message ->
                assertThat(message.getEncryptionCtx().orElseThrow().isEncrypted()).as("isEncrypted").isTrue());
        assertThat(decrypted).isEmpty();
    }

    /**
     * Sends one encrypted entry: all values in a batch, or only the first value if batching is disabled.
     */
    private void sendEncryptedEntry(String topic, String publicKey, boolean enableBatching, String... values)
            throws Exception {
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .addEncryptionKey("client-key")
                .defaultCryptoKeyReader(publicKey)
                .enableBatching(enableBatching)
                .batchingMaxMessages(values.length)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        final int numMessages = enableBatching ? values.length : 1;
        for (int i = 0; i < numMessages; i++) {
            producer.sendAsync(values[i]);
        }
        producer.flush();
    }

    private long getBacklog(String topic) throws Exception {
        return admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog();
    }
}
