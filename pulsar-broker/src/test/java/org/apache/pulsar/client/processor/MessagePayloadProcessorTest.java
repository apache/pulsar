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
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMetadata;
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
    public static Object[][] customBatchAcknowledgments() {
        return new Object[][] {
                // subscriptionType / cumulative / acknowledged / redelivered
                { SubscriptionType.Exclusive, false, "msg-0", List.of("msg-1", "msg-2") },
                { SubscriptionType.Exclusive, false, "msg-1", List.of("msg-0", "msg-2") },
                { SubscriptionType.Exclusive, true, "msg-0", List.of("msg-1", "msg-2") },
                { SubscriptionType.Exclusive, true, "msg-1", List.of("msg-2") },
                { SubscriptionType.Shared, false, "msg-0", List.of("msg-1", "msg-2") },
                { SubscriptionType.Shared, false, "msg-1", List.of("msg-0", "msg-2") }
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

    @DataProvider
    public static Object[][] seekConfig() {
        return new Object[][] {
                // enableBatching / startMessageIdInclusive
                { false, false },
                { false, true },
                { true, false },
                { true, true }
        };
    }

    @Test(dataProvider = "seekConfig")
    public void testSeekToMessageId(boolean enableBatching, boolean startMessageIdInclusive) throws Exception {
        final String topic = newTopicName();
        final int numMessages = 5;

        final ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .messagePayloadProcessor(MessagePayloadProcessor.DEFAULT);
        if (startMessageIdInclusive) {
            consumerBuilder.startMessageIdInclusive();
        }
        @Cleanup
        final Consumer<String> consumer = consumerBuilder.subscribe();
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatching)
                .batchingMaxMessages(numMessages)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < numMessages; i++) {
            producer.sendAsync("msg-" + i);
        }
        producer.flush();

        final List<MessageId> messageIds = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            final Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s", i).isNotNull();
            messageIds.add(message.getMessageId());
            consumer.acknowledge(message);
        }

        consumer.seek(messageIds.get(2));

        for (int i = startMessageIdInclusive ? 2 : 3; i < numMessages; i++) {
            final Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s after the seek", i).isNotNull();
            assertThat(message.getValue()).as("message after the seek").isEqualTo("msg-" + i);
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

    @Test
    public void testCustomProcessorRedeliveryAfterNonDurableSubscriptionIsRecreated() throws Exception {
        // see testCustomProcessor for why deduplication is disabled
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        final String topic = newTopicName();
        final String subName = "non-durable-sub";

        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .messagePayloadProcessor(new CustomBatchPayloadProcessor())
                .subscribe();

        final PersistentTopic persistentTopic =
                (PersistentTopic) getTopicIfExists(topic).get().orElse(null);
        Assert.assertNotNull(persistentTopic);
        // one entry of three messages, whose metadata doesn't set num_messages_in_batch
        final CustomBatchProducer producer = new CustomBatchProducer(persistentTopic, 3);
        for (int i = 0; i < 3; i++) {
            producer.sendAsync("msg-" + i);
        }
        Assert.assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "msg-0");

        // the subscription is recreated from the first message, which the consumer drops when the entry is resent
        admin.topics().unload(topic);
        Awaitility.await().until(() -> consumer.isConnected()
                && admin.topics().getStats(topic).getSubscriptions().containsKey(subName));
        final Message<String> second = consumer.receive(10, TimeUnit.SECONDS);
        Assert.assertEquals(second.getValue(), "msg-1");
        Assert.assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "msg-2");

        // the entry isn't acknowledged, so a negative acknowledgment delivers the rest of it again
        consumer.negativeAcknowledge(second);
        final Message<String> redelivered = consumer.receive(10, TimeUnit.SECONDS);
        Assert.assertNotNull(redelivered);
        Assert.assertEquals(redelivered.getValue(), "msg-1");

        // the dropped message doesn't keep the entry in the backlog once the rest of it is acknowledged
        consumer.acknowledge(redelivered);
        final Message<String> last = consumer.receive(10, TimeUnit.SECONDS);
        Assert.assertEquals(last.getValue(), "msg-2");
        consumer.acknowledge(last);
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(
                admin.topics().getStats(topic).getSubscriptions().get(subName).getMsgBacklog(), 0));
    }

    /**
     * The entries of {@link CustomBatchProducer} have no num_messages_in_batch in their metadata, so only the processor
     * knows how many messages an entry has.
     */
    @Test(dataProvider = "customBatchAcknowledgments")
    public void testAcknowledgePartOfCustomBatch(SubscriptionType subscriptionType, boolean cumulative,
                                                 String acknowledged, List<String> redelivered) throws Exception {
        // CustomBatchProducer writes entries without a producer name, which deduplication does not support
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        final String topic = newTopicName();
        final int numMessages = 3;

        @Cleanup
        final Consumer<String> consumer = subscribeWithCustomProcessor(topic, subscriptionType);
        final CustomBatchProducer producer = new CustomBatchProducer(
                (PersistentTopic) getTopicIfExists(topic).get().orElseThrow(), numMessages);
        for (int i = 0; i < numMessages; i++) {
            producer.sendAsync("msg-" + i);
        }
        for (int i = 0; i < numMessages; i++) {
            final Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s of the entry", i).isNotNull();
            assertThat(message.getValue()).isEqualTo("msg-" + i);
            if (message.getValue().equals(acknowledged)) {
                if (cumulative) {
                    consumer.acknowledgeCumulativeAsync(message).get(10, TimeUnit.SECONDS);
                } else {
                    consumer.acknowledgeAsync(message).get(10, TimeUnit.SECONDS);
                }
            }
        }
        consumer.close();

        @Cleanup
        final Consumer<String> restartedConsumer = subscribeWithCustomProcessor(topic, subscriptionType);
        for (String expected : redelivered) {
            final Message<String> message = restartedConsumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("%s was not acknowledged and must be redelivered", expected).isNotNull();
            assertThat(message.getValue()).as("next redelivered message").isEqualTo(expected);
            restartedConsumer.acknowledgeAsync(message).get(10, TimeUnit.SECONDS);
        }
        Awaitility.await().untilAsserted(() ->
                assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog())
                        .as("backlog after all messages of the entry are acknowledged").isZero());
    }

    private Consumer<String> subscribeWithCustomProcessor(String topic, SubscriptionType subscriptionType)
            throws PulsarClientException {
        return pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(subscriptionType)
                .isAckReceiptEnabled(true)
                .messagePayloadProcessor(new CustomBatchPayloadProcessor())
                .subscribe();
    }
}
