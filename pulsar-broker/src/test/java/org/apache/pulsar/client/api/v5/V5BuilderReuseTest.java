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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * An application can use a builder again for the next producer or consumer. The ones that were created with it before
 * must not change, neither at once nor for the segments that a split adds later.
 */
public class V5BuilderReuseTest extends V5ClientBaseTest {

    @Test(timeOut = 60_000)
    public void testProducerNames() throws Exception {
        String topic = newScalableTopic(1);
        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string()).topic(topic)
                .subscriptionName("sub").subscribe();
        ProducerBuilder<String> builder = v5Client.newProducer(Schema.string()).topic(topic);
        @Cleanup
        Producer<String> first = builder.producerName("first").create();
        @Cleanup
        Producer<String> second = builder.producerName("second").create();
        split(topic);
        assertThat(producerNameOfNextMessage(first, consumer)).startsWith("first-seg-");
        assertThat(producerNameOfNextMessage(second, consumer)).startsWith("second-seg-");
        assertThat(first.producerName()).isEqualTo("first");
        assertThat(second.producerName()).isEqualTo("second");
    }

    private static String producerNameOfNextMessage(Producer<String> producer, QueueConsumer<String> consumer)
            throws Exception {
        producer.newMessage().key("k").value("v").send();
        Message<String> msg = consumer.receive(Duration.ofSeconds(10));
        assertThat(msg).isNotNull();
        return msg.producerName().orElseThrow();
    }

    @Test(timeOut = 60_000)
    public void testQueueSubscriptions() throws Exception {
        String topic = newScalableTopic(1);
        QueueConsumerBuilder<String> builder = v5Client.newQueueConsumer(Schema.string()).topic(topic);
        @Cleanup
        QueueConsumer<String> a = builder.subscriptionName("a").subscribe();
        @Cleanup
        QueueConsumer<String> b = builder.subscriptionName("b").subscribe();
        split(topic);
        List<String> sent = send(topic, 20);
        assertThat(received(a, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(received(b, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
    }

    /** A namespace consumer subscribes to a new topic long after it was created itself. */
    @Test(timeOut = 60_000)
    public void testQueueSubscriptionsOfNamespace() throws Exception {
        QueueConsumerBuilder<String> builder = v5Client.newQueueConsumer(Schema.string()).namespace(getNamespace())
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        @Cleanup
        QueueConsumer<String> a = builder.subscriptionName("a").subscribe();
        @Cleanup
        QueueConsumer<String> b = builder.subscriptionName("b").subscribe();
        List<String> sent = send(newScalableTopic(2), 20);
        assertThat(received(a, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(received(b, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
    }

    @Test(timeOut = 60_000)
    public void testStreamSubscriptions() throws Exception {
        String topic = newScalableTopic(1);
        StreamConsumerBuilder<String> builder = v5Client.newStreamConsumer(Schema.string()).topic(topic);
        @Cleanup
        StreamConsumer<String> a = builder.subscriptionName("a").subscribe();
        @Cleanup
        StreamConsumer<String> b = builder.subscriptionName("b").subscribe();
        split(topic);
        List<String> sent = send(topic, 20);
        assertThat(received(a, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(received(b, sent.size())).containsExactlyInAnyOrderElementsOf(sent);
    }

    @Test(timeOut = 60_000)
    public void testStreamConsumerNamesOnSameNamespaceSubscription() throws Exception {
        StreamConsumerBuilder<String> builder = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace()).subscriptionName("sub");
        @Cleanup
        StreamConsumer<String> a = builder.subscribe();
        @Cleanup
        StreamConsumer<String> b = builder.subscribe();
        assertThat(a.consumerName()).isNotEmpty();
        assertThat(b.consumerName()).isNotEmpty().isNotEqualTo(a.consumerName());

        // Each consumer must keep its own identity when the namespace watcher discovers a topic.
        String topic = newScalableTopic(2);
        String suffix = "-" + TopicName.get(topic).getLocalName();
        Awaitility.await().untilAsserted(() -> {
            var subscription = admin.scalableTopics().getStats(topic).getSubscriptions().get("sub");
            assertThat(subscription).isNotNull();
            assertThat(subscription.getConsumers()).filteredOn(ScalableTopicStats.ConsumerStats::isConnected)
                    .extracting(ScalableTopicStats.ConsumerStats::getConsumerName)
                    .containsExactlyInAnyOrder(a.consumerName() + suffix, b.consumerName() + suffix);
        });
    }

    private static List<String> received(StreamConsumer<String> consumer, int expected) throws Exception {
        List<String> received = new ArrayList<>();
        while (received.size() < expected) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(10));
            if (msg == null) {
                break;
            }
            received.add(msg.value());
            consumer.acknowledgeCumulative(msg.id());
        }
        return received;
    }

    private void split(String topic) throws Exception {
        long active = admin.scalableTopics().getMetadata(topic).getSegments().values().stream()
                .filter(segment -> segment.isActive()).findFirst().orElseThrow().getSegmentId();
        admin.scalableTopics().splitSegment(topic, active);
    }

    private List<String> send(String topic, int count) throws Exception {
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        List<String> sent = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            producer.newMessage().key("k-" + i).value("v-" + i).send();
            sent.add("v-" + i);
        }
        return sent;
    }

    /** Receives up to {@code expected} messages, and looks whether one more comes. */
    private static List<String> received(QueueConsumer<String> consumer, int expected) throws Exception {
        List<String> received = new ArrayList<>();
        while (received.size() <= expected) {
            Message<String> msg = consumer.receive(
                    received.size() < expected ? Duration.ofSeconds(10) : Duration.ofMillis(500));
            if (msg == null) {
                break;
            }
            received.add(msg.value());
            consumer.acknowledge(msg.id());
        }
        return received;
    }
}
