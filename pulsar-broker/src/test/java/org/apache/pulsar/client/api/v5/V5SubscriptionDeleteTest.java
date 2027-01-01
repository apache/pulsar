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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/** Deleting a subscription of a scalable topic while its consumers are attached to the segments. */
public class V5SubscriptionDeleteTest extends V5ClientBaseTest {

    private static final String SUBSCRIPTION = "sub";

    /** This queue consumer's subscription has no record on the scalable topic, only the segments' cursors. */
    @Test
    public void testDeleteFailsWithAttachedQueueConsumerAndCanBeRepeated() throws Exception {
        String topic = newScalableTopic(2);
        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(SUBSCRIPTION)
                .subscribe();
        assertDeleteFailsUntilConsumerIsClosed(topic, consumer);
    }

    @Test
    public void testDeleteFailsWithAttachedStreamConsumerAndCanBeRepeated() throws Exception {
        String topic = newScalableTopic(2);
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(SUBSCRIPTION)
                .subscribe();
        assertDeleteFailsUntilConsumerIsClosed(topic, consumer);
    }

    /**
     * The failed delete doesn't affect the stream consumer: after the split parent, it receives the messages that the
     * children got before the delete, although it isn't attached to them yet then and starts at the latest position.
     */
    @Test
    public void testStreamConsumerGoesOnAfterFailedDelete() throws Exception {
        String topic = newScalableTopic(1);
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.LATEST)
                .subscribe();
        Set<String> sent = new HashSet<>(send(topic, "parent"));
        admin.scalableTopics().splitSegment(topic, 0);
        sent.addAll(send(topic, "child"));

        assertDeleteFails(topic);

        Set<String> received = new HashSet<>();
        while (received.size() < sent.size()) {
            Message<String> message = consumer.receive(Duration.ofSeconds(30));
            assertThat(message).as("message after %s", received).isNotNull();
            received.add(message.value());
            consumer.acknowledgeCumulative(message.id());
        }
        assertThat(received).isEqualTo(sent);
    }

    private List<String> send(String topic, String prefix) throws Exception {
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        List<String> values = IntStream.range(0, 10).mapToObj(i -> prefix + i).toList();
        for (String value : values) {
            producer.newMessage().key(value).value(value).send();
        }
        return values;
    }

    private void assertDeleteFails(String topic) {
        assertThatThrownBy(() -> admin.scalableTopics().deleteSubscription(topic, SUBSCRIPTION))
                .isInstanceOf(PulsarAdminException.PreconditionFailedException.class)
                .hasMessageContaining("active connected consumers");
    }

    private void assertDeleteFailsUntilConsumerIsClosed(String topic, AutoCloseable consumer) throws Exception {
        Awaitility.await().untilAsserted(() -> {
            for (long segment = 0; segment < 2; segment++) {
                SegmentTopicStats.SubscriptionStats subscription = subscriptionOn(topic, segment);
                assertThat(subscription).isNotNull();
                assertThat(subscription.getConsumers()).hasSize(1);
            }
        });

        assertDeleteFails(topic);
        assertThat(subscriptionOn(topic, 0)).isNotNull();
        assertThat(subscriptionOn(topic, 1)).isNotNull();

        consumer.close();
        // Closing a stream consumer doesn't wait until the controller has unregistered it
        Awaitility.await().ignoreExceptionsInstanceOf(PulsarAdminException.PreconditionFailedException.class)
                .until(() -> {
                    admin.scalableTopics().deleteSubscription(topic, SUBSCRIPTION);
                    return true;
                });
        assertThat(subscriptionOn(topic, 0)).isNull();
        assertThat(subscriptionOn(topic, 1)).isNull();
    }

    private SegmentTopicStats.SubscriptionStats subscriptionOn(String topic, long segment) throws Exception {
        return admin.scalableTopics().getSegmentStats(topic, segment).getSubscriptions().get(SUBSCRIPTION);
    }
}
