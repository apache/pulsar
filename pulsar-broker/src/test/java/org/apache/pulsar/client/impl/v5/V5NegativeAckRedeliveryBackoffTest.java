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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class V5NegativeAckRedeliveryBackoffTest extends V5ClientBaseTest {

    @DataProvider
    public Object[][] namespaceSubscription() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "namespaceSubscription")
    public void negativeAckBackoffGrowsWithRedeliveryCount(boolean namespace) throws Exception {
        String topic = newScalableTopic(1);
        var builder = (QueueConsumerBuilderV5<String>) v5Client.newQueueConsumer(Schema.string());
        if (namespace) {
            builder.namespace(getNamespace());
        } else {
            builder.topic(topic);
        }
        builder.subscriptionName("backoff").negativeAckRedeliveryBackoff(
                BackoffPolicy.exponential(Duration.ofMillis(50), Duration.ofMillis(250)));

        // Record the actual delays chosen by the segment's tracker, independent of timer and broker latency.
        var conf = builder.getConfForTesting();
        var backoff = conf.getNegativeAckRedeliveryBackoff();
        List<Long> delays = new CopyOnWriteArrayList<>();
        conf.setNegativeAckRedeliveryBackoff(count -> {
            long delay = backoff.next(count);
            delays.add(delay);
            return delay;
        });

        try (Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
             QueueConsumer<String> consumer = builder.subscribe()) {
            producer.newMessage().value("retry").send();
            for (int count = 0; count <= 4; count++) {
                Message<String> message = consumer.receive(Duration.ofSeconds(10));
                assertThat(message).as("delivery with redelivery count %s", count).isNotNull();
                assertThat(message.redeliveryCount()).isEqualTo(count);
                switch (count) {
                    case 0, 1 -> consumer.negativeAcknowledge(message.id());
                    case 2 -> consumer.async().negativeAcknowledge(message);
                    case 3 -> consumer.async().negativeAcknowledge(message.id());
                    default -> consumer.acknowledge(message.id());
                }
            }
            assertThat(delays).as("negative ack delays in milliseconds").containsExactly(50L, 100L, 200L, 250L);
        }
    }
}
