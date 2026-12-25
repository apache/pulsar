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
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class MultiTopicChunkedNegativeAckTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] subscriptionAndNackCases() {
        return new Object[][]{
                {SubscriptionType.Shared, false}, {SubscriptionType.Shared, true},
                {SubscriptionType.Key_Shared, false}, {SubscriptionType.Key_Shared, true},
                {SubscriptionType.Exclusive, false}, {SubscriptionType.Exclusive, true},
                {SubscriptionType.Failover, false}, {SubscriptionType.Failover, true}
        };
    }

    @Test(dataProvider = "subscriptionAndNackCases", timeOut = 60000)
    public void testPartitionedChunkedMessageIsRedelivered(SubscriptionType subscriptionType,
                                                        boolean nackMessage) throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(subscriptionType)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .expireTimeOfIncompleteChunkedMessage(1, TimeUnit.HOURS)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .enableChunking(true)
                .chunkMaxMessageSize(100)
                .create();
        String value = "x".repeat(300);
        producer.newMessage().key("key").value(value).send();
        Message<String> original = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(original).isNotNull();
        assertThat(original.getValue()).isEqualTo(value);
        assertThat(consumer).isInstanceOf(MultiTopicsConsumerImpl.class);
        assertThat(((TopicMessageIdImpl) original.getMessageId()).getInnerMessageId())
                .isInstanceOf(ChunkMessageIdImpl.class);

        if (nackMessage) {
            consumer.negativeAcknowledge(original);
        } else {
            consumer.negativeAcknowledge(original.getMessageId());
        }
        Message<String> redelivered = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(redelivered)
                .as("complete message after nack, subscriptionType=%s, nackMessage=%s", subscriptionType, nackMessage)
                .isNotNull();
        assertThat(redelivered.getValue()).isEqualTo(value);
        consumer.acknowledge(redelivered);
    }
}
