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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RejectedMessageTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void rejectedMessageFails() throws Exception {
        String topic = "persistent://my-property/my-ns/rejected";
        admin.topics().createNonPartitionedTopic(topic);
        admin.topicPolicies().setDelayedDeliveryPolicy(topic, DelayedDeliveryPolicies.builder().active(true)
                .tickTime(1000).maxDeliveryDelayInMillis(5000).build());
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        Awaitility.await().until(() -> persistentTopic.getDelayedDeliveryMaxDelayInMillis() == 5000);

        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        for (int i = 0; i < 200; i++) {
            producer.sendAsync(("message-" + i).getBytes());
        }
        CompletableFuture<MessageId> rejected = producer.newMessage().value("rejected".getBytes())
                .deliverAfter(1, TimeUnit.HOURS).sendAsync();
        assertThatThrownBy(() -> rejected.get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.NotAllowedException.class);
    }
}
