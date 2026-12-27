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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ExpireMessagesExcludedTest extends ProducerConsumerBase {

    // branch-4.0 has no SharedPulsarBaseTest: run on the mocked broker of ProducerConsumerBase instead.
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    // Expiring a part of a batch needs batch index acknowledgments, which are disabled by default on branch-4.0.
    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setAcknowledgmentAtBatchIndexLevelEnabled(true);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testExpireByPositionPastEndRejected() throws Exception {
        String topic = newTopicName();
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(producer.send("m" + i));
        }
        MessageIdImpl last = (MessageIdImpl) ids.get(4);
        MessageIdImpl nextEntry = new MessageIdImpl(last.getLedgerId(), last.getEntryId() + 1, -1);
        MessageIdImpl laterLedger = new MessageIdImpl(last.getLedgerId() + 1, 0, -1);
        for (MessageIdImpl position : new MessageIdImpl[]{nextEntry, laterLedger}) {
            PulsarAdminException error = expectThrows(PulsarAdminException.class,
                    () -> admin.topics().expireMessages(topic, "sub", position, true));
            assertEquals(error.getStatusCode(), 409);
        }
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog(), 5);
    }

    @DataProvider
    public Object[][] expiryBoundaries() {
        return new Object[][] {
                {false, true, 1}, {false, false, 1},
                {true, true, 0}, {true, true, 1}, {true, false, 1}, {true, false, 2}
        };
    }

    @Test(dataProvider = "expiryBoundaries")
    public void testExpireByPosition(boolean batching, boolean excluded, int index) throws Exception {
        String topic = newTopicName();
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(batching).batchingMaxMessages(3).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        List<CompletableFuture<MessageId>> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(producer.sendAsync("m" + i));
        }
        producer.flush();
        MessageId boundary = ids.get(index).get();
        if (batching) {
            assertEquals(((BatchMessageIdImpl) boundary).getBatchIndex(), index);
        }
        admin.topics().expireMessages(topic, "sub", boundary, excluded);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .enableBatchIndexAcknowledgment(true).subscriptionName("sub").subscribe();
        for (int i = excluded ? index : index + 1; i < 5; i++) {
            assertEquals(consumer.receive(5, TimeUnit.SECONDS).getValue(), "m" + i);
        }
    }
}
