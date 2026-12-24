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
package org.apache.pulsar.broker;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class LedgerEntryLostAndSkipNonRecoverableTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setAutoSkipNonRecoverableData(true);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60000)
    public void testReaderGetsAllReadableMessagesWhenEntriesAreLost() throws Exception {
        String topic = newTopicName();
        List<MessageIdImpl> messageIds = new ArrayList<>();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        for (int i = 0; i < 10; i++) {
            messageIds.add((MessageIdImpl) producer.send("msg-" + i));
        }
        // A durable subscription keeps the ledger from being trimmed
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        // Drop the cached entries and the cached last position
        admin.topics().unload(topic);
        // An entry in the middle and the last one are lost, and their ledger still exists
        long lostLedgerId = messageIds.get(0).getLedgerId();
        Set<Long> lostEntries = Set.of(messageIds.get(5).getEntryId(), messageIds.get(9).getEntryId());
        pulsarTestContext.getMockBookKeeper().setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (ledgerId != lostLedgerId
                    || lostEntries.stream().noneMatch(entryId -> firstEntry <= entryId && entryId <= lastEntry)) {
                return CompletableFuture.completedFuture(entries);
            }
            entries.close();
            return CompletableFuture.failedFuture(BKException.create(BKException.Code.NoSuchEntryException));
        });

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic)
                .startMessageId(MessageId.earliest).create();
        MessageIdAdv lastMessageId = (MessageIdAdv) reader.getLastMessageIds().get(0);
        assertThat(lastMessageId.getEntryId()).isEqualTo(messageIds.get(8).getEntryId());
        assertThat(readAvailableMessages(reader)).containsExactly(
                "msg-0", "msg-1", "msg-2", "msg-3", "msg-4", "msg-6", "msg-7", "msg-8");

        producer.send("new-msg");
        assertThat(readAvailableMessages(reader)).containsExactly("new-msg");
    }

    private static List<String> readAvailableMessages(Reader<String> reader) throws Exception {
        List<String> messages = new ArrayList<>();
        while (reader.hasMessageAvailable()) {
            Message<String> message = reader.readNext(10, TimeUnit.SECONDS);
            assertThat(message).as("the message that is available after %s", messages).isNotNull();
            messages.add(message.getValue());
        }
        return messages;
    }
}
