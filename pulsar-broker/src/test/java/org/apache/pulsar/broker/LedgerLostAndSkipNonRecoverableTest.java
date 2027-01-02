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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.SharedPulsarCluster;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class LedgerLostAndSkipNonRecoverableTest extends SharedPulsarBaseTest {

    private boolean previousAutoSkipNonRecoverableData;

    @BeforeClass(alwaysRun = true)
    public void enableAutoSkipNonRecoverable() {
        previousAutoSkipNonRecoverableData = getConfig().isAutoSkipNonRecoverableData();
        getConfig().setAutoSkipNonRecoverableData(true);
    }

    // The other test classes that use the shared cluster expect the default
    @AfterClass(alwaysRun = true)
    public void restoreAutoSkipNonRecoverable() {
        getConfig().setAutoSkipNonRecoverableData(previousAutoSkipNonRecoverableData);
    }

    @DataProvider(name = "batchEnabled")
    public Object[][] batchEnabled(){
        return new Object[][]{
                {true},
                {false}
        };
    }

    @Test(timeOut = 30000, dataProvider = "batchEnabled")
    public void testMarkDeletedPositionCanForwardAfterTopicLedgerLost(boolean enabledBatch) throws Exception {
        String topicName = newTopicName();
        String subName = UUID.randomUUID().toString().replaceAll("-", "");

        log.info("create topic and subscription.");
        Consumer sub = createConsumer(topicName, subName, enabledBatch);
        sub.redeliverUnacknowledgedMessages();
        sub.close();

        log.info("send many messages.");
        int ledgerCount = 3;
        int messageCountPerLedger = enabledBatch ? 25 : 5;
        int messageCountPerEntry = enabledBatch ? 5 : 1;
        List<MessageIdImpl>[] sendMessages =
                sendManyMessages(topicName, ledgerCount, messageCountPerLedger, messageCountPerEntry);
        int sendMessageCount = Arrays.asList(sendMessages).stream()
                .flatMap(s -> s.stream()).collect(Collectors.toList()).size();
        log.info().attr("count", sendMessageCount).log("Sent messages");

        log.info("make individual ack.");
        ConsumerAndReceivedMessages consumerAndReceivedMessages1 =
                waitConsumeAndAllMessages(topicName, subName, enabledBatch, false, sendMessageCount);
        List<MessageIdImpl>[] messageIds = consumerAndReceivedMessages1.messageIds;
        Consumer<?> consumer = consumerAndReceivedMessages1.consumer;
        MessageIdImpl individualPosition = messageIds[1].get(messageCountPerEntry - 1);
        MessageIdImpl expectedMarkDeletedPosition =
                new MessageIdImpl(messageIds[0].get(0).getLedgerId(), messageIds[0].get(0).getEntryId(), -1);
        MessageIdImpl lastPosition =
                new MessageIdImpl(messageIds[2].get(4).getLedgerId(), messageIds[2].get(4).getEntryId(), -1);
        // Both in one ack, so the cursor persists them in one mark-delete: its mark-delete rate limit (1 per second)
        // would leave a second mark-delete right after the first one unpersisted until the next cursor flush.
        consumer.acknowledge(List.of(individualPosition, expectedMarkDeletedPosition));
        waitPersistentCursorLedger(topicName, subName, expectedMarkDeletedPosition.getLedgerId(),
                expectedMarkDeletedPosition.getEntryId());
        consumer.close();

        log.info().attr("ledgerId", individualPosition.getLedgerId()).log("Make lost ledger");
        getTopic(topicName, false).get().get().close(false);
        PulsarService pulsar = SharedPulsarCluster.get().getPulsarService();
        pulsar.getBookKeeperClient().deleteLedger(individualPosition.getLedgerId());

        log.info("send some messages.");
        int newMessageCount = sendManyMessages(topicName, 3, messageCountPerEntry).size();

        log.info("receive all messages then verify mark deleted position");
        // Everything but the acked first entry and the lost ledger: the rest of the first ledger, the third ledger and
        // the new messages.
        int remainingMessageCount = sendMessageCount - messageCountPerEntry - messageCountPerLedger + newMessageCount;
        ConsumerAndReceivedMessages consumerAndReceivedMessages2 =
                waitConsumeAndAllMessages(topicName, subName, enabledBatch, true, remainingMessageCount);
        waitMarkDeleteLargeAndEquals(topicName, subName, lastPosition.getLedgerId(), lastPosition.getEntryId());

        // cleanup
        consumerAndReceivedMessages2.consumer.close();
    }

    @DataProvider(name = "sharedSubscriptionTypes")
    public Object[][] sharedSubscriptionTypes() {
        return new Object[][]{
                {SubscriptionType.Shared},
                {SubscriptionType.Key_Shared}
        };
    }

    @Test(timeOut = 60000, dataProvider = "sharedSubscriptionTypes")
    public void testRedeliverUnackedMessagesAfterTopicLedgerLost(SubscriptionType subscriptionType) throws Exception {
        String topicName = newTopicName();
        String subName = "sub";
        admin.topics().createNonPartitionedTopic(topicName);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.JSON(String.class))
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(subscriptionType)
                .subscribe();

        // Two ledgers with 5 unacknowledged messages each
        List<MessageIdImpl>[] sentMessages = sendManyMessages(topicName, 2, 5, 1);
        receiveMessageIds(consumer, 10);

        // Lose the first ledger, and drop its read handle and the cached entries, so that reads go to storage
        long lostLedgerId = sentMessages[0].get(0).getLedgerId();
        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) getCursor(topicName, subName).getManagedLedger();
        getPulsar().getBookKeeperClient().deleteLedger(lostLedgerId);
        Assert.assertThrows(ExecutionException.class, () -> managedLedger.reopenReadHandle(lostLedgerId).get());
        ((ManagedLedgerFactoryImpl) getPulsar().getDefaultManagedLedgerFactory()).getEntryCacheManager().clear();

        consumer.redeliverUnacknowledgedMessages();
        Assert.assertEquals(receiveMessageIds(consumer, 5), new HashSet<>(sentMessages[1]));

        // New messages are delivered too
        Set<MessageId> newMessages = new HashSet<>(sendManyMessages(topicName, 5));
        Assert.assertEquals(receiveMessageIds(consumer, 5), newMessages);
    }

    private static Set<MessageId> receiveMessageIds(Consumer<?> consumer, int count) throws Exception {
        Set<MessageId> messageIds = new HashSet<>();
        for (int i = 0; i < count; i++) {
            Message<?> message = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(message, "Received " + i + " of " + count + " messages");
            messageIds.add(message.getMessageId());
        }
        return messageIds;
    }

    private ManagedCursorImpl getCursor(String topicName, String subName) throws Exception {
        PersistentSubscription subscription =
                (PersistentSubscription) getTopic(topicName, false)
                        .get().get().getSubscription(subName);
        return  (ManagedCursorImpl) subscription.getCursor();
    }

    private void waitMarkDeleteLargeAndEquals(String topicName, String subName, final long markDeletedLedgerId,
                                            final long markDeletedEntryId) throws Exception {
        Awaitility.await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            Position persistentMarkDeletedPosition = getCursor(topicName, subName).getMarkDeletedPosition();
            log.info().attr("markDeletedLedger", persistentMarkDeletedPosition.getLedgerId())
                    .attr("markDeletedEntry", persistentMarkDeletedPosition.getEntryId())
                    .attr("expectedLedger", markDeletedLedgerId)
                    .attr("expectedEntry", markDeletedEntryId)
                    .log("Mark deleted position");
            Assert.assertTrue(persistentMarkDeletedPosition.getLedgerId() >= markDeletedLedgerId);
            if (persistentMarkDeletedPosition.getLedgerId() > markDeletedLedgerId){
                return;
            }
            Assert.assertTrue(persistentMarkDeletedPosition.getEntryId() >= markDeletedEntryId);
        });
    }

    private void waitPersistentCursorLedger(String topicName, String subName, final long markDeletedLedgerId,
                                            final long markDeletedEntryId) throws Exception {
        Awaitility.await().untilAsserted(() -> {
            Position persistentMarkDeletedPosition = getCursor(topicName, subName).getPersistentMarkDeletedPosition();
            Assert.assertEquals(persistentMarkDeletedPosition.getLedgerId(), markDeletedLedgerId);
            Assert.assertEquals(persistentMarkDeletedPosition.getEntryId(), markDeletedEntryId);
        });
    }

    @SuppressWarnings("unchecked")
    private List<MessageIdImpl>[] sendManyMessages(String topicName, int ledgerCount, int messageCountPerLedger,
                                                   int messageCountPerEntry) throws Exception {
        @SuppressWarnings({"unchecked", "rawtypes"})        List<MessageIdImpl>[] messageIds = new List[ledgerCount];
        for (int i = 0; i < ledgerCount; i++){
            admin.topics().unload(topicName);
            if (messageCountPerEntry == 1) {
                messageIds[i] = sendManyMessages(topicName, messageCountPerLedger);
            } else {
                messageIds[i] = sendManyBatchedMessages(topicName, messageCountPerEntry,
                        messageCountPerLedger / messageCountPerEntry);
            }
        }
        return messageIds;
    }

    private List<MessageIdImpl> sendManyMessages(String topicName, int messageCountPerLedger,
                                                   int messageCountPerEntry) throws Exception {
        if (messageCountPerEntry == 1) {
            return sendManyMessages(topicName, messageCountPerLedger);
        } else {
            return sendManyBatchedMessages(topicName, messageCountPerEntry,
                    messageCountPerLedger / messageCountPerEntry);
        }
    }

    private List<MessageIdImpl> sendManyMessages(String topicName, int msgCount) throws Exception {
        List<MessageIdImpl> messageIdList = new ArrayList<>();
        final Producer<String> producer = pulsarClient.newProducer(Schema.JSON(String.class))
                .topic(topicName)
                .enableBatching(false)
                .create();
        long timestamp = System.currentTimeMillis();
        for (int i = 0; i < msgCount; i++){
            String messageSuffix = String.format("%s-%s", timestamp, i);
            MessageIdImpl messageIdSent = (MessageIdImpl) producer.newMessage()
                    .key(String.format("Key-%s", messageSuffix))
                    .value(String.format("Msg-%s", messageSuffix))
                    .send();
            messageIdList.add(messageIdSent);
        }
        producer.close();
        return messageIdList;
    }

    private List<MessageIdImpl> sendManyBatchedMessages(String topicName, int msgCountPerEntry, int entryCount)
            throws Exception {
        Producer<String> producer = pulsarClient.newProducer(Schema.JSON(String.class))
                .topic(topicName)
                .enableBatching(true)
                .batchingMaxPublishDelay(Integer.MAX_VALUE, TimeUnit.SECONDS)
                .batchingMaxMessages(Integer.MAX_VALUE)
                .create();
        List<CompletableFuture<MessageId>> messageIdFutures = new ArrayList<>();
        for (int i = 0; i < entryCount; i++){
            for (int j = 0; j < msgCountPerEntry; j++){
                CompletableFuture<MessageId> messageIdFuture =
                        producer.newMessage().value(String.format("entry-seq[%s], batch_index[%s]", i, j)).sendAsync();
                messageIdFutures.add(messageIdFuture);
            }
            producer.flush();
        }
        producer.close();
        FutureUtil.waitForAll(messageIdFutures).get();
        return messageIdFutures.stream().map(f -> (MessageIdImpl) f.join()).collect(Collectors.toList());
    }

    private ConsumerAndReceivedMessages waitConsumeAndAllMessages(String topicName, String subName,
                                                            final boolean enabledBatch,
                                                            boolean ack, int messageCount) throws Exception {
        List<MessageIdImpl> messageIds = new ArrayList<>();
        final Consumer<?> consumer = createConsumer(topicName, subName, enabledBatch);
        for (int i = 0; i < messageCount; i++) {
            Message<?> message = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(message, "Received " + i + " of " + messageCount + " messages");
            messageIds.add((MessageIdImpl) message.getMessageId());
            if (ack) {
                consumer.acknowledge(message);
            }
        }
        log.info().attr("count", messageIds.size()).log("Received messages");
        return new ConsumerAndReceivedMessages(consumer, sortMessageId(messageIds, enabledBatch));
    }

    @AllArgsConstructor
    private static class ConsumerAndReceivedMessages {
        private Consumer<?> consumer;
        private List<MessageIdImpl>[] messageIds;
    }

    @SuppressWarnings("unchecked")
    private List<MessageIdImpl>[] sortMessageId(List<MessageIdImpl> messageIds, boolean enabledBatch){
        Map<Long, List<MessageIdImpl>> map = messageIds.stream().collect(Collectors.groupingBy(v -> v.getLedgerId()));
        TreeMap<Long, List<MessageIdImpl>> sortedMap = new TreeMap<>(map);
        @SuppressWarnings({"unchecked", "rawtypes"})
        List<MessageIdImpl>[] res = new List[sortedMap.size()];
        Iterator<Map.Entry<Long, List<MessageIdImpl>>> iterator = sortedMap.entrySet().iterator();
        for (int i = 0; i < sortedMap.size(); i++){
            res[i] = iterator.next().getValue();
        }
        for (List<MessageIdImpl> list : res){
            list.sort((m1, m2) -> {
                if (enabledBatch){
                    BatchMessageIdImpl mb1 = (BatchMessageIdImpl) m1;
                    BatchMessageIdImpl mb2 = (BatchMessageIdImpl) m2;
                    return (int) (mb1.getLedgerId() * 1000000 + mb1.getEntryId() * 1000 + mb1.getBatchIndex()
                            - mb2.getLedgerId() * 1000000 + mb2.getEntryId() * 1000 + mb2.getBatchIndex());
                }
                return (int) (m1.getLedgerId() * 1000 + m1.getEntryId()
                        - m2.getLedgerId() * 1000 + m2.getEntryId());
            });
        }
        return res;
    }

    private Consumer<String> createConsumer(String topicName, String subName, boolean enabledBatch) throws Exception {
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.JSON(String.class))
                .autoScaledReceiverQueueSizeEnabled(false)
                .subscriptionType(SubscriptionType.Failover)
                .isAckReceiptEnabled(true)
                // Each acknowledge() waits for its receipt: send it at once instead of after 100 ms of grouping
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .enableBatchIndexAcknowledgment(enabledBatch)
                .receiverQueueSize(1000)
                .topic(topicName)
                .subscriptionName(subName)
                .subscribe();
        return consumer;
    }
}
