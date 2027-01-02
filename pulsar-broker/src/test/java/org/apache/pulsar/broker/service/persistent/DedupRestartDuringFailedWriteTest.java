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

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.pulsar.broker.testcontext.NonClosableMockBookKeeper;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class DedupRestartDuringFailedWriteTest extends ProducerConsumerBase {
    private final AtomicInteger ledgers = new AtomicInteger();
    private OrderedExecutor bookKeeperExecutor;
    private volatile Runnable failCreation;
    private volatile Runnable completeCreation;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ledgers.set(0);
        failCreation = null;
        completeCreation = null;
        conf.setBrokerDeduplicationEnabled(true);
        conf.setManagedLedgerMaxEntriesPerLedger(10);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        if (bookKeeperExecutor != null) {
            bookKeeperExecutor.shutdownNow();
        }
    }

    private List<String> storedMessages(String topic) throws Exception {
        List<String> messages = new ArrayList<>();
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .create()) {
            while (reader.hasMessageAvailable()) {
                messages.add(new String(reader.readNext(5, TimeUnit.SECONDS).getData()));
            }
        }
        return messages;
    }

    /** Holds back the creation of the second ledger of the topic until the test completes or fails it. */
    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder builder) {
        bookKeeperExecutor = OrderedExecutor.newBuilder().numThreads(1).name("mock-bookkeeper").build();
        try {
            builder.bookKeeperClient(new NonClosableMockBookKeeper(bookKeeperExecutor) {
                @Override
                public void asyncCreateLedger(int ensSize, int writeQuorumSize, int ackQuorumSize,
                                              BookKeeper.DigestType digestType, byte[] passwd,
                                              AsyncCallback.CreateCallback cb, Object ctx,
                                              Map<String, byte[]> properties) {
                    Runnable create = () -> super.asyncCreateLedger(ensSize, writeQuorumSize, ackQuorumSize,
                            digestType, passwd, cb, ctx, properties);
                    boolean topicLedger = new String(properties.getOrDefault("pulsar/managed-ledger", new byte[0]))
                            .contains("restart") && !properties.containsKey("pulsar/cursor");
                    if (topicLedger && ledgers.incrementAndGet() == 2) {
                        failCreation = () -> bookKeeperExecutor.chooseThread().execute(() ->
                                cb.createComplete(BKException.Code.NotEnoughBookiesException, null, ctx));
                        completeCreation = () -> bookKeeperExecutor.chooseThread().execute(create);
                    } else {
                        create.run();
                    }
                }
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test(timeOut = 60_000)
    public void messageOfTheFailedWriteIsNotReportedAsPublished() throws Exception {
        String topic = "persistent://my-property/my-ns/restart";
        List<String> expected = new ArrayList<>();
        PulsarClient client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        Producer<byte[]> producer = client.newProducer().topic(topic).producerName("app").enableBatching(false)
                .create();
        for (int i = 0; i < 10; i++) {
            producer.send(("message-" + i).getBytes());
            expected.add("message-" + i);
        }
        // The first ledger is full. Message 10 waits for the next one, and the application crashes
        producer.sendAsync("message-10".getBytes());
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        Awaitility.await().until(() -> failCreation != null
                && persistentTopic.getMessageDeduplication().highestSequencedPushed.get("app") == 10);
        assertThat(persistentTopic.getLastPublishedSequenceId("app")).isEqualTo(9L);
        client.shutdown();
        Awaitility.await().until(() -> persistentTopic.getProducers().isEmpty());

        // The application starts again and asks where to continue. Then the write of message 10 fails
        try (Producer<byte[]> restarted = pulsarClient.newProducer().topic(topic).producerName("app")
                .enableBatching(false).create()) {
            long last = restarted.getLastSequenceId();
            assertThat(last).isEqualTo(9L);
            failCreation.run();
            for (long i = last + 1; i <= 12; i++) {
                restarted.newMessage().sequenceId(i).value(("message-" + i).getBytes()).send();
            }
        }
        for (int i = 10; i <= 12; i++) {
            expected.add("message-" + i);
        }
        assertThat(storedMessages(topic)).containsExactlyElementsOf(expected);
    }

    @Test(timeOut = 60_000)
    public void messageOfThePendingWriteIsNotStoredTwiceWhenItSucceeds() throws Exception {
        String topic = "persistent://my-property/my-ns/restart";
        List<String> expected = new ArrayList<>();
        PulsarClient client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        Producer<byte[]> producer = client.newProducer().topic(topic).producerName("app").enableBatching(false)
                .create();
        for (int i = 0; i < 10; i++) {
            producer.send(("message-" + i).getBytes());
            expected.add("message-" + i);
        }
        producer.sendAsync("message-10".getBytes());
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        Awaitility.await().until(() -> failCreation != null
                && persistentTopic.getMessageDeduplication().highestSequencedPushed.get("app") == 10);
        client.shutdown();
        Awaitility.await().until(() -> persistentTopic.getProducers().isEmpty());

        try (Producer<byte[]> restarted = pulsarClient.newProducer().topic(topic).producerName("app")
                .enableBatching(false).create()) {
            long last = restarted.getLastSequenceId();
            assertThat(last).isEqualTo(9L);
            completeCreation.run();
            Awaitility.await().until(() -> persistentTopic.getMessageDeduplication()
                    .getHighestSequencedPersisted("app") == 10L);
            assertThat(persistentTopic.getLastPublishedSequenceId("app")).isEqualTo(10L);
            for (long i = last + 1; i <= 12; i++) {
                restarted.newMessage().sequenceId(i).value(("message-" + i).getBytes()).send();
            }
        }
        for (int i = 10; i <= 12; i++) {
            expected.add("message-" + i);
        }
        assertThat(storedMessages(topic)).containsExactlyElementsOf(expected);
    }
}
