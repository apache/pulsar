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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.testcontext.NonClosableMockBookKeeper;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Reader;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DedupWriteFailureTest extends ProducerConsumerBase {
    private final AtomicInteger ledgers = new AtomicInteger();
    private OrderedExecutor bookKeeperExecutor;
    private volatile String topic;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        conf.setManagedLedgerMaxEntriesPerLedger(1000);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        bookKeeperExecutor.shutdownNow();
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

    /** Fails the creation of the third ledger of each topic, as if there were not enough bookies for a moment. */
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
                    boolean topicLedger = new String(properties.getOrDefault("pulsar/managed-ledger", new byte[0]))
                            .contains("write-failure") && !properties.containsKey("pulsar/cursor");
                    if (topicLedger && ledgers.incrementAndGet() == 3) {
                        keepConnectionBusy();
                        bookKeeperExecutor.chooseThread().execute(() ->
                                cb.createComplete(BKException.Code.NotEnoughBookiesException, null, ctx));
                    } else {
                        super.asyncCreateLedger(ensSize, writeQuorumSize, ackQuorumSize, digestType, passwd, cb, ctx,
                                properties);
                    }
                }
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /** Gives the thread of the connection other work for a while, as the other clients of a broker would. */
    private void keepConnectionBusy() {
        TransportCnx connection = pulsar.getBrokerService().getTopicReference(topic).orElseThrow().getProducers()
                .values().iterator().next().getCnx();
        new Thread(() -> {
            for (int i = 0; i < 1000; i++) {
                connection.execute(() -> LockSupport.parkNanos(100_000));
                LockSupport.parkNanos(100_000);
            }
        }).start();
    }

    @Test(timeOut = 300_000)
    public void confirmedMessagesAreStored() throws Exception {
        for (int round = 0; round < 10; round++) {
            topic = "persistent://my-property/my-ns/write-failure-" + round;
            ledgers.set(0);
            admin.topics().createNonPartitionedTopic(topic);
            admin.topics().createSubscription(topic, "sub", MessageId.earliest);
            Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false)
                    .sendTimeout(0, TimeUnit.SECONDS).maxPendingMessages(50_000).create();
            Set<String> expected = new HashSet<>();
            List<CompletableFuture<MessageId>> sends = new ArrayList<>();
            for (int i = 0; i < 6000; i++) {
                expected.add("message-" + i);
                sends.add(producer.sendAsync(("message-" + i).getBytes()));
            }
            // Every send succeeds
            for (CompletableFuture<MessageId> send : sends) {
                send.get(30, TimeUnit.SECONDS);
            }
            producer.close();
            assertThat(ledgers).as("the creation of a ledger failed").hasValueGreaterThan(3);
            expected.removeAll(storedMessages(topic));
            assertThat(expected).as("confirmed messages that are not in the topic, round %s", round).isEmpty();
        }
    }
}
