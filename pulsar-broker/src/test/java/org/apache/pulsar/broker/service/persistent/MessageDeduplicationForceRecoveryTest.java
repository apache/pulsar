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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class MessageDeduplicationForceRecoveryTest extends BrokerTestBase {

    private static final int NUM_MESSAGES = 10;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        // The test takes the snapshots itself
        conf.setBrokerDeduplicationSnapshotFrequencyInSeconds(0);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @AfterMethod(alwaysRun = true)
    public void reset() {
        pulsarTestContext.getMockBookKeeper().setReadHandleInterceptor(null);
        pulsar.getConfiguration().setManagedLedgerForceRecovery(false);
    }

    @Test(timeOut = 60000)
    public void testLoadTopicWhenEntriesAfterSnapshotCannotBeRead() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/dedup-force-recovery");
        // Each load of the topic starts a new ledger. No snapshot is taken, so the replay starts from the first one.
        final Position lastUnreadable = sendMessages(topic, "producer-1");
        admin.topics().unload(topic);
        final Position lastReadable = sendMessages(topic, "producer-2");
        admin.topics().unload(topic);
        assertThat(lastReadable.getLedgerId()).isGreaterThan(lastUnreadable.getLedgerId());

        pulsarTestContext.getMockBookKeeper().setReadHandleInterceptor(
                (ledgerId, firstEntry, lastEntry, entries) -> {
                    if (ledgerId == lastUnreadable.getLedgerId()) {
                        entries.close();
                        return CompletableFuture.failedFuture(new BKException.BKBookieHandleNotAvailableException());
                    }
                    return CompletableFuture.completedFuture(entries);
                });
        assertThatThrownBy(() -> loadTopic(topic))
                .as("load without force recovery")
                .hasCauseInstanceOf(ManagedLedgerException.class)
                .hasMessageContaining("Bookie handle is not available");

        pulsar.getConfiguration().setManagedLedgerForceRecovery(true);
        @Cleanup
        final TestLogAppender logAppender = TestLogAppender.create(MessageDeduplication.class);
        final PersistentTopic persistentTopic = loadTopic(topic);
        final MessageDeduplication deduplication = persistentTopic.getMessageDeduplication();
        assertThat(deduplication.isEnabled()).isTrue();
        assertThat(deduplication.getLastPublishedSequenceId("producer-1")).as("skipped entries").isEqualTo(-1);
        assertThat(deduplication.getLastPublishedSequenceId("producer-2")).as("replayed entries")
                .isEqualTo(NUM_MESSAGES - 1);
        assertThat(logAppender.getEvents())
                .filteredOn(event -> event.getLevel() == Level.ERROR)
                .singleElement()
                .satisfies(event -> {
                    assertThat(event.getMessage().getFormattedMessage()).contains("may be accepted again");
                    assertThat(event.getContextData().toMap())
                            .containsEntry("firstPosition", lastUnreadable.getLedgerId() + ":0")
                            .containsEntry("lastPosition", lastUnreadable.toString());
                });

        // The next snapshot moves the cursor past the skipped entries, so the topic loads without force recovery again
        deduplication.takeSnapshot();
        Awaitility.await().untilAsserted(() -> assertThat(deduplication.getManagedCursor().getMarkDeletedPosition())
                .isGreaterThanOrEqualTo(lastReadable));
        pulsar.getConfiguration().setManagedLedgerForceRecovery(false);
        admin.topics().unload(topic);
        assertThat(loadTopic(topic).getMessageDeduplication().getLastPublishedSequenceId("producer-2"))
                .isEqualTo(NUM_MESSAGES - 1);
    }

    private Position sendMessages(String topic, String producerName) throws Exception {
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .producerName(producerName).enableBatching(false).create();
        for (int i = 0; i < NUM_MESSAGES; i++) {
            producer.send("msg-" + i);
        }
        return loadTopic(topic).getLastPosition();
    }

    private PersistentTopic loadTopic(String topic) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getOrCreateTopic(topic).get(30, TimeUnit.SECONDS);
    }
}
