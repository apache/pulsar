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
package org.apache.pulsar.compaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.BkEnsemblesTestBase;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker-compaction")
public class CompactedLedgerHandleTest extends BkEnsemblesTestBase {

    private static final String NAMESPACE = "prop/ns-compaction";

    @Test(timeOut = 60000)
    public void testUnloadClosesCompactedLedgerHandle() throws Exception {
        String topic = createCompactedTopic();
        List<LedgerHandle> handles = new ArrayList<>();
        handles.add(compactedLedger(loadTopic(topic)));
        long ledgerId = handles.get(0).getId();
        for (int i = 0; i < 3; i++) {
            admin.topics().unload(topic);
            LedgerHandle reopened = compactedLedger(loadTopic(topic));
            assertThat(reopened.getId()).isEqualTo(ledgerId);
            assertThat(handles).doesNotContain(reopened);
            handles.add(reopened);
        }

        assertThat(openHandles(ledgerId, handles))
                .as("only the loaded topic keeps a handle open")
                .containsExactly(handles.get(handles.size() - 1));
        // A read issued after the handle was closed still completes.
        try (LedgerEntries entries = handles.get(0).readAsync(0, 0).get(10, TimeUnit.SECONDS)) {
            assertThat(entries.getEntry(0).getLength()).isPositive();
        }

        admin.topics().unload(topic);
        assertThat(openHandles(ledgerId, handles)).as("no handle is left after the last unload").isEmpty();
    }

    @Test(timeOut = 60000)
    public void testTopicKeepsCompactedLedgerHandleOpenWhenCloseFails() throws Exception {
        String topicName = createCompactedTopic();
        PersistentTopic topic = loadTopic(topicName);
        LedgerHandle handle = compactedLedger(topic);
        PersistentSubscription failing = mock(PersistentSubscription.class);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("injected close failure")))
                .when(failing).close(anyBoolean(), any());
        topic.getSubscriptions().put("failing", failing);
        try {
            assertThat(topic.close()).failsWithin(10, TimeUnit.SECONDS);
        } finally {
            topic.getSubscriptions().remove("failing");
        }

        assertThat(loadTopic(topicName)).isSameAs(topic);
        assertThat(openHandles(handle.getId(), List.of(handle)))
                .as("the topic is back in service and still reads from this handle")
                .containsExactly(handle);

        admin.topics().unload(topicName);
        assertThat(openHandles(handle.getId(), List.of(handle))).isEmpty();
    }

    private String createCompactedTopic() throws Exception {
        admin.namespaces().createNamespace(NAMESPACE, Set.of("usc"));
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE + "/topic");
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic persistentTopic = loadTopic(topic);
        // The compactor can take the topic for empty when messages are published during the recovery.
        persistentTopic.checkIfTransactionBufferRecoverCompletely().get(10, TimeUnit.SECONDS);
        try (PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
                Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
            producer.newMessage().key("key").value("old").send();
            producer.newMessage().key("key").value("new").send();
        }
        admin.topics().triggerCompaction(topic);
        Awaitility.await().until(() -> persistentTopic.getCompactedTopicContext().isPresent());
        return topic;
    }

    private PersistentTopic loadTopic(String topic) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false)
                .get(10, TimeUnit.SECONDS).orElseThrow();
    }

    private static LedgerHandle compactedLedger(PersistentTopic topic) {
        return topic.getCompactedTopicContext().orElseThrow().getLedger();
    }

    /**
     * Returns the handles that are not closed. Only those still receive changes of the ledger metadata.
     */
    private List<LedgerHandle> openHandles(long ledgerId, List<LedgerHandle> handles) throws Exception {
        String change = UUID.randomUUID().toString();
        CompletableFuture<LedgerHandle> opened = new CompletableFuture<>();
        pulsar.getBookKeeperClient().asyncOpenLedger(ledgerId, Compactor.COMPACTED_TOPIC_LEDGER_DIGEST_TYPE,
                Compactor.COMPACTED_TOPIC_LEDGER_PASSWORD, (rc, ledger, ctx) -> {
                    if (rc != BKException.Code.OK) {
                        opened.completeExceptionally(BKException.create(rc));
                    } else {
                        opened.complete(ledger);
                    }
                }, null, true);
        try (LedgerHandle observer = opened.get(10, TimeUnit.SECONDS)) {
            changeMetadata(ledgerId, change, observer);
            // Changes are delivered in order: when the observer has the second one, all open handles have the first.
            changeMetadata(ledgerId, UUID.randomUUID().toString(), observer);
        }
        return handles.stream().filter(handle -> handle.getCustomMetadata().containsKey(change)).toList();
    }

    private void changeMetadata(long ledgerId, String key, ReadHandle observer) throws Exception {
        BookKeeper bookKeeper = pulsar.getBookKeeperClient();
        bookKeeper.getLedgerManager().readLedgerMetadata(ledgerId).thenCompose(metadata -> {
            Map<String, byte[]> customMetadata = new HashMap<>(metadata.getValue().getCustomMetadata());
            customMetadata.put(key, new byte[0]);
            return bookKeeper.getLedgerManager().writeLedgerMetadata(ledgerId,
                    LedgerMetadataBuilder.from(metadata.getValue()).withCustomMetadata(customMetadata).build(),
                    metadata.getVersion());
        }).get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> observer.getLedgerMetadata().getCustomMetadata().containsKey(key));
    }
}
