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

import static org.apache.commons.lang3.reflect.FieldUtils.writeField;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies that the Shared subscription dispatcher recovers when an entry filter throws while filtering a read
 * (https://github.com/apache/pulsar/issues/27218): the entries of the interrupted read must be replayed and the
 * dispatcher must keep dispatching further messages.
 */
@Slf4j
@Test(groups = "broker")
public class PersistentDispatcherFilterExceptionRecoveryTest extends BrokerTestBase {

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        baseSetup();
    }

    @AfterMethod
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    static class ThrowOnceEntryFilter implements EntryFilter {
        private final AtomicBoolean thrown = new AtomicBoolean();

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            if (context.getMsgMetadata() == null) {
                return FilterResult.ACCEPT;
            }
            for (KeyValue property : context.getMsgMetadata().getPropertiesList()) {
                if (!"filter".equals(property.getKey())) {
                    continue;
                }
                if ("reject".equals(property.getValue())) {
                    return FilterResult.REJECT;
                }
                if ("throw-once".equals(property.getValue()) && thrown.compareAndSet(false, true)) {
                    throw new IllegalStateException("simulated entry filter failure");
                }
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }

    /** Throws once, on the last chunk of a chunked message. */
    static class ThrowOnLastChunkEntryFilter implements EntryFilter {
        private final AtomicBoolean thrown = new AtomicBoolean();

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            MessageMetadata metadata = context.getMsgMetadata();
            if (metadata != null && metadata.hasChunkId() && metadata.getChunkId() == metadata.getNumChunksFromMsg() - 1
                    && thrown.compareAndSet(false, true)) {
                throw new IllegalStateException("simulated entry filter failure");
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }

    /**
     * Blocks the first read for a while, so that the entries published meanwhile come in one read, and throws once on
     * the first entry of the next read.
     */
    static class BlockFirstReadThenThrowEntryFilter implements EntryFilter {
        private final AtomicInteger calls = new AtomicInteger();

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            int call = calls.getAndIncrement();
            if (call == 0) {
                try {
                    Thread.sleep(2500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            } else if (call == 1) {
                throw new IllegalStateException("simulated entry filter failure");
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }

    /**
     * Throws once on the first entry of the last read, which holds the last chunk of a chunked message and a plain
     * message, if the consumer that is filtered first is not the one that owns the chunked message. The consumer
     * of the last chunk is then not reached yet when the filter fails.
     */
    static class ThrowBeforeOwnerOfChunkedMessageEntryFilter implements EntryFilter {
        private final Runnable onFirstChunk;
        private final AtomicBoolean firstEntryOfLastRead = new AtomicBoolean();
        final AtomicBoolean thrown = new AtomicBoolean();
        private volatile org.apache.pulsar.broker.service.Consumer owner;
        private volatile boolean afterFirstChunk;

        ThrowBeforeOwnerOfChunkedMessageEntryFilter(Runnable onFirstChunk) {
            this.onFirstChunk = onFirstChunk;
        }

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            MessageMetadata metadata = context.getMsgMetadata();
            if (metadata != null && metadata.hasChunkId() && metadata.getChunkId() == 0) {
                owner = context.getConsumer();
                afterFirstChunk = true;
                onFirstChunk.run();
            } else if (afterFirstChunk && (metadata == null || !metadata.hasChunkId() || metadata.getChunkId() > 1)
                    && firstEntryOfLastRead.compareAndSet(false, true) && context.getConsumer() != owner) {
                thrown.set(true);
                throw new IllegalStateException("simulated entry filter failure");
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }

    /**
     * Mirrors the reproduction from the issue: a filter rejects one entry of the read and throws on a later entry.
     * The subscription must still receive the remaining entries of that read and everything published afterwards.
     */
    @Test(timeOut = 60000)
    public void recoveredDispatchAfterEntryFilterException() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        try (org.apache.pulsar.client.api.Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create()) {
            producer.newMessage().value("m1").send();
            producer.newMessage().value("m2").send();
            producer.newMessage().value("m3").property("filter", "reject").send();
            producer.newMessage().value("m4").send();
            producer.newMessage().value("m5").property("filter", "throw-once").send();
            producer.newMessage().value("m6").send();
            producer.newMessage().value("m7").send();
            producer.newMessage().value("m8").send();

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", org.apache.commons.lang3.tuple.Pair.of(null,
                    List.of(new ThrowOnceEntryFilter())), true);

            List<String> received = new ArrayList<>();
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    })
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(received,
                                List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", "m9")));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }

    @DataProvider(name = "singleActiveConsumerSubscriptionTypes")
    public Object[][] singleActiveConsumerSubscriptionTypes() {
        return new Object[][] {{SubscriptionType.Exclusive, false}, {SubscriptionType.Failover, false},
                {SubscriptionType.Exclusive, true}, {SubscriptionType.Failover, true}};
    }

    /**
     * The same reproduction on the Exclusive and Failover subscriptions
     * (https://github.com/apache/pulsar/issues/28165): the SingleActiveConsumer dispatch path
     * has no recovery for an entry filter exception, so the entries of the
     * interrupted read are never dispatched and no further read is scheduled. The subscription must still receive
     * the remaining entries of that read and everything published afterwards.
     */
    @Test(timeOut = 60000, dataProvider = "singleActiveConsumerSubscriptionTypes")
    public void recoveredDispatchAfterEntryFilterExceptionSingleActiveConsumer(
            SubscriptionType subscriptionType, boolean readCompacted) throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        // the read after the failed filtering waits for the read failure backoff
        conf.setDispatcherReadFailureBackoffInitialTimeInMs(10);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        try (org.apache.pulsar.client.api.Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create()) {
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            producer.newMessage().key("k1").value("m1").send();
            producer.newMessage().key("k2").value("m2").send();
            producer.newMessage().key("k3").value("m3").property("filter", "reject").send();
            producer.newMessage().key("k4").value("m4").send();
            producer.newMessage().key("k5").value("m5").property("filter", "throw-once").send();
            if (readCompacted) {
                // Only the compacted ledger can serve the failed read once the original ledger is trimmed.
                topicRef.getTopicCompactionService().compact().get(20, TimeUnit.SECONDS);
                var ledger = topicRef.getManagedLedger();
                long originalLedgerId = ledger.getFirstPosition().getLedgerId();
                ledger.getConfig().setMaxEntriesPerLedger(5);
                ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);
                ledger.rollCurrentLedgerIfFull();
                Awaitility.await().until(() -> {
                    admin.topics().trimTopic(topic);
                    return !ledger.getLedgersInfo().containsKey(originalLedgerId);
                });
            }
            producer.newMessage().value("m6").send();
            producer.newMessage().value("m7").send();
            producer.newMessage().value("m8").send();

            ThrowOnceEntryFilter filter = new ThrowOnceEntryFilter();
            writeField(topicRef, "entryFilters", Pair.of(null, List.of(filter)), true);

            List<String> received = new ArrayList<>();
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(subscriptionType)
                    .readCompacted(readCompacted)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    })
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                Awaitility.await().until(filter.thrown::get);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(received,
                                List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", "m9")));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }

    /**
     * The same recovery as {@link #recoveredDispatchAfterEntryFilterException}, but the read contains a
     * chunked message, so it is dispatched through sendChunkedMessagesToConsumers
     * (https://github.com/apache/pulsar/issues/28165): an exception from the entry filter there must
     * not stop the subscription from delivering the rest of the read and further messages.
     */
    @Test(timeOut = 60000)
    public void recoveredDispatchAfterEntryFilterExceptionOnChunkedRead() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        // Larger than chunkMaxMessageSize, so it is published as several chunk entries
        String chunkedValue = "X".repeat(4 * 1024);

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(1024)
                .topic(topic).create()) {
            producer.newMessage().value("m1").send();
            producer.newMessage().value("m2").send();
            producer.newMessage().value("m3").property("filter", "reject").send();
            producer.newMessage().value("m4").send();
            producer.newMessage().value("m5").property("filter", "throw-once").send();
            producer.newMessage().value("m6").send();
            producer.newMessage().value("m7").send();
            producer.newMessage().value("m8").send();
            // The chunk entries are in the same read as m1..m8, which routes the whole read through
            // sendChunkedMessagesToConsumers
            producer.newMessage().value(chunkedValue).send();

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", Pair.of(null,
                    List.of(new ThrowOnceEntryFilter())), true);

            List<String> received = new ArrayList<>();
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    })
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                List<String> expected = List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", chunkedValue, "m9");
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(received, expected));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }

    /**
     * The last chunk of a chunked message is read on its own and the filter fails on it, after the earlier chunks
     * were dispatched to one consumer. The replayed chunk must go to the same consumer, otherwise it is dispatched as
     * an orphan chunk to the other one and the message is lost.
     */
    @Test(timeOut = 90000)
    public void recoveredChunkedMessageAfterEntryFilterExceptionOnLastChunk() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        conf.setDispatcherMaxReadBatchSize(1);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        String chunkedValue = "X".repeat(3 * 1024);

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(1024)
                .topic(topic).create()) {
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", Pair.of(null,
                    List.of(new ThrowOnLastChunkEntryFilter())), true);

            List<String> received = new CopyOnWriteArrayList<>();
            ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    });
            try (Consumer<String> consumer1 = consumerBuilder.subscribe();
                 Consumer<String> consumer2 = consumerBuilder.subscribe()) {
                producer.newMessage().value(chunkedValue).send();

                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(received, List.of(chunkedValue)));
            }
        }
    }

    /**
     * A read is split across two consumers because it exceeds the permits of the first one, and the filter fails
     * while filtering the entries of the first consumer. The entries assigned to the second consumer, that was not
     * reached yet, must be replayed as well.
     */
    @Test(timeOut = 90000)
    public void recoveredEntriesOfLaterConsumersAfterEntryFilterExceptionOnChunkedRead() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        String chunkedValue = "X".repeat(4 * 1024);

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(1024)
                .topic(topic).create()) {
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", Pair.of(null,
                    List.of(new BlockFirstReadThenThrowEntryFilter())), true);

            List<String> received = new CopyOnWriteArrayList<>();
            ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .receiverQueueSize(5)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    });
            try (Consumer<String> consumer1 = consumerBuilder.subscribe();
                 Consumer<String> consumer2 = consumerBuilder.subscribe()) {
                // The first read blocks in the filter while the other messages are published, so that they all
                // come in the second read, which contains a chunked message and needs both consumers
                List<String> expected = new ArrayList<>();
                List<CompletableFuture<?>> sends = new ArrayList<>();
                sends.add(producer.newMessage().value("m0").sendAsync());
                expected.add("m0");
                Thread.sleep(500);
                for (int i = 1; i <= 8; i++) {
                    sends.add(producer.newMessage().value("m" + i).sendAsync());
                    expected.add("m" + i);
                }
                sends.add(producer.newMessage().value(chunkedValue).sendAsync());
                expected.add(chunkedValue);
                FutureUtil.waitForAll(sends).get(30, TimeUnit.SECONDS);

                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(new HashSet<>(received), new HashSet<>(expected)));
            }
        }
    }

    /**
     * The last chunk of a chunked message is read together with a plain message, and the filter fails on the entry of
     * a consumer that is not the owner of the chunked message, before the owner's group of the read is reached. The
     * replayed last chunk must still go to the owner, which holds the earlier chunks.
     * The order of the consumer groups within a read is not defined, so the scenario is repeated until the
     * filter failed before the owner was reached.
     */
    @Test(timeOut = 240000)
    public void recoveredChunkedMessageOfConsumerNotReachedAfterEntryFilterException() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        boolean failedBeforeOwner = false;
        for (int i = 0; i < 20 && !failedBeforeOwner; i++) {
            failedBeforeOwner = runLastChunkWithPlainMessageScenario();
        }
        assertTrue(failedBeforeOwner, "the filter never failed before the owner of the chunked message was reached");
    }

    /**
     * Publishes a chunked message of three chunks and a plain message, then lets four consumers read them with a read
     * batch size of one, which is raised while the first chunk is filtered. The reads are then [chunk 0], [chunk 1]
     * and [chunk 2, plain message]: with the round robin of the default consumer, the chunks go to the first consumer
     * and the plain message to the third one.
     *
     * @return whether the filter failed on the first entry of the last read and that entry was not the owner's
     */
    private boolean runLastChunkWithPlainMessageScenario() throws Exception {
        conf.setDispatcherMaxReadBatchSize(1);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String chunkedValue = "X".repeat(3 * 1024);
        // The read batch size grows after a read completes, so the read after the one of chunk 1 holds two entries
        ThrowBeforeOwnerOfChunkedMessageEntryFilter filter = new ThrowBeforeOwnerOfChunkedMessageEntryFilter(
                () -> conf.setDispatcherMaxReadBatchSize(2));
        List<String> received = new CopyOnWriteArrayList<>();
        ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .startPaused(true)
                .messageListener((c, msg) -> {
                    received.add(msg.getValue());
                    try {
                        c.acknowledge(msg);
                    } catch (PulsarClientException e) {
                        log.warn("Failed to acknowledge message in test", e);
                    }
                });
        List<Consumer<String>> consumers = new ArrayList<>();
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(1024)
                .topic(topic).create()) {
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", Pair.of(null, List.of(filter)), true);
            // The consumers do not request messages yet, so the dispatcher does not read
            for (int c = 0; c < 4; c++) {
                consumers.add(consumerBuilder.subscribe());
            }
            PersistentDispatcherMultipleConsumers dispatcher = (PersistentDispatcherMultipleConsumers)
                    topicRef.getSubscription("sub").getDispatcher();
            // Keep the dispatcher from reading until the consumers have all requested messages and all the entries
            // are written, so that the reads have the shape described above
            dispatcher.havePendingRead = true;
            producer.newMessage().value(chunkedValue).send();
            producer.newMessage().value("plain").send();
            for (Consumer<String> consumer : consumers) {
                consumer.resume();
            }
            Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(
                    dispatcher.getConsumers().stream().allMatch(c -> c.getAvailablePermits() > 0)));
            dispatcher.havePendingRead = false;
            dispatcher.readMoreEntries();

            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(new HashSet<>(received), Set.of(chunkedValue, "plain")));
            return filter.thrown.get();
        } finally {
            for (Consumer<String> consumer : consumers) {
                consumer.close();
            }
        }
    }
}
