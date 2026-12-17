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
package org.apache.pulsar.broker.service;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Reproduces issue #28219: on a Shared subscription, a chunked message is never delivered when an entry
 * filter returns {@link EntryFilter.FilterResult#RESCHEDULE} for its last chunk.
 * <p>
 * {@code SharedConsumerAssignor.assign} removes the {@code uuidToConsumer} mapping when it assigns the
 * last chunk of a message, and that happens before the entries are filtered. A {@code RESCHEDULE} result
 * puts the position back into the replay queue; the replay read has no uuid mapping for the chunk and
 * {@code chunkId != 0}, so {@code getConsumerForUuid} takes the orphan branch and dispatches the chunk to
 * the round-robin default consumer, which does not hold the earlier chunks. The message is never assembled.
 */
@Test(groups = "broker")
public class ChunkedMessageEntryFilterRescheduleTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration conf = super.getDefaultConf();
        // The test injects a topic-level entry filter on its own topic.
        conf.setAllowOverrideEntryFilters(true);
        // Read a single entry per read, so the chunks of one chunked message are read and assigned
        // one at a time, as in the reproduction steps of issue #28219: the earlier chunks are
        // dispatched before the last one is read.
        conf.setDispatcherMaxReadBatchSize(1);
        return conf;
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 120_000)
    public void testChunkedMessageDeliveredAfterEntryFilterReschedulesLastChunk() throws Exception {
        final String topic = newTopicName();
        final String subName = "shared-sub";

        // Create and load the topic before any consumer subscribes: the dispatcher copies the topic's
        // entry filters when it is created with the first consumer. The admin call owns the bundle and
        // loads the topic, which a direct BrokerService.getTopic call cannot do for an unowned bundle.
        admin.topics().createNonPartitionedTopic(topic);
        final PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topic, false).get().orElseThrow();

        // The filter reschedules the last chunk of a chunked message the first time it is seen, and
        // accepts it on every later read, so the redelivered chunk can be dispatched.
        final RescheduleLastChunkFilter filter = new RescheduleLastChunkFilter();
        final Field entryFiltersField = AbstractTopic.class.getDeclaredField("entryFilters");
        entryFiltersField.setAccessible(true);
        entryFiltersField.set(topicRef, Pair.of("reschedule-last-chunk", List.of(filter)));

        // Two Shared consumers: the message is only lost when the redelivered last chunk can be
        // dispatched to a consumer that does not hold the earlier chunks.
        final List<String> receivedValues = Collections.synchronizedList(new ArrayList<>());
        final MessageListener<String> listener = (consumer, msg) -> {
            receivedValues.add(msg.getValue());
            consumer.acknowledgeAsync(msg);
        };
        @Cleanup final Consumer<String> consumer1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .messageListener(listener)
                .subscribe();
        @Cleanup final Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .messageListener(listener)
                .subscribe();

        // Both consumers must be connected before publishing: with a single consumer the rescheduled
        // chunk would go back to it and the message would be delivered even with the bug.
        Awaitility.await().untilAsserted(() -> assertEquals(getBrokerConsumerCount(topic, subName), 2));

        // One chunked message: 3 KB value, 1 KB chunk limit -> three chunks.
        final String value = "X".repeat(3 * 1024);
        @Cleanup final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .enableChunking(true)
                .chunkMaxMessageSize(1024)
                .create();
        producer.send(value);

        // The message must be delivered once the rescheduled last chunk is redelivered.
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(receivedValues.contains(value),
                        "The chunked message was never delivered after its last chunk was rescheduled"));

        // The trigger happened: the filter rescheduled the last chunk once, and the redelivered last
        // chunk was read again.
        assertEquals(filter.rescheduleCount.get(), 1);
        assertTrue(filter.lastChunkSeenCount.get() >= 2);
    }

    private int getBrokerConsumerCount(String topic, String subName) {
        return pulsar.getBrokerService().getTopicReference(topic)
                .map(t -> t.getSubscription(subName))
                .map(Subscription::getConsumers)
                .map(List::size)
                .orElse(-1);
    }

    /**
     * Reschedules the last chunk of a chunked message the first time the filter sees it, and accepts it
     * on every later read, so the redelivered chunk can be dispatched.
     */
    static class RescheduleLastChunkFilter implements EntryFilter {
        final AtomicInteger lastChunkSeenCount = new AtomicInteger();
        final AtomicInteger rescheduleCount = new AtomicInteger();
        private final AtomicBoolean rescheduled = new AtomicBoolean(false);

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            final MessageMetadata metadata = context.getMsgMetadata();
            if (metadata != null && metadata.hasChunkId() && metadata.hasNumChunksFromMsg()
                    && metadata.getChunkId() == metadata.getNumChunksFromMsg() - 1) {
                lastChunkSeenCount.incrementAndGet();
                if (rescheduled.compareAndSet(false, true)) {
                    rescheduleCount.incrementAndGet();
                    return FilterResult.RESCHEDULE;
                }
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }
}