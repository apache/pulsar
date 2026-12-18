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
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SharedConsumerAssignorTest {

    private final ConsumerSelector roundRobinConsumerSelector = new ConsumerSelector();
    private final List<EntryAndMetadata> entryAndMetadataList = new ArrayList<>();
    private final List<EntryAndMetadata> replayQueue = new ArrayList<>();
    private final Queue<EntryAndMetadata> cleanupQueue = new LinkedBlockingDeque<>();

    private SharedConsumerAssignor assignor;

    @BeforeMethod
    public void prepareData() {
        roundRobinConsumerSelector.clear();
        entryAndMetadataList.clear();
        replayQueue.clear();
        assignor = new SharedConsumerAssignor(roundRobinConsumerSelector, replayQueue::add, null);
        final AtomicLong entryId = new AtomicLong(0L);
        final MockProducer producerA = new MockProducer("A", entryId, entryAndMetadataList);
        final MockProducer producerB = new MockProducer("B", entryId, entryAndMetadataList);
        producerA.sendMessage();
        producerA.sendChunk(0, 3);
        producerA.sendChunk(1, 3);
        producerB.sendMessage();
        producerB.sendChunk(0, 2);
        producerA.sendChunk(2, 3);
        producerB.sendChunk(1, 2);
        // Use the following data for all tests
        // | entry id | uuid | chunk id | number of chunks |
        // | -------- | ---- | -------- | ---------------- |
        // | 0        | A-0  |          |                  |
        // | 1        | A-1  | 0        | 3                |
        // | 2        | A-1  | 1        | 3                |
        // | 3        | B-0  |          |                  |
        // | 4        | B-1  | 0        | 2                |
        // | 5        | A-1  | 2        | 3                |
        // | 6        | B-1  | 1        | 2               |
        // P.S. In the table above, The uuid represents the "<producer-name>-<sequence-id>" for non-chunks
        assertEquals(toString(entryAndMetadataList), Arrays.asList(
                "0:0@A-0", "0:1@A-1-0-3", "0:2@A-1-1-3", "0:3@B-0", "0:4@B-1-0-2", "0:5@A-1-2-3", "0:6@B-1-1-2"));
        entryAndMetadataList.forEach(entry -> assertEquals(entry.getDataBuffer().refCnt(), 1));
        cleanupQueue.addAll(entryAndMetadataList);
    }

    @AfterMethod
    public void releaseEntries() {
        EntryAndMetadata entry;
        while ((entry = cleanupQueue.poll()) != null) {
            entry.release();
        }
    }

    @Test
    public void testSingleConsumerMultiAssign() {
        // Only first 5 entries can be received because the number of permits is 5
        final Consumer consumer = new Consumer("A", 5);
        roundRobinConsumerSelector.addConsumers(consumer);

        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList, 1);
        assertEquals(result.getOrDefault(consumer, Collections.emptyList()), entryAndMetadataList.subList(0, 5));
        // Since two chunked messages (A-1 and B-1) are both not received, these uuids have been cached
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("A-1", "B-1"));
        assertEquals(toString(replayQueue), Arrays.asList("0:5@A-1-2-3", "0:6@B-1-1-2"));

        result = assignor.assign(entryAndMetadataList.subList(5, 6), 1);
        assertEquals(result.getOrDefault(consumer, Collections.emptyList()), entryAndMetadataList.subList(5, 6));
        // A-1 is received so that uuid "A-1" has been removed from the cache
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("B-1"));

        result = assignor.assign(entryAndMetadataList.subList(6, 7), 1);
        assertEquals(result.getOrDefault(consumer, Collections.emptyList()), entryAndMetadataList.subList(6, 7));
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    @Test
    public void testMultiConsumerWithSmallPermits() {
        final Consumer consumerA = new Consumer("A", 3);
        final Consumer consumerB = new Consumer("B", 4);
        roundRobinConsumerSelector.addConsumers(consumerA, consumerB);

        // The original order:
        //   A-0, A-1-0-3, A-1-1-3, B-0, B-1-0-2, A-1-2-3, B-1-1-2
        // First consumerA received 3 entries and the available permits became 0. Then the consumer is switched to
        // consumerB and then B-0 and B-1-0-2 were received by it.
        // When consumerB tried to receive A-1-2-3, since the uuid "A-1" was already assigned to consumerA, consumerB
        // is not able to receive A-1-2-3.
        // However, since consumerA has no more permits, A-1-2-3 cannot be assigned to consumerA as well.
        // Therefore, A-1-2-3 was skipped and added to the replay queue.
        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList, 2);
        assertEquals(toString(result.getOrDefault(consumerA, Collections.emptyList())),
                Arrays.asList("0:0@A-0", "0:1@A-1-0-3", "0:2@A-1-1-3"));
        assertEquals(toString(result.getOrDefault(consumerB, Collections.emptyList())),
                Arrays.asList("0:3@B-0", "0:4@B-1-0-2", "0:6@B-1-1-2"));
        assertEquals(toString(replayQueue), Collections.singletonList("0:5@A-1-2-3"));
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("A-1"));

        roundRobinConsumerSelector.clear();
        roundRobinConsumerSelector.addConsumers(consumerB, consumerA);
        assertSame(roundRobinConsumerSelector.peek(), consumerB);
        final List<EntryAndMetadata> leftEntries = new ArrayList<>(replayQueue);
        replayQueue.clear();
        result = assignor.assign(leftEntries, 2);
        // Since uuid "A-1" is still cached, A-1-2-3 will be dispatched to consumerA even if consumerB is the first
        // consumer returned by roundRobinConsumerSelector.get()
        assertEquals(toString(result.getOrDefault(consumerA, Collections.emptyList())),
                Collections.singletonList("0:5@A-1-2-3"));
        assertNull(result.get(consumerB));
        assertTrue(replayQueue.isEmpty());
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    /**
     * An orphan chunk is a chunk whose uuid is not tracked and whose chunk id is not 0, e.g. entry 5 (A-1-2-3) when
     * the earlier chunks of "A-1" were acknowledged before the mapping existed. That happens after a topic unload, a
     * broker restart, or when the consumer that owned the uuid disconnected.
     * <p>
     * Such an entry can never become assignable, so handing it to the unassigned message processor (the replay queue)
     * stalls the subscription forever: {@code PersistentDispatcherMultipleConsumers#readMoreEntries} drains the replay
     * queue before every normal read, so the dispatcher keeps replaying the same entry, never reads anything new and
     * the mark-delete position never moves. It must be dispatched instead, so that the client can discard and
     * acknowledge the incomplete chunked message.
     */
    @Test
    public void testOrphanChunkIsDispatchedInsteadOfReplayedForever() {
        final Consumer consumer = new Consumer("A", 100);
        roundRobinConsumerSelector.addConsumers(consumer);
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        // The last chunk of "A-1" is read while the uuid was never cached
        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList.subList(5, 6), 1);
        assertEquals(toString(result.getOrDefault(consumer, Collections.emptyList())),
                Collections.singletonList("0:5@A-1-2-3"));
        // The entry must not go back to the replay queue, otherwise the dispatcher can never make progress
        assertTrue(replayQueue.isEmpty());
        // An orphan chunk must not create a mapping either, there is no first chunk to pin to a consumer
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        // The same holds for a middle chunk, not only for the last one
        result = assignor.assign(entryAndMetadataList.subList(2, 3), 1);
        assertEquals(toString(result.getOrDefault(consumer, Collections.emptyList())),
                Collections.singletonList("0:2@A-1-1-3"));
        assertTrue(replayQueue.isEmpty());
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    /**
     * When the consumer that owns a uuid is removed from the dispatcher, the mapping must be dropped. Otherwise the
     * remaining chunks stay pinned to a disconnected consumer that has no available permits, so they are replayed
     * forever and the subscription stalls.
     */
    @Test
    public void testUuidMappingIsRemovedWhenConsumerIsRemoved() {
        final Consumer consumerA = new Consumer("A", 3);
        final Consumer consumerB = new Consumer("B", 100);
        roundRobinConsumerSelector.addConsumers(consumerA);

        // consumerA receives A-0, A-1-0-3 and A-1-1-3, so the uuid "A-1" gets pinned to consumerA
        assignor.assign(entryAndMetadataList.subList(0, 3), 1);
        assertTrue(replayQueue.isEmpty());
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("A-1"));
        assertSame(assignor.getUuidToConsumer().get("A-1"), consumerA);

        // consumerA disconnects while the chunked message "A-1" is still incomplete
        assignor.removeConsumer(consumerA);
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        roundRobinConsumerSelector.clear();
        roundRobinConsumerSelector.addConsumers(consumerB);

        // The last chunk of "A-1" must be dispatched to the remaining consumer instead of getting stuck
        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList.subList(5, 6), 1);
        assertNull(result.get(consumerA));
        assertEquals(toString(result.getOrDefault(consumerB, Collections.emptyList())),
                Collections.singletonList("0:5@A-1-2-3"));
        assertTrue(replayQueue.isEmpty());
    }

    /**
     * The dispatcher takes the entries of a read back when filtering them fails. The assignor dropped the uuid of
     * "A-1" when it assigned its last chunk, so the replayed chunk must be pinned to its consumer again, otherwise the
     * replay read dispatches it as an orphan chunk to whichever consumer is selected.
     */
    @Test
    public void testRestoreUuidMappingOfReplayedLastChunk() {
        final Consumer consumerA = new Consumer("A", 100);
        final Consumer consumerB = new Consumer("B", 100);
        roundRobinConsumerSelector.addConsumers(consumerA, consumerB);

        // consumerA receives the first two chunks of "A-1"
        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList.subList(1, 3), 2);
        assertEquals(toString(result.get(consumerA)), Arrays.asList("0:1@A-1-0-3", "0:2@A-1-1-3"));
        assertSame(assignor.getUuidToConsumer().get("A-1"), consumerA);

        // The last chunk is assigned to consumerA, which drops the mapping, and then it goes back to replay
        result = assignor.assign(entryAndMetadataList.subList(5, 6), 2);
        assertEquals(toString(result.get(consumerA)), Collections.singletonList("0:5@A-1-2-3"));
        assertTrue(assignor.getUuidToConsumer().isEmpty());
        assignor.restoreUuidMapping(consumerA, new ArrayList<>(Arrays.asList(null, result.get(consumerA).get(0))));
        assertSame(assignor.getUuidToConsumer().get("A-1"), consumerA);

        // Entries without a uuid and first chunks create no mapping
        assignor.clear();
        assignor.restoreUuidMapping(consumerA, entryAndMetadataList.subList(0, 2));
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        // The replay read goes to consumerA although consumerB is selected first
        roundRobinConsumerSelector.clear();
        roundRobinConsumerSelector.addConsumers(consumerB, consumerA);
        assignor.restoreUuidMapping(consumerA, entryAndMetadataList.subList(5, 6));
        result = assignor.assign(entryAndMetadataList.subList(5, 6), 2);
        assertEquals(toString(result.get(consumerA)), Collections.singletonList("0:5@A-1-2-3"));
        assertNull(result.get(consumerB));
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    /**
     * A normal read can still be in flight when the consumer that owns a uuid is removed. Its pending chunk 0 then
     * sits in the replay queue while the read returns a later chunk with no mapping. That chunk must go back to the
     * replay queue rather than be dispatched as an orphan, otherwise it reaches a consumer before its chunk 0 and the
     * client discards a message that could have been delivered.
     */
    @Test
    public void testChunkAfterPendingReplayIsReplayedInOrder() {
        final Consumer consumerA = new Consumer("A", 2);
        final Consumer consumerB = new Consumer("B", 100);
        roundRobinConsumerSelector.addConsumers(consumerA);

        // consumerA receives A-0 and A-1-0-3, so the uuid "A-1" gets pinned to consumerA
        assignor.assign(entryAndMetadataList.subList(0, 2), 1);
        assertSame(assignor.getUuidToConsumer().get("A-1"), consumerA);

        // consumerA disconnects, its pending A-1-0-3 is added to the replay queue
        assignor.removeConsumer(consumerA);
        roundRobinConsumerSelector.clear();
        roundRobinConsumerSelector.addConsumers(consumerB);
        final EntryAndMetadata firstChunk = entryAndMetadataList.get(1);

        // The in-flight normal read returns A-1-1-3, which must wait behind its chunk 0 in the replay queue
        Map<Consumer, List<EntryAndMetadata>> result =
                assignor.assign(entryAndMetadataList.subList(2, 3), 1, firstChunk.getPosition());
        assertTrue(result.isEmpty());
        assertEquals(toString(replayQueue), Collections.singletonList("0:2@A-1-1-3"));
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        // The replay read returns both chunks in position order, and they go to the same consumer
        replayQueue.clear();
        result = assignor.assign(entryAndMetadataList.subList(1, 3), 1);
        assertEquals(toString(result.get(consumerB)), Arrays.asList("0:1@A-1-0-3", "0:2@A-1-1-3"));
        assertSame(assignor.getUuidToConsumer().get("A-1"), consumerB);
        assertTrue(replayQueue.isEmpty());

        // An orphan chunk before the first replay position is still dispatched
        assignor.clear();
        result = assignor.assign(entryAndMetadataList.subList(5, 6), 1, entryAndMetadataList.get(6).getPosition());
        assertEquals(toString(result.get(consumerB)), Collections.singletonList("0:5@A-1-2-3"));
        assertTrue(replayQueue.isEmpty());
    }

    /**
     * The uuid mappings must not outlive the consumers of the dispatcher, otherwise they leak for every chunked
     * message whose last chunk is never published.
     */
    @Test
    public void testClearRemovesAllUuidMappings() {
        final Consumer consumer = new Consumer("A", 100);
        roundRobinConsumerSelector.addConsumers(consumer);

        assignor.assign(entryAndMetadataList.subList(0, 5), 1);
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("A-1", "B-1"));

        assignor.clear();
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    @RequiredArgsConstructor
    static class ConsumerSelector implements Supplier<Consumer> {

        private final List<Consumer> consumers = new ArrayList<>();
        private int index = 0;

        public void addConsumers(Consumer... consumers) {
            this.consumers.addAll(Arrays.asList(consumers));
        }

        public void clear() {
            consumers.clear();
            index = 0;
        }

        @Override
        public Consumer get() {
            // a simple round-robin dispatcher
            final Consumer consumer = peek();
            if (consumer == null) {
                return null;
            }
            index++;
            return consumer;
        }

        public Consumer peek() {
            if (consumers.isEmpty()) {
                return null;
            }
            return consumers.get(index % consumers.size());
        }
    }

    private static List<String> toString(final List<EntryAndMetadata> entryAndMetadataList) {
        return entryAndMetadataList.stream().map(EntryAndMetadata::toString).collect(Collectors.toList());
    }

    @RequiredArgsConstructor
    static class MockProducer {
        final String name;
        final AtomicLong entryId;
        final List<EntryAndMetadata> entryAndMetadataList;
        long sequenceId = 0L;

        void sendMessage() {
            entryAndMetadataList.add(createEntryAndMetadata(entryId.getAndIncrement(),
                    createMetadata(name, sequenceId++, null, null)));
        }

        void sendChunk(int chunkId, int numChunks) {
            entryAndMetadataList.add(createEntryAndMetadata(entryId.getAndIncrement(),
                    createMetadata(name, sequenceId, chunkId, numChunks)));
            if (chunkId == numChunks - 1) {
                sequenceId++;
            }
        }
    }

    private static EntryAndMetadata createEntryAndMetadata(final long entryId,
                                                           final MessageMetadata metadata) {
        ByteBuf payload = PulsarByteBufAllocator.DEFAULT.buffer();
        final ByteBuf data = Commands.serializeMetadataAndPayload(
                Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();
        EntryAndMetadata entryAndMetadata = EntryAndMetadata.create(EntryImpl.create(0L, entryId, data));
        data.release();
        return entryAndMetadata;
    }

    private static MessageMetadata createMetadata(final String producerName,
                                                  final long sequenceId,
                                                  final Integer chunkId,
                                                  final Integer numChunks) {
        final MessageMetadata metadata = new MessageMetadata();
        metadata.setProducerName(producerName);
        metadata.setSequenceId(sequenceId);
        metadata.setPublishTime(0L);
        if (chunkId != null && numChunks != null) {
            metadata.setUuid(producerName + "-" + sequenceId);
            metadata.setChunkId(chunkId);
            metadata.setNumChunksFromMsg(numChunks);
        }
        return metadata;
    }

    /**
     * When there are no consumers online, chunk messages will not be directly lost.
     */
    @Test
    public void testChunkMessagesNotBeLostNoConsumer() {
        // 1. No consumer initially
        Map<Consumer, List<EntryAndMetadata>> result = assignor.assign(entryAndMetadataList, 1);
        assertTrue(result.isEmpty());
        assertEquals(replayQueue.size(), entryAndMetadataList.size());
        assertEquals(toString(replayQueue), toString(entryAndMetadataList));

        // 2. Two Consumers come online
        final Consumer consumerA = new Consumer("A", 100);
        final Consumer consumerB = new Consumer("B", 100);
        roundRobinConsumerSelector.addConsumers(consumerA, consumerB);

        // 3. Retry messages from replay queue
        List<EntryAndMetadata> retryList = new ArrayList<>(replayQueue);
        replayQueue.clear();

        // Use a larger batch size to ensure we can process enough messages
        result = assignor.assign(retryList, 10);

        // 4. Verify consumer receives all messages
        int totalReceived = result.values().stream().mapToInt(List::size).sum();
        assertEquals(totalReceived, retryList.size());

        // Verify that chunks are assigned to the same consumer
        List<String> entriesA = toString(result.getOrDefault(consumerA, Collections.emptyList()));
        List<String> entriesB = toString(result.getOrDefault(consumerB, Collections.emptyList()));

        // Check A-1 chunks (0:1, 0:2, 0:5)
        boolean a1InA = entriesA.stream().anyMatch(s -> s.contains("A-1"));
        if (a1InA) {
            assertTrue(entriesA.containsAll(Arrays.asList("0:1@A-1-0-3", "0:2@A-1-1-3", "0:5@A-1-2-3")));
            assertTrue(entriesB.stream().noneMatch(s -> s.contains("A-1")));
        } else {
            assertTrue(entriesB.containsAll(Arrays.asList("0:1@A-1-0-3", "0:2@A-1-1-3", "0:5@A-1-2-3")));
            assertTrue(entriesA.stream().noneMatch(s -> s.contains("A-1")));
        }

        // Check B-1 chunks (0:4, 0:6)
        boolean b1InA = entriesA.stream().anyMatch(s -> s.contains("B-1"));
        if (b1InA) {
            assertTrue(entriesA.containsAll(Arrays.asList("0:4@B-1-0-2", "0:6@B-1-1-2")));
            assertTrue(entriesB.stream().noneMatch(s -> s.contains("B-1")));
        } else {
            assertTrue(entriesB.containsAll(Arrays.asList("0:4@B-1-0-2", "0:6@B-1-1-2")));
            assertTrue(entriesA.stream().noneMatch(s -> s.contains("B-1")));
        }

        // 5. Verify internal state is clean (since all chunks are completed)
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

    @Test
    public void testPinLastChunkRoutesReplayToConsumerHoldingEarlierChunks() {
        final Consumer consumerA = new Consumer("A", 10);
        final Consumer consumerB = new Consumer("B", 10);
        roundRobinConsumerSelector.addConsumers(consumerA, consumerB);

        // Chunks 0 and 1 of A-1 go to consumerA, then the last chunk is assigned and the uuid is removed
        assignor.assign(entryAndMetadataList.subList(1, 3), 2);
        final Consumer holder = assignor.getUuidToConsumer().get("A-1");
        assertSame(holder, consumerA);
        final EntryAndMetadata lastChunk = entryAndMetadataList.get(5);
        assertSame(assignor.assign(Collections.singletonList(lastChunk), 2).keySet().iterator().next(), holder);
        assertTrue(assignor.getUuidToConsumer().isEmpty());

        // The last chunk is not dispatched, e.g. an entry filter rescheduled it. Pin the uuid again, so that the
        // replayed chunk reaches the consumer that holds the earlier chunks even if the round robin is elsewhere.
        assignor.pinLastChunk(lastChunk.getMetadata(), holder);
        assertEquals(assignor.getUuidToConsumer().keySet(), Sets.newHashSet("A-1"));
        roundRobinConsumerSelector.get();
        final Map<Consumer, List<EntryAndMetadata>> result =
                assignor.assign(Collections.singletonList(lastChunk), 2);
        assertEquals(result.keySet(), Collections.singleton(holder));
        assertTrue(assignor.getUuidToConsumer().isEmpty());
        assertTrue(replayQueue.isEmpty());
    }

    @Test
    public void testPinLastChunkIgnoresOtherEntries() {
        final Consumer consumer = new Consumer("A", 10);
        roundRobinConsumerSelector.addConsumers(consumer);

        // Not a chunk, the first chunk and a chunk that is not the last one
        assignor.pinLastChunk(entryAndMetadataList.get(0).getMetadata(), consumer);
        assignor.pinLastChunk(entryAndMetadataList.get(1).getMetadata(), consumer);
        assignor.pinLastChunk(entryAndMetadataList.get(2).getMetadata(), consumer);
        assertTrue(assignor.getUuidToConsumer().isEmpty());
    }

}
