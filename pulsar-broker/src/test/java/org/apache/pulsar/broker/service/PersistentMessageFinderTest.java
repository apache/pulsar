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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.MediaType;
import java.lang.reflect.Field;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LastConfirmedAndEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentMessageExpiryMonitor;
import org.apache.pulsar.broker.service.persistent.PersistentMessageFinder;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.FindReason;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ResetCursorData;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataUtils;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

@Test(groups = "broker")
@CustomLog
public class PersistentMessageFinderTest extends MockedBookKeeperTestCase {

    public static byte[] createMessageWrittenToLedger(String msg) {
        return createMessageWrittenToLedger(msg, System.currentTimeMillis());
    }
    public static byte[] createMessageWrittenToLedger(String msg, long messageTimestamp) {
        MessageMetadata messageMetadata = new MessageMetadata()
                    .setPublishTime(messageTimestamp)
                    .setProducerName("createMessageWrittenToLedger")
                    .setSequenceId(1);
        ByteBuf data = UnpooledByteBufAllocator.DEFAULT.heapBuffer().writeBytes(msg.getBytes());

        int msgMetadataSize = messageMetadata.getSerializedSize();
        int payloadSize = data.readableBytes();
        int totalSize = 4 + msgMetadataSize + payloadSize;

        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.heapBuffer(totalSize, totalSize);
        headers.writeInt(msgMetadataSize);
        messageMetadata.writeTo(headers);
        ByteBuf headersAndPayload = ByteBufPair.coalesce(ByteBufPair.get(headers, data));
        byte[] byteMessage = new byte[headersAndPayload.readableBytes()];
        headersAndPayload.readBytes(byteMessage);
        headersAndPayload.release();
        return byteMessage;
    }

    public static ByteBuf createMessageByteBufWrittenToLedger(String msg) throws Exception {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("createMessageWrittenToLedger")
                .setSequenceId(1);
        ByteBuf data = UnpooledByteBufAllocator.DEFAULT.heapBuffer().writeBytes(msg.getBytes());

        int msgMetadataSize = messageMetadata.getSerializedSize();
        int payloadSize = data.readableBytes();
        int totalSize = 4 + msgMetadataSize + payloadSize;

        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.heapBuffer(totalSize, totalSize);
        headers.writeInt(msgMetadataSize);
        messageMetadata.writeTo(headers);
        return ByteBufPair.coalesce(ByteBufPair.get(headers, data));
    }

    public static byte[] appendBrokerTimestamp(ByteBuf headerAndPayloads) throws Exception {
        ByteBuf msgWithEntryMeta =
                Commands.addBrokerEntryMetadata(headerAndPayloads, getBrokerEntryMetadataInterceptors(), 1);
        byte[] byteMessage = new byte[msgWithEntryMeta.readableBytes()];
        msgWithEntryMeta.readBytes(byteMessage);
        msgWithEntryMeta.release();
        return byteMessage;
    }

    static class Result {
        ManagedLedgerException exception = null;
        Position position = null;

        void reset() {
            this.exception = null;
            this.position = null;
        }
    }

    CompletableFuture<Void> findMessage(final Result result, final ManagedCursor c1, final long timestamp) {
        return findMessage(result, c1, timestamp, 0);
    }

    CompletableFuture<Void> findMessage(final Result result, final ManagedCursor c1, final long timestamp,
                                        int ledgerCloseTimestampMaxClockSkewMillis) {
        PersistentMessageFinder messageFinder =
                new PersistentMessageFinder("topicname", c1, ledgerCloseTimestampMaxClockSkewMillis);

        final CompletableFuture<Void> future = new CompletableFuture<>();
        messageFinder.findMessages(timestamp, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                result.position = position;
                future.complete(null);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                    Object ctx) {
                result.exception = exception;
                future.completeExceptionally(exception);
            }
        });
        return future;
    }

    @Test
    void testPersistentMessageFinder() throws Exception {
        final String ledgerAndCursorName = "testPersistentMessageFinder";
        int entriesPerLedger = 2;
        long beginTimestamp = System.currentTimeMillis();

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        ManagedLedger ledger = factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        ledger.addEntry(createMessageWrittenToLedger("retained1"));
        // space apart message publish times
        Thread.sleep(100);
        ledger.addEntry(createMessageWrittenToLedger("retained2"));
        Thread.sleep(100);
        Position newPosition = ledger.addEntry(createMessageWrittenToLedger("retained3"));
        Thread.sleep(100);
        long timestamp = System.currentTimeMillis();
        Thread.sleep(10);

        ledger.addEntry(createMessageWrittenToLedger("afterresetposition"));

        Position lastPosition = ledger.addEntry(createMessageWrittenToLedger("not-read"));
        List<Entry> entries = c1.readEntries(3);
        c1.markDelete(entries.get(2).getPosition());
        c1.close();
        ledger.close();
        entries.forEach(Entry::release);
        // give timed ledger trimming a chance to run
        Thread.sleep(1000);

        ledger = factory.open(ledgerAndCursorName, config);
        c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        long endTimestamp = System.currentTimeMillis();

        Result result = new Result();

        CompletableFuture<Void> future = findMessage(result, c1, timestamp);
        future.get();
        assertNull(result.exception);
        assertNotNull(result.position);
        assertEquals(result.position, newPosition);

        result.reset();
        future = findMessage(result, c1, beginTimestamp);
        future.get();
        assertNull(result.exception);
        assertNull(result.position);

        result.reset();
        future = findMessage(result, c1, endTimestamp);
        future.get();
        assertNull(result.exception);
        assertNotEquals(result.position, null);
        assertEquals(result.position, lastPosition);

        PersistentMessageFinder messageFinder = new PersistentMessageFinder("topicname", c1, 0);
        final AtomicBoolean ex = new AtomicBoolean(false);
        messageFinder.findEntryFailed(new ManagedLedgerException("failed"), Optional.empty(),
                new AsyncCallbacks.FindEntryCallback() {
                    @Override
                    public void findEntryComplete(Position position, Object ctx) {
                    }

                    @Override
                    public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                            Object ctx) {
                        ex.set(true);
                    }
                });
        assertTrue(ex.get());

        PersistentTopic mock = mockPersistentTopic("topicname");

        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        monitor.findEntryFailed(new ManagedLedgerException.ConcurrentFindCursorPositionException("failed"),
                Optional.empty(), null);
        Field field = monitor.getClass().getDeclaredField("expirationCheckInProgress");
        field.setAccessible(true);
        assertEquals(0, field.get(monitor));

        result.reset();
        c1.close();
        ledger.close();
        factory.shutdown();
    }

    @Test
    void testPersistentMessageFinderWhenLastMessageDelete() throws Exception {
        final String ledgerAndCursorName = "testPersistentMessageFinderWhenLastMessageDelete";

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(1, TimeUnit.HOURS);
        ManagedLedger ledger = factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        ledger.addEntry(createMessageWrittenToLedger("msg1"));
        ledger.addEntry(createMessageWrittenToLedger("msg2"));
        ledger.addEntry(createMessageWrittenToLedger("msg3"));
        Position lastPosition = ledger.addEntry(createMessageWrittenToLedger("last-message"));

        long endTimestamp = System.currentTimeMillis() + 1000;

        Result result = new Result();
        // delete last position message
        cursor.delete(lastPosition);
        CompletableFuture<Void> future = findMessage(result, cursor, endTimestamp);
        future.get();
        assertNull(result.exception);
        assertNotEquals(result.position, null);
        assertEquals(result.position, lastPosition);

        result.reset();
        cursor.close();
        ledger.close();
        factory.shutdown();
    }

    @Test
    void testPositionExpiryAtLedgerGapWithAcknowledgedTail() throws Exception {
        var config = new ManagedLedgerConfig().setMaxEntriesPerLedger(3).setThrottleMarkDelete(0);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        @Cleanup ManagedLedger ledger = factory.open("position-expiry-tail", config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("reader");
        var log = new ArrayList<Position>();
        for (int id = 1; id <= 6; id++) {
            log.add(ledger.addEntry(createMessageWrittenToLedger("m" + id, id * 100L)));
        }
        cursor.markDelete(log.getFirst());
        cursor.delete(log.getLast());
        PersistentTopic topic = mockPersistentTopic("position-expiry-tail");
        when(topic.getLastPosition()).thenReturn(log.getLast());
        var boundary = new CompletableFuture<Position>();
        var monitor = new PersistentMessageExpiryMonitor(topic, cursor.getName(), cursor, null) {
            @Override
            protected void beforeCursorMarkDelete(Position position) {
                boundary.complete(position);
            }
        };
        // One past the closed segment is not an entry. The fallback must find the preceding position.
        assertThat(log.get(2).getLedgerId()).isNotEqualTo(log.get(3).getLedgerId());
        assertThat(monitor.expireMessages(log.get(2).getNext())).isTrue();
        assertThat(boundary.get(5, TimeUnit.SECONDS)).isEqualTo(log.get(2));
        Awaitility.await().untilAsserted(() -> assertThat(monitor.getTotalMessageExpired()).isEqualTo(2));
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(2);
        assertThat(cursor.getNumberOfEntriesInBacklog(false)).isEqualTo(2);
        List<Entry> remaining = cursor.readEntries(3);
        try {
            assertThat(remaining).extracting(Entry::getPosition).containsExactly(log.get(3), log.get(4));
        } finally {
            remaining.forEach(Entry::release);
        }
    }

    @Test
    void testPersistentMessageFinderMetricsWhenFound() throws Exception {
        String name = "testPersistentMessageFinderMetricsWhenFound";
        ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open(name, config);
        // A durable cursor keeps the ledgers from being trimmed in the background
        ManagedCursor cursor = ledger.openCursor(name);
        List<Position> positions = new ArrayList<>();
        List<Long> timestampsAfterEntries = addEntriesSpacedInTime(ledger, 5, positions);
        // Read the entries from the ledgers rather than from the broker entry cache
        ledger.close();
        ledger = factory.open(name, config);
        cursor = ledger.openCursor(name);

        @Cleanup
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        @Cleanup
        SdkMeterProvider meterProvider = SdkMeterProvider.builder().registerMetricReader(reader).build();
        OpenTelemetryMessageFinderStats stats = new OpenTelemetryMessageFinderStats(meterProvider.get("test"));
        AtomicLong entriesRead = new AtomicLong();
        AtomicLong bytesRead = new AtomicLong();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            for (LedgerEntry entry : entries) {
                entriesRead.incrementAndGet();
                bytesRead.addAndGet(entry.getLength());
            }
            return CompletableFuture.completedFuture(entries);
        });
        try {
            assertThat(findPosition(cursor, timestampsAfterEntries.get(2), stats, FindReason.SEEK).get())
                    .as("last entry published before the timestamp").isEqualTo(positions.get(2));
        } finally {
            bkc.setReadHandleInterceptor(null);
        }

        var metrics = reader.collectAllMetrics();
        BrokerOpenTelemetryTestUtil.assertMetricHistogramValue(metrics,
                OpenTelemetryMessageFinderStats.FIND_DURATION_METRIC_NAME,
                findAttributes("seek", OpenTelemetryMessageFinderStats.FIND_RESULT, "found"),
                count -> assertThat(count).as("number of finds").isEqualTo(1L),
                sum -> assertThat(sum).as("total find duration").isNotNegative());
        Attributes bookkeeper = findAttributes("seek", OpenTelemetryMessageFinderStats.ENTRY_STORAGE, "bookkeeper");
        assertThat(entriesRead.get()).as("entries read from BookKeeper").isPositive();
        BrokerOpenTelemetryTestUtil.assertMetricLongSumValue(metrics,
                OpenTelemetryMessageFinderStats.FIND_ENTRY_READ_COUNT_METRIC_NAME, bookkeeper,
                value -> assertThat(value).as("entries read by the find").isEqualTo(entriesRead.get()));
        BrokerOpenTelemetryTestUtil.assertMetricLongSumValue(metrics,
                OpenTelemetryMessageFinderStats.FIND_ENTRY_READ_SIZE_METRIC_NAME, bookkeeper,
                value -> assertThat(value).as("bytes read by the find").isEqualTo(bytesRead.get()));

        cursor.close();
        ledger.close();
    }

    @Test
    void testFindMessagesAfterPositionDoesNotReadEarlierEntries() throws Exception {
        String name = "testFindMessagesAfterPositionDoesNotReadEarlierEntries";
        ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open(name, config);
        // A durable cursor keeps the ledgers from being trimmed in the background
        ManagedCursor cursor = ledger.openCursor(name);
        List<Position> positions = new ArrayList<>();
        List<Long> timestampsAfterEntries = addEntriesSpacedInTime(ledger, 5, positions);
        // Read the entries from the ledgers rather than from the broker entry cache
        ledger.close();
        ledger = factory.open(name, config);
        cursor = ledger.openCursor(name);

        List<Position> readPositions = new CopyOnWriteArrayList<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            for (long entryId = firstEntry; entryId <= lastEntry; entryId++) {
                readPositions.add(PositionFactory.create(ledgerId, entryId));
            }
            return CompletableFuture.completedFuture(entries);
        });
        // A negative clock skew disables the search range from the ledger close times, so that only the position
        // limits the entries that the find reads
        int noSearchRange = -1;
        try {
            Position searchAfter = positions.get(2);
            assertThat(findPositionAfter(cursor, timestampsAfterEntries.get(4), searchAfter, noSearchRange).get())
                    .as("last entry published before the timestamp").isEqualTo(positions.get(4));
            assertThat(readPositions).as("entries read when an entry after the position matches")
                    .isNotEmpty().allSatisfy(read -> assertThat(read).isGreaterThan(searchAfter));

            readPositions.clear();
            assertThat(findPositionAfter(cursor, timestampsAfterEntries.get(1), searchAfter, noSearchRange).get())
                    .as("only entries up to the position were published before the timestamp").isNull();
            assertThat(readPositions).as("entries read when no entry after the position matches")
                    .allSatisfy(read -> assertThat(read).isGreaterThan(searchAfter));

            readPositions.clear();
            assertThat(findPositionAfter(cursor, timestampsAfterEntries.get(4), positions.get(4), noSearchRange).get())
                    .as("no entry after the last entry").isNull();
            assertThat(readPositions).as("entries read when the position is the last entry").isEmpty();

            // With a clock skew of 0, the search range ends at the second ledger, which closed after the timestamp
            readPositions.clear();
            assertThat(findPositionAfter(cursor, timestampsAfterEntries.get(1), positions.get(3), 0).get())
                    .as("the search range ends at the position").isNull();
            assertThat(readPositions).as("entries read when the search range ends at the position").isEmpty();
        } finally {
            bkc.setReadHandleInterceptor(null);
        }

        cursor.close();
        ledger.close();
    }

    @Test
    void testPersistentMessageFinderMetricsWhenNotFoundForExpiry() throws Exception {
        String name = "testPersistentMessageFinderMetricsWhenNotFoundForExpiry";
        ManagedLedger ledger = factory.open(name, new ManagedLedgerConfig());
        ManagedCursor cursor = ledger.openCursor(name);
        long timestampBeforeEntries = System.currentTimeMillis() - 1;
        addEntriesSpacedInTime(ledger, 3, new ArrayList<>());

        @Cleanup
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        @Cleanup
        SdkMeterProvider meterProvider = SdkMeterProvider.builder().registerMetricReader(reader).build();
        OpenTelemetryMessageFinderStats stats = new OpenTelemetryMessageFinderStats(meterProvider.get("test"));
        assertThat(findPosition(cursor, timestampBeforeEntries, stats, FindReason.EXPIRY).get())
                .as("no entry published before the timestamp").isNull();

        var metrics = reader.collectAllMetrics();
        BrokerOpenTelemetryTestUtil.assertMetricHistogramValue(metrics,
                OpenTelemetryMessageFinderStats.FIND_DURATION_METRIC_NAME,
                findAttributes("expiry", OpenTelemetryMessageFinderStats.FIND_RESULT, "not_found"),
                count -> assertThat(count).as("number of finds").isEqualTo(1L),
                sum -> assertThat(sum).as("total find duration").isNotNegative());
        BrokerOpenTelemetryTestUtil.assertMetricLongSumValue(metrics,
                OpenTelemetryMessageFinderStats.FIND_ENTRY_READ_COUNT_METRIC_NAME,
                findAttributes("expiry", OpenTelemetryMessageFinderStats.ENTRY_STORAGE, "bookkeeper"),
                value -> assertThat(value).as("entries read by the find").isPositive());

        cursor.close();
        ledger.close();
    }

    @Test
    void testPersistentMessageFinderMetricsWhenReadFails() throws Exception {
        String name = "testPersistentMessageFinderMetricsWhenReadFails";
        ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open(name, config);
        // A durable cursor keeps the ledgers from being trimmed in the background
        ManagedCursor cursor = ledger.openCursor(name);
        List<Long> timestampsAfterEntries = addEntriesSpacedInTime(ledger, 5, new ArrayList<>());
        // Read the entries from the ledgers rather than from the broker entry cache
        ledger.close();
        ledger = factory.open(name, config);
        cursor = ledger.openCursor(name);

        @Cleanup
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        @Cleanup
        SdkMeterProvider meterProvider = SdkMeterProvider.builder().registerMetricReader(reader).build();
        OpenTelemetryMessageFinderStats stats = new OpenTelemetryMessageFinderStats(meterProvider.get("test"));
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            entries.close();
            return CompletableFuture.failedFuture(new BKException.BKReadException());
        });
        try {
            CompletableFuture<Position> future =
                    findPosition(cursor, timestampsAfterEntries.get(2), stats, FindReason.SEEK);
            assertThatThrownBy(future::get).as("find with failing reads").isInstanceOf(ExecutionException.class);
        } finally {
            bkc.setReadHandleInterceptor(null);
        }

        BrokerOpenTelemetryTestUtil.assertMetricHistogramValue(reader.collectAllMetrics(),
                OpenTelemetryMessageFinderStats.FIND_DURATION_METRIC_NAME,
                findAttributes("seek", OpenTelemetryMessageFinderStats.FIND_RESULT, "failure"),
                count -> assertThat(count).as("number of finds").isEqualTo(1L),
                sum -> assertThat(sum).as("total find duration").isNotNegative());

        cursor.close();
        ledger.close();
    }

    @Test
    void testPersistentMessageFinderMetricsWhenOffloaded() throws Exception {
        String name = "testPersistentMessageFinderMetricsWhenOffloaded";
        ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(2);
        config.setLedgerOffloader(new BookKeeperBackedLedgerOffloader(config));
        ManagedLedger ledger = factory.open(name, config);
        // A durable cursor keeps the ledgers from being trimmed in the background
        ManagedCursor cursor = ledger.openCursor(name);
        List<Position> positions = new ArrayList<>();
        List<Long> timestampsAfterEntries = addEntriesSpacedInTime(ledger, 5, positions);
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        // Open the read handles of the offloaded ledgers from the offloader
        ledger.close();
        ledger = factory.open(name, config);
        cursor = ledger.openCursor(name);

        @Cleanup
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        @Cleanup
        SdkMeterProvider meterProvider = SdkMeterProvider.builder().registerMetricReader(reader).build();
        OpenTelemetryMessageFinderStats stats = new OpenTelemetryMessageFinderStats(meterProvider.get("test"));
        assertThat(findPosition(cursor, timestampsAfterEntries.get(2), stats, FindReason.SEEK).get())
                .as("last entry published before the timestamp").isEqualTo(positions.get(2));

        BrokerOpenTelemetryTestUtil.assertMetricLongSumValue(reader.collectAllMetrics(),
                OpenTelemetryMessageFinderStats.FIND_ENTRY_READ_COUNT_METRIC_NAME,
                findAttributes("seek", OpenTelemetryMessageFinderStats.ENTRY_STORAGE, "offloaded"),
                value -> assertThat(value).as("entries read from offloaded ledgers").isPositive());

        cursor.close();
        ledger.close();
    }

    /**
     * Adds entries published about 10 ms apart and returns, for each entry, a timestamp between its publish time and
     * the publish time of the next entry.
     */
    private static List<Long> addEntriesSpacedInTime(ManagedLedger ledger, int numEntries, List<Position> positions)
            throws Exception {
        List<Long> timestampsAfterEntries = new ArrayList<>();
        for (int i = 0; i < numEntries; i++) {
            positions.add(ledger.addEntry(createMessageWrittenToLedger("message" + i)));
            Thread.sleep(10);
            timestampsAfterEntries.add(System.currentTimeMillis());
            Thread.sleep(10);
        }
        return timestampsAfterEntries;
    }

    private static CompletableFuture<Position> findPosition(ManagedCursor cursor, long timestamp,
                                                            OpenTelemetryMessageFinderStats stats,
                                                            FindReason reason) {
        return findPosition(new PersistentMessageFinder("topicname", cursor, 0, stats, reason), timestamp, null);
    }

    private static CompletableFuture<Position> findPositionAfter(ManagedCursor cursor, long timestamp,
                                                                 Position searchAfter,
                                                                 int ledgerCloseTimestampMaxClockSkewMillis) {
        return findPosition(new PersistentMessageFinder("topicname", cursor, ledgerCloseTimestampMaxClockSkewMillis),
                timestamp, searchAfter);
    }

    private static CompletableFuture<Position> findPosition(PersistentMessageFinder messageFinder, long timestamp,
                                                            Position searchAfter) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        messageFinder.findMessages(timestamp, searchAfter, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                future.complete(position);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                        Object ctx) {
                future.completeExceptionally(exception);
            }
        });
        return future;
    }

    private static Attributes findAttributes(String reason, AttributeKey<String> key, String value) {
        return Attributes.of(OpenTelemetryMessageFinderStats.FIND_REASON, reason, key, value);
    }

    /**
     * Offloader that keeps the offloaded ledgers in BookKeeper and reads them through a read handle marked as
     * offloaded, like the handles of the tiered storage offloaders.
     */
    private class BookKeeperBackedLedgerOffloader implements LedgerOffloader {
        private final ManagedLedgerConfig config;

        BookKeeperBackedLedgerOffloader(ManagedLedgerConfig config) {
            this.config = config;
        }

        @Override
        public String getOffloadDriverName() {
            return "bookkeeper-backed";
        }

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger, UUID uid, Map<String, String> extraMetadata) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uid,
                                                           Map<String, String> offloadDriverMetadata) {
            return bkc.newOpenLedgerOp()
                    .withLedgerId(ledgerId)
                    .withRecovery(false)
                    .withDigestType(config.getDigestType())
                    .withPassword(config.getPassword())
                    .execute()
                    .thenApply(OffloadedReadHandle::new);
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uid,
                                                       Map<String, String> offloadDriverMetadata) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public OffloadPolicies getOffloadPolicies() {
            return OffloadPoliciesImpl.create(new Properties());
        }

        @Override
        public void close() {
        }
    }

    private static class OffloadedReadHandle implements ReadHandle, OffloadedLedgerHandle {
        private final ReadHandle delegate;

        OffloadedReadHandle(ReadHandle delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getId() {
            return delegate.getId();
        }

        @Override
        public LedgerMetadata getLedgerMetadata() {
            return delegate.getLedgerMetadata();
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return delegate.closeAsync();
        }

        @Override
        public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
            return delegate.readAsync(firstEntry, lastEntry);
        }

        @Override
        public CompletableFuture<LedgerEntries> readUnconfirmedAsync(long firstEntry, long lastEntry) {
            return delegate.readUnconfirmedAsync(firstEntry, lastEntry);
        }

        @Override
        public CompletableFuture<Long> readLastAddConfirmedAsync() {
            return delegate.readLastAddConfirmedAsync();
        }

        @Override
        public CompletableFuture<Long> tryReadLastAddConfirmedAsync() {
            return delegate.tryReadLastAddConfirmedAsync();
        }

        @Override
        public long getLastAddConfirmed() {
            return delegate.getLastAddConfirmed();
        }

        @Override
        public long getLength() {
            return delegate.getLength();
        }

        @Override
        public boolean isClosed() {
            return delegate.isClosed();
        }

        @Override
        public CompletableFuture<LastConfirmedAndEntry> readLastAddConfirmedAndEntryAsync(long entryId,
                                                                                          long timeOutInMillis,
                                                                                          boolean parallel) {
            return delegate.readLastAddConfirmedAndEntryAsync(entryId, timeOutInMillis, parallel);
        }
    }

    @Test
    void testPersistentMessageFinderWithBrokerTimestampForMessage() throws Exception {

        final String ledgerAndCursorName = "publishTime";
        final String ledgerAndCursorNameForBrokerTimestampMessage = "brokerTimestamp";

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        ManagedLedger ledger = factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        ledger.addEntry(createMessageWrittenToLedger("message1"));
        // space apart message publish times
        Thread.sleep(100);
        ledger.addEntry(createMessageWrittenToLedger("message2"));
        Thread.sleep(100);
        Position position = ledger.addEntry(createMessageWrittenToLedger("message3"));
        Thread.sleep(100);
        long timestamp = System.currentTimeMillis();

        Result result = new Result();

        CompletableFuture<Void> future = findMessage(result, cursor, timestamp);
        future.get();
        assertNull(result.exception);
        assertNotNull(result.position);
        assertEquals(result.position, position);

        List<Entry> entryList = cursor.readEntries(3);
        for (Entry entry : entryList) {
            // entry has no raw metadata if BrokerTimestampForMessage is disable
            assertNull(Commands.parseBrokerEntryMetadataIfExist(entry.getDataBuffer()));
        }

        result.reset();
        cursor.close();
        ledger.close();

        ManagedLedgerConfig configNew = new ManagedLedgerConfig();
        ManagedLedger ledgerNew = factory.open(ledgerAndCursorNameForBrokerTimestampMessage, configNew);
        ManagedCursorImpl cursorNew =
                (ManagedCursorImpl) ledgerNew.openCursor(ledgerAndCursorNameForBrokerTimestampMessage);
        // build message which has publish time first
        ByteBuf msg1 = createMessageByteBufWrittenToLedger("message1");
        ByteBuf msg2 = createMessageByteBufWrittenToLedger("message2");
        ByteBuf msg3 = createMessageByteBufWrittenToLedger("message3");
        Thread.sleep(10);
        long timeAfterPublishTime = System.currentTimeMillis();
        Thread.sleep(10);

        // append broker timestamp as entry metadata

        ledgerNew.addEntry(appendBrokerTimestamp(msg1));
        // space apart message publish times
        Thread.sleep(100);
        ledgerNew.addEntry(appendBrokerTimestamp(msg2));
        Thread.sleep(100);
        Position newPosition = ledgerNew.addEntry(appendBrokerTimestamp(msg3));
        Thread.sleep(100);
        long timeAfterBrokerTimestamp = System.currentTimeMillis();

        CompletableFuture<Void> publishTimeFuture = findMessage(result, cursorNew, timeAfterPublishTime);
        publishTimeFuture.get();
        assertNull(result.exception);
        // position should be null, since broker timestamp for message is bigger than timeAfterPublishTime
        assertNull(result.position);

        result.reset();

        CompletableFuture<Void> brokerTimestampFuture = findMessage(result, cursorNew, timeAfterBrokerTimestamp);
        brokerTimestampFuture.get();
        assertNull(result.exception);
        assertNotNull(result.position);
        assertEquals(result.position, newPosition);

        List<Entry> entryListNew = cursorNew.readEntries(4);
        for (Entry entry : entryListNew) {
            // entry should have raw metadata since BrokerTimestampForMessage is enable
            BrokerEntryMetadata brokerMetadata = Commands.parseBrokerEntryMetadataIfExist(entry.getDataBuffer());
            assertNotNull(brokerMetadata);
            assertTrue(brokerMetadata.getBrokerTimestamp() > timeAfterPublishTime);
        }

        result.reset();
        cursorNew.close();
        ledgerNew.close();
        factory.shutdown();
    }

    public static Set<BrokerEntryMetadataInterceptor> getBrokerEntryMetadataInterceptors() {
        Set<String> interceptorNames = new HashSet<>();
        interceptorNames.add("org.apache.pulsar.common.intercept.AppendBrokerTimestampMetadataInterceptor");
        interceptorNames.add("org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor");
        return BrokerEntryMetadataUtils.loadBrokerEntryMetadataInterceptors(interceptorNames,
                Thread.currentThread().getContextClassLoader());
    }
    /**
     * It tests that message expiry doesn't get stuck if it can't read deleted ledger's entry.
     *
     * @throws Exception
     */
    @Test
    void testMessageExpiryWithTimestampNonRecoverableException() throws Exception {

        final String ledgerAndCursorName = "testPersistentMessageExpiryWithNonRecoverableLedgers";
        final int entriesPerLedger = 2;
        final int totalEntries = 10;
        final int ttlSeconds = 1;

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        for (int i = 0; i < totalEntries; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i));
        }
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));

        List<LedgerInfo> ledgers = ledger.getLedgersInfoAsList();
        LedgerInfo lastLedgerInfo = ledgers.get(ledgers.size() - 1);
        // The `lastLedgerInfo` should be newly opened, and it does not contain any entries.
        // Please refer to: https://github.com/apache/pulsar/pull/22034
        assertEquals(lastLedgerInfo.getEntries(), 0);
        assertEquals(ledgers.size(), totalEntries / entriesPerLedger + 1);

        // This will make sure that all entries should be deleted, and move markDeletePosition to nextLedgerId:-1.
        Thread.sleep(TimeUnit.SECONDS.toMillis(ttlSeconds));

        bkc.deleteLedger(ledgers.get(0).getLedgerId());
        bkc.deleteLedger(ledgers.get(1).getLedgerId());
        bkc.deleteLedger(ledgers.get(2).getLedgerId());

        PersistentTopic mock = mockPersistentTopic("topicname");

        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        assertTrue(monitor.expireMessages(ttlSeconds));
        Awaitility.await().untilAsserted(() -> {
            Position markDeletePosition = c1.getMarkDeletedPosition();
            // The markDeletePosition already moved to nextLedgerId:-1
            assertEquals(markDeletePosition.getLedgerId(), lastLedgerInfo.getLedgerId());
            assertEquals(markDeletePosition.getEntryId(), -1);
        });

        c1.close();
        ledger.close();
        factory.shutdown();

    }

    /**
     * It tests that message expiry doesn't get stuck if it can't read deleted ledger's entry.
     */
    @Test
    void testMessageExpiryAsyncWithTimestampNonRecoverableException() throws Exception {

        final String ledgerAndCursorName = "testPersistentMessageExpiryWithNonRecoverableLedgers";
        final int entriesPerLedger = 2;
        final int totalEntries = 10;
        final int ttlSeconds = 1;

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        for (int i = 0; i < totalEntries; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i));
        }
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));

        List<LedgerInfo> ledgers = ledger.getLedgersInfoAsList();
        LedgerInfo lastLedgerInfo = ledgers.get(ledgers.size() - 1);
        // The `lastLedgerInfo` should be newly opened, and it does not contain any entries.
        // Please refer to: https://github.com/apache/pulsar/pull/22034
        assertEquals(lastLedgerInfo.getEntries(), 0);
        assertEquals(ledgers.size(), totalEntries / entriesPerLedger + 1);

        // This will make sure that all entries should be deleted, and move markDeletePosition to nextLedgerId:-1.
        Thread.sleep(TimeUnit.SECONDS.toMillis(ttlSeconds));

        bkc.deleteLedger(ledgers.get(0).getLedgerId());
        bkc.deleteLedger(ledgers.get(1).getLedgerId());
        bkc.deleteLedger(ledgers.get(2).getLedgerId());

        PersistentTopic mock = mockPersistentTopic("topicname");

        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        assertTrue(monitor.expireMessagesAsync(ttlSeconds).get());
        Awaitility.await().untilAsserted(() -> {
            Position markDeletePosition = c1.getMarkDeletedPosition();
            // The markDeletePosition already moved to nextLedgerId:-1
            assertEquals(markDeletePosition.getLedgerId(), lastLedgerInfo.getLedgerId());
            assertEquals(markDeletePosition.getEntryId(), -1);
        });

        c1.close();
        ledger.close();
        factory.shutdown();

    }

    public void testFindMessageWithTimestampAutoSkipNonRecoverable() throws Exception {

        final String ledgerAndCursorName = "testFindMessageWithTimestampAutoSkipNonRecoverable";
        final int entriesPerLedger = 5;
        final int totalEntries = 50;

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);

        long initTimeMillis = System.currentTimeMillis();
        for (int i = 0; i < totalEntries; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i, initTimeMillis + i));
        }
        // {0,1,2,3,4} (0) 3 x
        // {5,6,7,8,9} (1) 4
        // {10,11,12,13,14} (2) 5
        // {15,16,17,18,19} (3) 6
        // {20,21,22,23,24} (4) 7 x
        // {25,26,27,28,29} (5) 8 x
        // {30,31,32,33,34} (6) 9
        // {35,36,37,38,39} (7) 10
        // {40,41,42,43,44} (8) 11
        // {45,46,47,48,49} (9) 12 x
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));

        List<LedgerInfo> ledgers = ledger.getLedgersInfoAsList();
        LedgerInfo lastLedgerInfo = ledgers.get(ledgers.size() - 1);
        // The `lastLedgerInfo` should be newly opened, and it does not contain any entries.
        // Please refer to: https://github.com/apache/pulsar/pull/22034
        assertEquals(lastLedgerInfo.getEntries(), 0);
        assertEquals(ledgers.size(), totalEntries / entriesPerLedger + 1);

        bkc.deleteLedger(ledgers.get(0).getLedgerId());
        bkc.deleteLedger(ledgers.get(4).getLedgerId());
        bkc.deleteLedger(ledgers.get(5).getLedgerId());
        bkc.deleteLedger(ledgers.get(9).getLedgerId());

        MessageId messageId = findMessageIdByPublishTime(initTimeMillis + 17, ledger).join();
        log.info().attr("messageid", messageId).log("messageId");
        assertEquals(messageId, new MessageIdImpl(ledgers.get(3).getLedgerId(), 2, -1));

        messageId = findMessageIdByPublishTime(initTimeMillis + 27, ledger).join();
        log.info().attr("messageid", messageId).log("messageId");
        assertEquals(messageId, new MessageIdImpl(ledgers.get(4).getLedgerId(), 0, -1));

        messageId = findMessageIdByPublishTime(initTimeMillis + 43, ledger).join();
        log.info().attr("messageid", messageId).log("messageId");
        assertEquals(messageId, new MessageIdImpl(ledgers.get(8).getLedgerId(), 3, -1));

        messageId = findMessageIdByPublishTime(initTimeMillis + 48, ledger).join();
        log.info().attr("messageid", messageId).log("messageId");
        assertEquals(messageId, new MessageIdImpl(ledgers.get(9).getLedgerId(), 0, -1));

        ledger.close();
        factory.shutdown();
    }

    public void testFindMessageByCursorWithTimestampAutoSkipNonRecoverable() throws Exception {

        final String ledgerAndCursorName = "testFindMessageByCursorWithTimestampAutoSkipNonRecoverable";
        final int entriesPerLedger = 5;
        final int totalEntries = 50;

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        long initTimeMillis = System.currentTimeMillis();
        for (int i = 0; i < totalEntries; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i, initTimeMillis + i));
        }
        // {0,1,2,3,4} (0) 3 x
        // {5,6,7,8,9} (1) 4
        // {10,11,12,13,14} (2) 5
        // {15,16,17,18,19} (3) 6
        // {20,21,22,23,24} (4) 7 x
        // {25,26,27,28,29} (5) 8 x
        // {30,31,32,33,34} (6) 9
        // {35,36,37,38,39} (7) 10
        // {40,41,42,43,44} (8) 11
        // {45,46,47,48,49} (9) 12 x
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));

        List<LedgerInfo> ledgers = ledger.getLedgersInfoAsList();
        LedgerInfo lastLedgerInfo = ledgers.get(ledgers.size() - 1);
        // The `lastLedgerInfo` should be newly opened, and it does not contain any entries.
        // Please refer to: https://github.com/apache/pulsar/pull/22034
        assertEquals(lastLedgerInfo.getEntries(), 0);
        assertEquals(ledgers.size(), totalEntries / entriesPerLedger + 1);

        bkc.deleteLedger(ledgers.get(0).getLedgerId());
        bkc.deleteLedger(ledgers.get(4).getLedgerId());
        bkc.deleteLedger(ledgers.get(5).getLedgerId());
        bkc.deleteLedger(ledgers.get(9).getLedgerId());
        Result result = new Result();

        findMessage(result, cursor, initTimeMillis + 17, -1).join();
        log.info().attr("position", result.position).log("position");
        assertNull(result.exception);
        assertEquals(result.position, PositionFactory.create(ledgers.get(3).getLedgerId(), 1));

        result = new Result();
        findMessage(result, cursor, initTimeMillis + 27, -1).join();
        log.info().attr("position", result.position).log("position");
        assertNull(result.exception);
        assertEquals(result.position, PositionFactory.create(ledgers.get(3).getLedgerId(), 4));

        result = new Result();
        findMessage(result, cursor, initTimeMillis + 43, -1).join();
        log.info().attr("position", result.position).log("position");
        assertNull(result.exception);
        assertEquals(result.position, PositionFactory.create(ledgers.get(8).getLedgerId(), 2));

        ledger.close();
        factory.shutdown();
    }

    private CompletableFuture<MessageId> findMessageIdByPublishTime(long timestamp, ManagedLedger managedLedger) {
        return managedLedger.asyncFindPosition(entry -> {
            try {
                long entryTimestamp = entry.getEntryTimestamp();
                return MessageImpl.isEntryPublishedEarlierThan(entryTimestamp, timestamp);
            } catch (Exception e) {
                log.error().exception(e).log("Error deserializing message for message position find");
            } finally {
                entry.release();
            }
            return false;
        }).thenApply(position -> {
            if (position == null) {
                return null;
            } else {
                return new MessageIdImpl(position.getLedgerId(), position.getEntryId(), -1);
            }
        });
    }

    @Test
    public void testIncorrectClientClock() throws Exception {
        final String ledgerAndCursorName = "testIncorrectClientClock";
        int maxTTLSeconds = 1;
        int entriesNum = 10;
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        // set client clock to 10 days later
        long incorrectPublishTimestamp = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(10);
        for (int i = 0; i < entriesNum; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i, incorrectPublishTimestamp));
        }
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));
        // The number of ledgers should be (entriesNum / MaxEntriesPerLedger) + 1
        // Please refer to: https://github.com/apache/pulsar/pull/22034
        assertEquals(ledger.getLedgersInfoAsList().size(), entriesNum + 1);
        PersistentTopic mock = mockPersistentTopic("topicname");
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        Thread.sleep(TimeUnit.SECONDS.toMillis(maxTTLSeconds));
        monitor.expireMessages(maxTTLSeconds);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    private PersistentTopic mockPersistentTopic(String topicName) throws Exception {
        PersistentTopic mock = mock(PersistentTopic.class);
        when(mock.getName()).thenReturn("topicname");
        when(mock.getLastPosition()).thenReturn(PositionFactory.EARLIEST);
        BrokerService brokerService = mock(BrokerService.class);
        doReturn(brokerService).when(mock).getBrokerService();
        doReturn(Clock.systemUTC()).when(brokerService).getClock();
        doReturn(executor).when(mock).getOrderedExecutor();
        PulsarService pulsarService = mock(PulsarService.class);
        doReturn(pulsarService).when(brokerService).pulsar();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        doReturn(serviceConfiguration).when(pulsarService).getConfig();
        return mock;
    }

    @Test
    public void testCheckExpiryByLedgerClosureTimeWithAckUnclosedLedger() throws Throwable {
        final String ledgerAndCursorName = "testCheckExpiryByLedgerClosureTimeWithAckUnclosedLedger";
        int maxTTLSeconds = 1;
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(5);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        // set client clock to 10 days later
        long incorrectPublishTimestamp = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(10);
        for (int i = 0; i < 7; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i, incorrectPublishTimestamp));
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        PersistentTopic mock = mockPersistentTopic("topicname");
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        AsyncCallbacks.MarkDeleteCallback markDeleteCallback =
                (AsyncCallbacks.MarkDeleteCallback) spy(
                        FieldUtils.readDeclaredField(monitor, "markDeleteCallback", true));
        FieldUtils.writeField(monitor, "markDeleteCallback", markDeleteCallback, true);

        AtomicReference<Throwable> throwableAtomicReference = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            ManagedLedgerException argument = invocation.getArgument(0, ManagedLedgerException.class);
            throwableAtomicReference.set(argument);
            return invocation.callRealMethod();
        }).when(markDeleteCallback).markDeleteFailed(any(), any());

        Position position = ledger.getLastConfirmedEntry();
        c1.markDelete(position);
        Thread.sleep(TimeUnit.SECONDS.toMillis(maxTTLSeconds));
        monitor.expireMessages(maxTTLSeconds);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);

        Assert.assertNull(throwableAtomicReference.get());
    }

    @Test
    public void testCheckExpiryAsyncByLedgerClosureTimeWithAckUnclosedLedger() throws Throwable {
        final String ledgerAndCursorName = "testCheckExpiryByLedgerClosureTimeWithAckUnclosedLedger";
        int maxTTLSeconds = 1;
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(5);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        // set client clock to 10 days later
        long incorrectPublishTimestamp = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(10);
        for (int i = 0; i < 7; i++) {
            ledger.addEntry(createMessageWrittenToLedger("msg" + i, incorrectPublishTimestamp));
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        PersistentTopic mock = mockPersistentTopic("topicname");
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mock, c1.getName(), c1, null);
        AsyncCallbacks.MarkDeleteCallback markDeleteCallback =
                (AsyncCallbacks.MarkDeleteCallback) spy(
                        FieldUtils.readDeclaredField(monitor, "markDeleteCallback", true));
        FieldUtils.writeField(monitor, "markDeleteCallback", markDeleteCallback, true);

        AtomicReference<Throwable> throwableAtomicReference = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            ManagedLedgerException argument = invocation.getArgument(0, ManagedLedgerException.class);
            throwableAtomicReference.set(argument);
            return invocation.callRealMethod();
        }).when(markDeleteCallback).markDeleteFailed(any(), any());

        Position position = ledger.getLastConfirmedEntry();
        c1.markDelete(position);
        Thread.sleep(TimeUnit.SECONDS.toMillis(maxTTLSeconds));
        monitor.expireMessagesAsync(maxTTLSeconds).get();
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);

        Assert.assertNull(throwableAtomicReference.get());
    }

    @Test
    void testMessageExpiryWithPosition() throws Exception {
        final String ledgerAndCursorName = "testPersistentMessageExpiryWithPositionNonRecoverableLedgers";
        final int entriesPerLedger = 5;
        final int totalEntries = 30;
        List<Position> positions = new ArrayList<>();

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        PersistentSubscription subscription = mock(PersistentSubscription.class);
        PersistentTopic topic = mockPersistentTopic("topicname");
        when(subscription.getTopic()).thenReturn(topic);

        for (int i = 0; i < totalEntries; i++) {
            positions.add(ledger.addEntry(createMessageWrittenToLedger("msg" + i)));
        }
        when(topic.getLastPosition()).thenReturn(positions.get(positions.size() - 1));

        AtomicInteger counterCalledFindEntryComplete = new AtomicInteger(0);
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(topic,
                cursor.getName(), cursor, subscription) {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                super.findEntryComplete(position, ctx);
                counterCalledFindEntryComplete.incrementAndGet();
            }
        };
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(0).getLedgerId(), -1));
        boolean issued;

        // Expire by position and verify mark delete position of cursor.
        issued = monitor.expireMessages(positions.get(15));
        Awaitility.await().untilAsserted(() -> assertEquals(counterCalledFindEntryComplete.get(), 1));
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(15).getLedgerId(),
                positions.get(15).getEntryId()));
        assertTrue(issued);

        // Expire by position beyond last position and nothing should happen.
        issued = monitor.expireMessages(PositionFactory.create(100, 100));
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(15).getLedgerId(),
                positions.get(15).getEntryId()));
        assertFalse(issued);

        // Expire by position again and verify mark delete position of cursor didn't change.
        issued = monitor.expireMessages(positions.get(15));
        Awaitility.await().untilAsserted(() -> assertEquals(counterCalledFindEntryComplete.get(), 2));
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(15).getLedgerId(),
                positions.get(15).getEntryId()));
        assertTrue(issued);

        // Expire by position before current mark delete position and
        // verify mark delete position of cursor didn't change.
        issued = monitor.expireMessages(positions.get(10));
        Awaitility.await().untilAsserted(() -> assertEquals(counterCalledFindEntryComplete.get(), 3));
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(15).getLedgerId(),
                positions.get(15).getEntryId()));
        assertTrue(issued);

        // Expire by position after current mark delete position and
        // verify mark delete position of cursor move to new position.
        issued = monitor.expireMessages(positions.get(16));
        Awaitility.await().untilAsserted(() -> assertEquals(counterCalledFindEntryComplete.get(), 4));
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(positions.get(16).getLedgerId(),
                positions.get(16).getEntryId()));
        assertTrue(issued);

        ManagedCursorImpl mockCursor = mock(ManagedCursorImpl.class);
        doReturn("cursor").when(mockCursor).getName();
        PersistentMessageExpiryMonitor mockMonitor = spy(new PersistentMessageExpiryMonitor(topic,
                cursor.getName(), mockCursor, subscription));
        // Not calling findEntryComplete to clear expirationCheckInProgress condition, so following call to
        // expire message shouldn't issue.
        doAnswer(invocation -> null).when(mockCursor).asyncFindNewestMatching(any(), any(), any(), any());
        issued = mockMonitor.expireMessages(positions.get(15));
        assertTrue(issued);
        issued = mockMonitor.expireMessages(positions.get(15));
        assertFalse(issued);

        cursor.close();
        ledger.close();
        factory.shutdown();
    }

    @Test
    public void test() {
        ResetCursorData resetCursorData = new ResetCursorData(1, 1);
        resetCursorData.setExcluded(true);
        System.out.println(Entity.entity(resetCursorData, MediaType.APPLICATION_JSON));
    }

    @Test
    public void testGetFindPositionRange_EmptyLedgerInfos() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        Position lastConfirmedEntry = null;
        long targetTimestamp = 2000;
        Pair<Position, Position> range =
                PersistentMessageFinder.getFindPositionRange(ledgerInfos, lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNull(range.getLeft());
        assertNull(range.getRight());
    }

    @Test
    public void testGetFindPositionRange_AllTimestampsLessThanTarget() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(1500));
        Position lastConfirmedEntry = PositionFactory.create(2, 9);

        long targetTimestamp = 2000;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
    }

    @Test
    public void testGetFindPositionRange_LastTimestampIsZero() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(1500));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(3, 5);

        long targetTimestamp = 2000;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
    }

    @Test
    public void testGetFindPositionRange_LastTimestampIsZeroWithNoEntries() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(1500));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(2, 9);

        long targetTimestamp = 2000;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
    }

    @Test
    public void testGetFindPositionRange_AllTimestampsGreaterThanTarget() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(3000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(4000));
        Position lastConfirmedEntry = PositionFactory.create(2, 9);

        long targetTimestamp = 2000;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getRight(), PositionFactory.create(1, 9));
    }

    @Test
    public void testGetFindPositionRange_MixedTimestamps() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(3000));
        Position lastConfirmedEntry = PositionFactory.create(3, 9);

        long targetTimestamp = 2500;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
        assertEquals(range.getRight(), PositionFactory.create(3, 9));
    }

    @Test
    public void testGetFindPositionRange_TimestampAtBoundary() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(3000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(4).setEntries(10).setTimestamp(4000));
        Position lastConfirmedEntry = PositionFactory.create(4, 9);

        long targetTimestamp = 3000;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(3, 9));
        // there might be entries in the next ledger with the same timestamp as the target timestamp, even though
        // the close timestamp of ledger 3 is equals to the target timestamp
        assertEquals(range.getRight(), PositionFactory.create(4, 9));
    }

    @Test
    public void testGetFindPositionRange_ClockSkew() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(2010));
        ledgerInfos.add(new LedgerInfo().setLedgerId(4).setEntries(10).setTimestamp(4000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(5).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(5, 5);

        long targetTimestamp = 2009;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 10);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(1, 9));
        assertEquals(range.getRight(), PositionFactory.create(4, 9));
    }

    @Test
    public void testGetFindPositionRange_ClockSkewCase2() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(3000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(4).setEntries(10).setTimestamp(4000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(5).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(5, 5);

        long targetTimestamp = 2995;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 10);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
        assertEquals(range.getRight(), PositionFactory.create(4, 9));
    }

    @Test
    public void testGetFindPositionRange_ClockSkewCase3() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(3000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(4).setEntries(10).setTimestamp(4000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(5).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(5, 5);

        long targetTimestamp = 3005;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 10);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNotNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(2, 9));
        assertEquals(range.getRight(), PositionFactory.create(4, 9));
    }

    @Test
    public void testGetFindPositionRange_FeatureDisabledWithNegativeClockSkew() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(2).setEntries(10).setTimestamp(2000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(3).setEntries(10).setTimestamp(2010));
        ledgerInfos.add(new LedgerInfo().setLedgerId(4).setEntries(10).setTimestamp(4000));
        ledgerInfos.add(new LedgerInfo().setLedgerId(5).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(5, 5);

        long targetTimestamp = 2009;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, -1);

        assertNotNull(range);
        assertNull(range.getLeft());
        assertNull(range.getRight());
    }

    @Test
    public void testGetFindPositionRange_SingleLedger() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setTimestamp(0));
        Position lastConfirmedEntry = PositionFactory.create(1, 5);

        long targetTimestamp = 2500;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNull(range.getLeft());
        assertNull(range.getRight());
    }

    @Test
    public void testGetFindPositionRange_SingleClosedLedger() {
        List<LedgerInfo> ledgerInfos = new ArrayList<>();
        ledgerInfos.add(new LedgerInfo().setLedgerId(1).setEntries(10).setTimestamp(1000));
        Position lastConfirmedEntry = PositionFactory.create(1, 9);

        long targetTimestamp = 2500;
        Pair<Position, Position> range = PersistentMessageFinder.getFindPositionRange(ledgerInfos,
                lastConfirmedEntry, targetTimestamp, 0);

        assertNotNull(range);
        assertNotNull(range.getLeft());
        assertNull(range.getRight());
        assertEquals(range.getLeft(), PositionFactory.create(1, 9));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testExpireMessagesNeverLoseMarkDeleteProperties() throws Exception {
        final String ledgerAndCursorName = "testExpireMessagesNeverLoseMarkDeleteProperties";

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionSizeInMB(10);
        config.setRetentionTime(1, TimeUnit.HOURS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);
        ManagedCursorImpl spyCursor = spy(cursor);

        Position pos1 = ledger.addEntry(createMessageWrittenToLedger("msg-1"));
        Position pos2 = ledger.addEntry(createMessageWrittenToLedger("msg-2"));

        CountDownLatch expiryMarkDeleteEnteredLatch = new CountDownLatch(1);
        CountDownLatch cursorMarkDeleteCompletedLatch = new CountDownLatch(1);
        CountDownLatch expiryMarkDeleteCompletedLatch = new CountDownLatch(1);

        doAnswer(invocation -> {
            Map<String, Long> invocationProperties = invocation.getArgument(1);
            // Pause the expiry-triggered mark-delete so the user markDelete() can complete first.
            if (invocationProperties == null || invocationProperties.isEmpty()) {
                expiryMarkDeleteEnteredLatch.countDown();
                assertTrue(cursorMarkDeleteCompletedLatch.await(5, TimeUnit.SECONDS));
                try {
                    return invocation.callRealMethod();
                } finally {
                    expiryMarkDeleteCompletedLatch.countDown();
                }
            }

            return invocation.callRealMethod();
        }).when(spyCursor)
                .asyncMarkDelete(any(Position.class), nullable(Map.class), any(AsyncCallbacks.MarkDeleteCallback.class),
                        nullable(Object.class));

        PersistentTopic topic = mockPersistentTopic("topicname");
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(topic,
                spyCursor.getName(), spyCursor, null);

        // The expiry blocks in its mark-delete, so it doesn't run on the common pool, which can have a single worker
        @Cleanup("shutdownNow")
        ExecutorService expiryExecutor = Executors.newSingleThreadExecutor();
        CompletableFuture.runAsync(() -> monitor.findEntryComplete(pos2, null), expiryExecutor);
        assertTrue(expiryMarkDeleteEnteredLatch.await(5, TimeUnit.SECONDS));

        Map<String, Long> properties = new HashMap<>();
        properties.put("test-property", 1L);
        spyCursor.markDelete(pos1, properties);
        cursorMarkDeleteCompletedLatch.countDown();

        assertTrue(expiryMarkDeleteCompletedLatch.await(5, TimeUnit.SECONDS));
        assertEquals(spyCursor.getMarkDeletedPosition(), pos2);
        assertEquals(spyCursor.getProperties(), properties);
    }
}
