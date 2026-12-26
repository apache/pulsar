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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException.Stage;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SeekPositionIndexTest extends MockedBookKeeperTestCase {

    private ManagedLedger open(String name) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        return factory.open(name, config);
    }

    @Test
    public void seekByMessageIndexReturnsTheContainingBatchAcrossLedgers() throws Exception {
        @Cleanup
        ManagedLedger ledger = open("seek-batch-index");
        var indexes = new AppendIndexMetadataInterceptor();
        Position first = ledger.addEntry(batch(3, indexes));
        Position second = ledger.addEntry(batch(2, indexes));
        Position third = ledger.addEntry(batch(3, indexes));
        assertThat(third.getLedgerId()).isNotEqualTo(second.getLedgerId());

        // The broker index is the last message index of a batch. Seeking to the next message
        // after index 0 must still return the first entry.
        Range<Position> effectiveRange = Range.closed(first, third);
        List<Position> expected = List.of(first, first, first, second, second, third, third, third);
        for (int i = 0; i < expected.size(); i++) {
            long target = i;
            SeekResult result = ledger.asyncFindSeekPosition(Range.all(),
                    entry -> lastIndex(entry).orElseThrow() >= target).get(5, TimeUnit.SECONDS);
            assertThat(result).as("match for index %d", target)
                    .isEqualTo(new SeekResult.Matched(expected.get(i), effectiveRange));
            assertThat(result.seekPosition()).as("seek for index %d", target).contains(expected.get(i));
        }

        SeekResult beyond = ledger.asyncFindSeekPosition(Range.all(),
                entry -> lastIndex(entry).orElseThrow() >= expected.size()).get(5, TimeUnit.SECONDS);
        assertThat(beyond).isEqualTo(new SeekResult.Exhausted(third.getNext(), effectiveRange));
        assertThat(beyond.seekPosition()).contains(third.getNext());
    }

    @DataProvider
    public Object[][] secondEntryIndexes() {
        return new Object[][] {{20}, {25}};
    }

    @Test(dataProvider = "secondEntryIndexes")
    public void missingIndexLetsTheCallerScanTheRemainingRange(int secondIndex) throws Exception {
        @Cleanup
        ManagedLedger ledger = open("seek-missing-index-" + secondIndex);
        var indexes = new AppendIndexMetadataInterceptor();
        // PIP-509 searches for 25 in [10, 20 or 25, missing, 40]. Message indexes start at zero.
        Position first = ledger.addEntry(batch(11, indexes));
        Position second = ledger.addEntry(batch(secondIndex - 10, indexes));
        Position missing = ledger.addEntry(batch(1));
        Position fourth = ledger.addEntry(batch(40 - secondIndex, indexes));
        assertThat(second.getLedgerId()).isNotEqualTo(missing.getLedgerId());
        long target = 25;

        List<Position> probes = new ArrayList<>();
        Throwable error = ledger.asyncFindSeekPosition(Range.all(), entry -> {
            probes.add(entry.getPosition());
            return lastIndex(entry).orElseThrow(MissingIndexException::new) >= target;
        }).handle((result, failure) -> failure).get(5, TimeUnit.SECONDS);
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        assertThat(cause).isInstanceOf(FindPositionException.class);
        FindPositionException failure = (FindPositionException) cause;
        assertThat(failure.getStage()).isEqualTo(Stage.EVALUATE);
        assertThat(failure.getCause()).isInstanceOf(MissingIndexException.class);
        assertThat(failure.getFailedAt()).isEqualTo(missing);
        // The unexamined second entry and the known match at the fourth are both still candidates.
        assertThat(probes).containsExactlyInAnyOrder(first, fourth, missing);
        Range<Position> remaining = failure.getRemaining();
        assertThat(remaining).isEqualTo(Range.closed(second, fourth));

        // Only the caller decides that entries without an index can be skipped during a linear scan.
        @Cleanup
        ManagedCursor cursor = ledger.newNonDurableCursor(ledger.getPreviousPosition(remaining.lowerEndpoint()));
        List<Position> scanned = new ArrayList<>();
        Position match = null;
        while (match == null) {
            List<Entry> entries = ManagedLedgerUtils.readEntries(cursor, 1, remaining.upperEndpoint())
                    .get(5, TimeUnit.SECONDS);
            if (entries.isEmpty()) {
                break;
            }
            try {
                Entry entry = entries.get(0);
                scanned.add(entry.getPosition());
                if (lastIndex(entry).orElse(-1) >= target) {
                    match = entry.getPosition();
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }
        if (secondIndex == target) {
            assertThat(scanned).containsExactly(second);
            assertThat(match).isEqualTo(second);
        } else {
            assertThat(scanned).containsExactly(second, missing, fourth);
            assertThat(match).isEqualTo(fourth);
        }
    }

    private static OptionalLong lastIndex(Entry entry) {
        return Commands.peekBrokerEntryMetadataToObject(entry.getDataBuffer(), metadata ->
                metadata != null && metadata.hasIndex() ? OptionalLong.of(metadata.getIndex()) : OptionalLong.empty());
    }

    private static byte[] batch(int size, BrokerEntryMetadataInterceptor... interceptors) {
        var metadata = new MessageMetadata().setProducerName("test").setSequenceId(0).setPublishTime(1)
                .setNumMessagesInBatch(size);
        ByteBuf message = Commands.serializeMetadataAndPayload(Commands.ChecksumType.None, metadata,
                Unpooled.EMPTY_BUFFER);
        @Cleanup("release")
        ByteBuf entry = Commands.addBrokerEntryMetadata(message, Set.of(interceptors), size);
        return ByteBufUtil.getBytes(entry);
    }

    private static final class MissingIndexException extends RuntimeException {
    }
}
