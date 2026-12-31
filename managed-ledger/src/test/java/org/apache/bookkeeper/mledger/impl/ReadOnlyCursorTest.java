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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReadOnlyCursor;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ReadOnlyCursorTest extends MockedBookKeeperTestCase {

    @Test
    void notFound() throws Exception {
        try {
            factory.openReadOnlyCursor("notFound", PositionFactory.EARLIEST, defaultConfig());
            fail("Should have failed");
        } catch (ManagedLedgerNotFoundException e) {
            // Expected
        }

        factory.shutdown();
    }

    @Test
    void simple() throws Exception {
        ManagedLedger ledger = factory.open("simple", defaultConfig().setRetentionTime(1, TimeUnit.HOURS));

        int num = 10;

        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("simple", PositionFactory.EARLIEST,
                defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        List<Entry> entries = cursor.readEntries(num);
        assertEquals(entries.size(), num);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertFalse(cursor.hasMoreEntries());
        entries.forEach(Entry::release);
        cursor.close();

        // Ensure we can still write to ledger
        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        // Open a new cursor
        cursor = factory.openReadOnlyCursor("simple", PositionFactory.EARLIEST, defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), 2 * num);
        assertTrue(cursor.hasMoreEntries());

        entries = cursor.readEntries(num);
        assertEquals(entries.size(), num);

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());
        entries.forEach(Entry::release);

        entries = cursor.readEntries(num);
        assertEquals(entries.size(), num);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertFalse(cursor.hasMoreEntries());
        entries.forEach(Entry::release);

        cursor.close();
    }

    @Test
    void skip() throws Exception {
        ManagedLedger ledger = factory.open("skip",
                defaultConfig()
                        .setMaxEntriesPerLedger(2)
                        .setRetentionTime(1, TimeUnit.HOURS)
                        .setRetentionSizeInMB(-1));

        int num = 10;

        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("skip", PositionFactory.EARLIEST, defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        cursor.skipEntries(5);

        assertEquals(cursor.getNumberOfEntries(), num - 5);
        assertTrue(cursor.hasMoreEntries());

        cursor.close();
    }

    @Test
    void skipAll() throws Exception {
        ManagedLedger ledger = factory.open("skip-all",
                defaultConfig().setMaxEntriesPerLedger(7).setRetentionTime(1, TimeUnit.HOURS));

        int num = 10;

        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("skip-all", PositionFactory.EARLIEST,
                defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        cursor.skipEntries(num);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertFalse(cursor.hasMoreEntries());

        // With no successor, another skip must not wrap back to the start of the last ledger.
        Position end = cursor.getReadPosition();
        cursor.skipEntries(1);
        assertThat(cursor.getReadPosition()).isEqualTo(end);

        cursor.close();
    }

    @DataProvider
    public Object[][] readOnlySequences() {
        return new Object[][] {{0x5EEDL, 3, true}, {0xC0FFEEL, 5, false}, {0xACCE55L, 8, true}};
    }

    @Test(dataProvider = "readOnlySequences", timeOut = 30000)
    void skipAndReadAcrossLedgerBoundaries(long seed, int capacity, boolean failOnResume) throws Exception {
        String name = "read-only-skip-" + seed;
        Random random = new Random(seed);
        @Cleanup ManagedLedger ledger = factory.open(name, defaultConfig().setMaxEntriesPerLedger(capacity)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1));
        List<Position> written = new ArrayList<>();
        for (int i = 0; i < 5 * capacity + 2; i++) {
            if (i == capacity) {
                bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            }
            written.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        assertThat(written.get(capacity).getLedgerId()).isGreaterThan(written.get(0).getLedgerId() + 1);
        @Cleanup ReadOnlyCursor cursor = factory.openReadOnlyCursor(name, PositionFactory.EARLIEST, defaultConfig());
        // The first skip leaves the cursor one past the old tail. The second must skip entry zero
        // of the successor, even when the ledger IDs are not consecutive.
        cursor.skipEntries(capacity);
        cursor.skipEntries(1);
        int offset = capacity + 1;
        while (offset < written.size() - 1) {
            String context = "seed=" + seed + ", offset=" + offset;
            int count = Math.min(1 + random.nextInt(capacity + 1), written.size() - 1 - offset);
            if (offset > capacity + 1 && random.nextBoolean()) {
                cursor.skipEntries(count);
                offset += count;
            } else {
                List<Entry> entries = cursor.readEntries(count);
                try {
                    assertThat(entries.size()).as(context).isBetween(1, count);
                    assertThat(entries).as(context).extracting(Entry::getPosition)
                            .isEqualTo(written.subList(offset, offset + entries.size()));
                    offset += entries.size();
                } finally {
                    entries.forEach(Entry::release);
                }
            }
            assertThat(cursor.getNumberOfEntries()).as(context).isEqualTo(written.size() - offset);
        }
        // Skip beyond the final entry, then skip again. Neither may wrap back into the last ledger.
        Position end = written.getLast().getNext();
        for (int count : List.of(2, 1)) {
            cursor.skipEntries(count);
            assertThat(cursor.getReadPosition()).as("seed=%s, skip=%s", seed, count).isEqualTo(end);
            assertThat(cursor.hasMoreEntries()).isFalse();
            assertThat(cursor.getNumberOfEntries()).isZero();
        }

        // Reuse the saved position whether the next write succeeds here or retries on another ledger.
        Position saved = cursor.getReadPosition();
        if (failOnResume) {
            bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
        }
        Position next = ledger.addEntry(new byte[] {42});
        if (failOnResume) {
            assertThat(next.getLedgerId()).isGreaterThan(saved.getLedgerId());
            assertThat(next.getEntryId()).isZero();
        } else {
            assertThat(next).isEqualTo(saved);
        }
        @Cleanup ReadOnlyCursor resumed = factory.openReadOnlyCursor(name, saved, defaultConfig());
        List<Entry> entries = resumed.readEntries(2);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(next);
        } finally {
            entries.forEach(Entry::release);
        }
        assertThat(resumed.hasMoreEntries()).isFalse();
    }

    @Test
    void skipMultiple() throws Exception {
        ManagedLedger ledger = factory.open("skip",
                defaultConfig()
                        .setMaxEntriesPerLedger(7)
                        .setRetentionTime(1, TimeUnit.HOURS)
                        .setRetentionSizeInMB(-1));

        int num = 30;

        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("skip", PositionFactory.EARLIEST, defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        cursor.skipEntries(25);

        assertEquals(cursor.getNumberOfEntries(), 5);
        assertTrue(cursor.hasMoreEntries());

        cursor.skipEntries(5);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertFalse(cursor.hasMoreEntries());

        cursor.close();
    }

    @Test
    void empty() throws Exception {
        factory.open("empty", defaultConfig().setRetentionTime(1, TimeUnit.HOURS));

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("empty", PositionFactory.EARLIEST,
                defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertFalse(cursor.hasMoreEntries());

        cursor.close();
    }

    @Test
    void specifyStartPosition() throws Exception {
        ManagedLedger ledger = factory.open("simple", defaultConfig().setRetentionTime(1, TimeUnit.HOURS));

        int num = 10;

        for (int i = 0; i < num; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("simple", PositionFactory.EARLIEST,
                defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        Position readPosition = cursor.getReadPosition();
        cursor = factory.openReadOnlyCursor("simple", readPosition, defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num);
        assertTrue(cursor.hasMoreEntries());

        cursor.skipEntries(5);

        Position newReadPosition = cursor.getReadPosition();
        cursor = factory.openReadOnlyCursor("simple", newReadPosition, defaultConfig());

        assertEquals(cursor.getNumberOfEntries(), num - 5);
        assertTrue(cursor.hasMoreEntries());
    }

    @Test
    void asyncReadEntriesWithSizeAndBytes() throws Exception {
        ManagedLedger ledger = factory.open("simple", defaultConfig().setRetentionTime(1, TimeUnit.HOURS));

        int numberOfEntries = 10;
        List<byte[]> payloads = new ArrayList<>();

        for (int i = 0; i < numberOfEntries; i++) {
            byte[] payload = ("entry-" + i).getBytes();
            ledger.addEntry(payload);
            payloads.add(payload);
        }

        ReadOnlyCursor cursor = factory.openReadOnlyCursor("simple", PositionFactory.EARLIEST,
                defaultConfig());

        int numberOfEntriesToRead = 8;
        CompletableFuture<List<Entry>> future = new CompletableFuture<>();
        cursor.asyncReadEntries(numberOfEntriesToRead, Long.MAX_VALUE, new AsyncCallbacks.ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                future.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, PositionFactory.LATEST);
        List<Entry> entries = future.get(5, TimeUnit.SECONDS);
        assertThat(entries).hasSize(numberOfEntriesToRead);
        entries.forEach(Entry::release);
    }
}
