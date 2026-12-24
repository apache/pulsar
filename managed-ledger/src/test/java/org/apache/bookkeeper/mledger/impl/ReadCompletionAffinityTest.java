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
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.cache.EntryCache;
import org.apache.bookkeeper.mledger.impl.cache.EntryCacheManager;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ReadCompletionAffinityTest extends MockedBookKeeperTestCase {
    private ManagedLedgerFactoryImpl createFactoryWithConfirmationHook(
            AtomicReference<CompletableFuture<Void>> nextConfirmation) throws Exception {
        return new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            public EntryCacheManager getEntryCacheManager() {
                EntryCacheManager manager = super.getEntryCacheManager();
                EntryCacheManager hookedManager = mock(EntryCacheManager.class, delegatesTo(manager));
                doAnswer(managerCall -> {
                    EntryCache cache = manager.getEntryCache(managerCall.getArgument(0));
                    EntryCache hookedCache = mock(EntryCache.class, delegatesTo(cache));
                    doAnswer(insertCall -> {
                        boolean inserted = cache.insert(insertCall.getArgument(0));
                        CompletableFuture<Void> cached = nextConfirmation.getAndSet(null);
                        if (cached != null) {
                            // Run the read inline after cache insertion and before publishing the new LAC.
                            cached.complete(null);
                        }
                        return inserted;
                    }).when(hookedCache).insert(any());
                    return hookedCache;
                }).when(hookedManager).getEntryCache(any());
                return hookedManager;
            }
        };
    }

    @Test(timeOut = 30000)
    public void testCachedReadBeforeFirstConfirmationAfterRollover() throws Exception {
        AtomicReference<CompletableFuture<Void>> nextConfirmation = new AtomicReference<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl localFactory = createFactoryWithConfirmationHook(nextConfirmation);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) localFactory.open("cached-read-after-rollover",
                defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("cursor");
        ledger.addEntry(new byte[] {0});
        Position tail = ledger.addEntry(new byte[] {1});
        Awaitility.await().until(() -> ledger.getCurrentLedger().getId() > tail.getLedgerId());
        cursor.markDelete(tail);
        cursor.rewind();
        Position first = PositionFactory.create(ledger.getCurrentLedger().getId(), 0);
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        ledger.entryCache.clear();
        CompletableFuture<Void> cached = new CompletableFuture<>();
        nextConfirmation.set(cached);
        CompletableFuture<List<Position>> earlyRead = cached.thenCompose(__ -> {
            assertThat(ledger.entryCache.getSize()).isPositive();
            assertThat(ledger.getLastConfirmedEntry()).isEqualTo(tail);
            return readPositions(cursor, 1);
        });
        assertThat(ledger.addEntry(new byte[] {2})).isEqualTo(first);
        assertThat(earlyRead.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        assertThat(readPositions(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(first);
        cursor.delete(first);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
    }

    @DataProvider
    public Object[][] rolloverReadSequences() {
        return new Object[][] {{0xC0FFEEL, 3}, {0x5EEDL, 7}};
    }

    @Test(dataProvider = "rolloverReadSequences", timeOut = 60000)
    public void testRolloverReadsAgainstConfirmedEntries(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        AtomicReference<CompletableFuture<Void>> nextConfirmation = new AtomicReference<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl localFactory = createFactoryWithConfirmationHook(nextConfirmation);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) localFactory.open("rollover-reads-" + seed,
                defaultConfig().setMaxEntriesPerLedger(capacity));
        ManagedCursor cursor = ledger.openCursor("cursor");

        for (int round = 0; round < 24; round++) {
            // Alternate the first add after rollover with an add following a random confirmed prefix.
            int prefix = round % 2 == 0 ? 0 : 1 + random.nextInt(capacity - 1);
            int requested = 1 + random.nextInt(capacity + 1);
            boolean evict = random.nextBoolean();
            List<Position> positions = new ArrayList<>();
            try {
                for (int i = 0; i < prefix; i++) {
                    positions.add(ledger.addEntry(new byte[] {(byte) i}));
                }
                Position start = cursor.getReadPosition();
                CompletableFuture<Void> cached = new CompletableFuture<>();
                nextConfirmation.set(cached);
                CompletableFuture<List<Position>> earlyRead = cached.thenCompose(__ -> {
                    if (evict) {
                        ledger.entryCache.clear();
                    }
                    return readPositions(cursor, requested);
                });
                Position added = ledger.addEntry(new byte[] {(byte) prefix});
                List<Position> delivered = new ArrayList<>(earlyRead.get(5, TimeUnit.SECONDS));
                boolean readAdded = false;
                if (prefix > 0 && requested > prefix && delivered.size() > prefix) {
                    // A read that has returned entries continues with the entry confirmed in the meantime.
                    assertThat(delivered.remove(prefix)).isEqualTo(added);
                    readAdded = true;
                }
                assertThat(delivered).containsExactlyElementsOf(positions.subList(0, Math.min(prefix, requested)));
                if (prefix == 0) {
                    assertThat(start).isEqualTo(added);
                    assertThat(cursor.getReadPosition()).isEqualTo(start);
                }
                positions.add(added);
                if (readAdded) {
                    delivered.add(added);
                }

                // Drain without rewinding so an early position advance cannot hide a skipped entry.
                for (int i = prefix + 1; i < capacity; i++) {
                    positions.add(ledger.addEntry(new byte[] {(byte) i}));
                }
                while (delivered.size() < positions.size()) {
                    List<Position> batch = readPositions(cursor, 1 + random.nextInt(capacity)).get(5, TimeUnit.SECONDS);
                    assertThat(batch).isNotEmpty();
                    delivered.addAll(batch);
                }
                assertThat(delivered).containsExactlyElementsOf(positions);
                Position tail = positions.get(capacity - 1);
                Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS)
                        .until(() -> ledger.getCurrentLedger().getId() > tail.getLedgerId());
                if (random.nextBoolean()) {
                    Collections.shuffle(delivered, random);
                    for (Position position : delivered) {
                        cursor.delete(position);
                    }
                } else {
                    cursor.markDelete(tail);
                }
                assertThat(cursor.getNumberOfEntriesInBacklog(true)).isZero();
                cursor.rewind();
            } catch (Exception | AssertionError error) {
                throw new AssertionError("seed=" + seed + ", round=" + round + ", prefix=" + prefix
                        + ", requested=" + requested + ", evict=" + evict, error);
            }
        }
    }

    private static CompletableFuture<List<Position>> readPositions(ManagedCursor cursor, int count) {
        CompletableFuture<List<Position>> completed = new CompletableFuture<>();
        cursor.asyncReadEntries(count, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                completed.complete(entries.stream().map(Entry::getPosition).toList());
                entries.forEach(Entry::release);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                completed.completeExceptionally(exception);
            }
        }, null, PositionFactory.LATEST);
        return completed;
    }
}
