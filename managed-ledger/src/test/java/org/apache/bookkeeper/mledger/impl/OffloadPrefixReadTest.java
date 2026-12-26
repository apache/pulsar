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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.mledger.impl.OffloadPrefixTest.assertEventuallyTrue;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockReadHandleInterceptor;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LastConfirmedAndEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.impl.LedgerEntriesImpl;
import org.apache.bookkeeper.client.impl.LedgerEntryImpl;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.OffloadReadHandleClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReadOnlyCursor;
import org.apache.bookkeeper.mledger.ReadOnlyManagedLedger;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor.LastEntryHandle;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class OffloadPrefixReadTest extends MockedBookKeeperTestCase {

    private final String offloadTypeAppendable = "NonAppendable";

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        // disable cache.
        config.setMaxCacheSize(0);
    }

    @Test
    public void testAsyncReadEntryRetriesOffloadWithPrivateReadOnlyCache() throws Exception {
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        OffloadPoliciesImpl policies = new OffloadPoliciesImpl();
        policies.setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.TIERED_STORAGE_FIRST);
        when(offloader.getOffloadPolicies()).thenReturn(policies);
        when(offloader.getOffloadDriverName()).thenReturn("mock");
        when(offloader.isAppendable()).thenReturn(true);
        when(offloader.offload(any(), any(UUID.class), anyMap())).thenReturn(CompletableFuture.completedFuture(null));
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(1)
                .setRetentionTime(1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1).setLedgerOffloader(offloader);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        String name = "offload-retry-after-read-only-close";
        ManagedLedgerImpl seed = (ManagedLedgerImpl) factory.open(name, config);
        Position position;
        byte[] data = {42};
        try {
            position = seed.addEntry(data);
            Position next = seed.addEntry(new byte[] {1});
            assertThat(next.getLedgerId()).isNotEqualTo(position.getLedgerId());
            seed.offloadPrefix(next);
            assertThat(seed.getLedgersInfo().get(position.getLedgerId()).getOffloadContext().isComplete()).isTrue();
        } finally {
            seed.close();
        }

        long ledgerId = position.getLedgerId();
        long entryId = position.getEntryId();
        Supplier<CompletableFuture<LedgerEntries>> expiredRead =
                () -> CompletableFuture.failedFuture(new OffloadReadHandleClosedException());
        Supplier<CompletableFuture<LedgerEntries>> successfulRead = () -> {
            LedgerEntry entry = LedgerEntryImpl.create(ledgerId, entryId, data.length, Unpooled.wrappedBuffer(data));
            return CompletableFuture.completedFuture(LedgerEntriesImpl.create(new ArrayList<>(List.of(entry))));
        };
        ReadHandle expiredReader = offloadReadHandle(position, expiredRead);
        ReadHandle reopenedReader = offloadReadHandle(position, successfulRead);
        ReadHandle expiredWriter = offloadReadHandle(position, expiredRead);
        ReadHandle reopenedWriter = offloadReadHandle(position, successfulRead);
        when(offloader.readOffloaded(eq(ledgerId), any(UUID.class), anyMap()))
                .thenReturn(CompletableFuture.completedFuture(expiredReader))
                .thenReturn(CompletableFuture.completedFuture(reopenedReader))
                .thenReturn(CompletableFuture.completedFuture(expiredWriter))
                .thenReturn(CompletableFuture.completedFuture(reopenedWriter));

        // Open the read-only ledger first on a factory with caching enabled.
        ManagedLedgerFactoryConfig cacheConfig = new ManagedLedgerFactoryConfig();
        cacheConfig.setMaxCacheSize(1024 * 1024);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl cachedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc, cacheConfig);
        CompletableFuture<ReadOnlyManagedLedger> opened = new CompletableFuture<>();
        cachedFactory.asyncOpenReadOnlyManagedLedger(name, new AsyncCallbacks.OpenReadOnlyManagedLedgerCallback() {
            @Override
            public void openReadOnlyManagedLedgerComplete(ReadOnlyManagedLedger managedLedger, Object ctx) {
                opened.complete(managedLedger);
            }

            @Override
            public void openReadOnlyManagedLedgerFailed(ManagedLedgerException exception, Object ctx) {
                opened.completeExceptionally(exception);
            }
        }, config, null);
        ReadOnlyManagedLedger readOnly;
        try {
            readOnly = opened.get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            opened.thenAccept(ReadOnlyManagedLedger::asyncClose);
            throw exception;
        }
        ManagedLedgerImpl readOnlyView;
        ManagedLedger writer;
        boolean retainedEntry;
        try {
            @Cleanup
            ReadOnlyCursor cursor = readOnly.createReadOnlyCursor(PositionFactory.EARLIEST);
            readOnlyView = (ManagedLedgerImpl) ((ManagedCursor) cursor).getManagedLedger();
            CompletableFuture<byte[]> read = new CompletableFuture<>();
            readOnlyView.asyncReadEntry(position, 1, completeEntryRead(read), null);
            assertThat(read.get(10, TimeUnit.SECONDS)).containsExactly(data);
            retainedEntry = readOnlyView.entryCache.hasEntry(position);
            verify(offloader, times(2)).readOffloaded(eq(ledgerId), any(UUID.class), anyMap());
            verify(expiredReader).closeAsync();
            verify(reopenedReader).readAsync(entryId, entryId);
            writer = cachedFactory.open(name, config);
        } finally {
            readOnly.asyncClose().get(10, TimeUnit.SECONDS);
        }
        verify(reopenedReader).closeAsync();
        CompletableFuture<byte[]> read = new CompletableFuture<>();
        writer.asyncReadEntry(position, completeEntryRead(read), null);
        assertThat(read.get(10, TimeUnit.SECONDS)).containsExactly(data);
        verify(offloader, times(4)).readOffloaded(eq(ledgerId), any(UUID.class), anyMap());
        verify(expiredWriter).closeAsync();
        verify(reopenedWriter).readUnconfirmedAsync(entryId, entryId);
        assertThat(retainedEntry).isFalse();
        assertThat(((ManagedLedgerImpl) writer).entryCache).isNotSameAs(readOnlyView.entryCache);
    }

    @Test
    public void testFactoryCursorCloseThenWriterRetriesOffloadRead() throws Exception {
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        OffloadPoliciesImpl policies = new OffloadPoliciesImpl();
        policies.setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.TIERED_STORAGE_FIRST);
        when(offloader.getOffloadPolicies()).thenReturn(policies);
        when(offloader.getOffloadDriverName()).thenReturn("mock");
        when(offloader.isAppendable()).thenReturn(true);
        when(offloader.offload(any(), any(UUID.class), anyMap())).thenReturn(CompletableFuture.completedFuture(null));
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(1)
                .setRetentionTime(1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1).setLedgerOffloader(offloader);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        String name = "factory-cursor-close-offload-retry";
        ManagedLedgerImpl seed = (ManagedLedgerImpl) factory.open(name, config);
        Position position;
        byte[] data = {42};
        try {
            position = seed.addEntry(data);
            Position next = seed.addEntry(new byte[] {1});
            assertThat(next.getLedgerId()).isNotEqualTo(position.getLedgerId());
            seed.offloadPrefix(next);
            assertThat(seed.getLedgersInfo().get(position.getLedgerId()).getOffloadContext().isComplete()).isTrue();
        } finally {
            seed.close();
        }

        long ledgerId = position.getLedgerId();
        long entryId = position.getEntryId();
        Supplier<CompletableFuture<LedgerEntries>> expiredRead =
                () -> CompletableFuture.failedFuture(new OffloadReadHandleClosedException());
        Supplier<CompletableFuture<LedgerEntries>> successfulRead = () -> {
            LedgerEntry entry = LedgerEntryImpl.create(ledgerId, entryId, data.length, Unpooled.wrappedBuffer(data));
            return CompletableFuture.completedFuture(LedgerEntriesImpl.create(new ArrayList<>(List.of(entry))));
        };
        ReadHandle expiredReader = offloadReadHandle(position, expiredRead);
        ReadHandle reopenedReader = offloadReadHandle(position, successfulRead);
        ReadHandle expiredWriter = offloadReadHandle(position, expiredRead);
        ReadHandle reopenedWriter = offloadReadHandle(position, successfulRead);
        when(offloader.readOffloaded(eq(ledgerId), any(UUID.class), anyMap()))
                .thenReturn(CompletableFuture.completedFuture(expiredReader))
                .thenReturn(CompletableFuture.completedFuture(reopenedReader))
                .thenReturn(CompletableFuture.completedFuture(expiredWriter))
                .thenReturn(CompletableFuture.completedFuture(reopenedWriter));

        ManagedLedgerFactoryConfig cacheConfig = new ManagedLedgerFactoryConfig();
        cacheConfig.setMaxCacheSize(1024 * 1024);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl cachedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc, cacheConfig);
        ReadOnlyCursor cursor = cachedFactory.openReadOnlyCursor(name, PositionFactory.EARLIEST, config);
        ManagedLedgerImpl readOnlyView = (ManagedLedgerImpl) ((ManagedCursor) cursor).getManagedLedger();
        ManagedLedger writer;
        try {
            List<Entry> entries = cursor.readEntries(1);
            try {
                assertThat(entries).hasSize(1);
                assertThat(entries.get(0).getData()).containsExactly(data);
            } finally {
                entries.forEach(Entry::release);
            }
            verify(offloader, times(2)).readOffloaded(eq(ledgerId), any(UUID.class), anyMap());
            verify(expiredReader).closeAsync();
            verify(reopenedReader).readAsync(entryId, entryId);

            writer = cachedFactory.open(name, config);
            // Simulate an entry-cache eviction. On the baseline this cache is shared with the writer, so the
            // writer's first read reaches the offloaded handle instead of the cached entry. The clear only removes
            // cached entries; it does not touch the writer's offload handles.
            readOnlyView.entryCache.clear();
            assertThat(readOnlyView.entryCache.hasEntry(position)).isFalse();
            verify(expiredWriter, never()).closeAsync();
            verify(reopenedWriter, never()).readUnconfirmedAsync(entryId, entryId);
        } finally {
            cursor.close();
        }

        assertThat(readOnlyView.getState()).isEqualTo(ManagedLedgerImpl.State.Closed);
        verify(reopenedReader).closeAsync();

        CompletableFuture<byte[]> read = new CompletableFuture<>();
        writer.asyncReadEntry(position, completeEntryRead(read), null);
        assertThat(read.get(10, TimeUnit.SECONDS)).containsExactly(data);
        verify(offloader, times(4)).readOffloaded(eq(ledgerId), any(UUID.class), anyMap());
        verify(expiredWriter).readUnconfirmedAsync(entryId, entryId);
        verify(expiredWriter).closeAsync();
        verify(reopenedWriter).readUnconfirmedAsync(entryId, entryId);
        assertThat(((ManagedLedgerImpl) writer).entryCache).isNotSameAs(readOnlyView.entryCache);
    }

    private static ReadHandle offloadReadHandle(Position position, Supplier<CompletableFuture<LedgerEntries>> read) {
        ReadHandle handle = mock(ReadHandle.class);
        long entryId = position.getEntryId();
        when(handle.getId()).thenReturn(position.getLedgerId());
        when(handle.isClosed()).thenReturn(true);
        when(handle.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(handle.readAsync(entryId, entryId)).thenAnswer(invocation -> read.get());
        when(handle.readUnconfirmedAsync(entryId, entryId)).thenAnswer(invocation -> read.get());
        return handle;
    }

    private static ReadEntryCallback completeEntryRead(CompletableFuture<byte[]> read) {
        return new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                read.complete(entry.getDataAndRelease());
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                read.completeExceptionally(exception);
            }
        };
    }

    @DataProvider(name = "offloadAndDeleteTypes")
    public Object[][] offloadAndDeleteTypes() {
        return new Object[][]{
                {"normal", true},
                {"normal", false},
                {offloadTypeAppendable, true},
                {offloadTypeAppendable, false},
        };
    }

    @Test(dataProvider = "offloadAndDeleteTypes")
    public void testOffloadRead(String offloadType, boolean deleteMl) throws Exception {
        MockLedgerOffloader offloader = spy(MockLedgerOffloader.class);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        Assert.assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        Assert.assertTrue(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isComplete());
        Assert.assertFalse(ledger.getLedgersInfoAsList().get(2).getOffloadContext().isComplete());

        if (offloadTypeAppendable.equals(offloadType)) {
            config.setLedgerOffloader(new NonAppendableLedgerOffloader(offloader));
        }

        UUID firstLedgerUUID = new UUID(ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidMsb(),
                ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidLsb());
        UUID secondLedgerUUID = new UUID(ledger.getLedgersInfoAsList().get(1).getOffloadContext().getUidMsb(),
                ledger.getLedgersInfoAsList().get(1).getOffloadContext().getUidLsb());

        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        int i = 0;
        for (Entry e : cursor.readEntries(10)) {
            assertEquals(new String(e.getData()), "entry-" + i++);
        }
        verify(offloader, times(1))
                .readOffloaded(anyLong(), (UUID) any(), anyMap());
        verify(offloader).readOffloaded(anyLong(), eq(firstLedgerUUID), anyMap());

        for (Entry e : cursor.readEntries(10)) {
            assertEquals(new String(e.getData()), "entry-" + i++);
        }
        verify(offloader, times(2))
                .readOffloaded(anyLong(), (UUID) any(), anyMap());
        verify(offloader).readOffloaded(anyLong(), eq(secondLedgerUUID), anyMap());

        for (Entry e : cursor.readEntries(5)) {
            assertEquals(new String(e.getData()), "entry-" + i++);
        }
        verify(offloader, times(2))
                .readOffloaded(anyLong(), (UUID) any(), anyMap());

        if (!deleteMl) {
            ledger.close();
            // Ensure that all the read handles had been closed
            assertEquals(offloader.openedReadHandles.get(), 0);
        } else {
            // Verify: the ledger offloaded will be deleted after managed ledger is deleted.
            ledger.delete();
            Awaitility.await().untilAsserted(() -> {
                assertTrue(offloader.offloads.size() <= 1);
                assertTrue(ledger.ledgers.size() <= 1);
            });
        }
    }

    @DataProvider(name = "offloadTypes")
    public Object[][] offloadTypes() {
        return new Object[][]{
                {"normal"},
                {offloadTypeAppendable},
        };
    }

    @Test(dataProvider = "offloadTypes")
    public void testBookkeeperFirstOffloadRead(String offloadType) throws Exception {
        MockLedgerOffloader offloader = spy(MockLedgerOffloader.class);
        MockClock clock = new MockClock();
        offloader.getOffloadPolicies()
                .setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.BOOKKEEPER_FIRST);
        //delete after 5 minutes
        offloader.getOffloadPolicies()
                .setManagedLedgerOffloadDeletionLagInMillis(300000L);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        config.setClock(clock);


        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_bookkeeper_first_test_ledger", config);

        for (int i = 0; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                .filter(e -> e.getOffloadContext().isComplete()).count(), 2);

        LedgerInfo firstLedger = ledger.getLedgersInfoAsList().get(0);
        Assert.assertTrue(firstLedger.getOffloadContext().isComplete());
        LedgerInfo secondLedger;
        secondLedger = ledger.getLedgersInfoAsList().get(1);
        Assert.assertTrue(secondLedger.getOffloadContext().isComplete());

        UUID firstLedgerUUID = new UUID(firstLedger.getOffloadContext().getUidMsb(),
                firstLedger.getOffloadContext().getUidLsb());
        UUID secondLedgerUUID = new UUID(secondLedger.getOffloadContext().getUidMsb(),
                secondLedger.getOffloadContext().getUidLsb());

        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        int i = 0;
        for (Entry e : cursor.readEntries(10)) {
            Assert.assertEquals(new String(e.getData()), "entry-" + i++);
        }
        // For offloaded first and not deleted ledgers, they should be read from bookkeeper.
        verify(offloader, never())
                .readOffloaded(anyLong(), (UUID) any(), anyMap());

        // Delete offladed message from bookkeeper
        assertEventuallyTrue(() -> bkc.getLedgers().contains(firstLedger.getLedgerId()));
        assertEventuallyTrue(() -> bkc.getLedgers().contains(secondLedger.getLedgerId()));
        clock.advance(6, TimeUnit.MINUTES);
        CompletableFuture<Void> promise = new CompletableFuture<>();
        ledger.internalTrimConsumedLedgers(promise);
        promise.join();

        // assert bk ledger is deleted
        assertEventuallyTrue(() -> !bkc.getLedgers().contains(firstLedger.getLedgerId()));
        assertEventuallyTrue(() -> !bkc.getLedgers().contains(secondLedger.getLedgerId()));
        Assert.assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isBookkeeperDeleted());
        Assert.assertTrue(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isBookkeeperDeleted());

        if (offloadTypeAppendable.equals(offloadType)) {
            config.setLedgerOffloader(new NonAppendableLedgerOffloader(offloader));
        }

        for (Entry e : cursor.readEntries(10)) {
            Assert.assertEquals(new String(e.getData()), "entry-" + i++);
        }

        // Ledgers deleted from bookkeeper, now should read from offloader
        verify(offloader, atLeastOnce())
                .readOffloaded(anyLong(), (UUID) any(), anyMap());
        verify(offloader).readOffloaded(anyLong(), eq(secondLedgerUUID), anyMap());

        // Verify: the ledger offloaded will be trimmed after if no backlog.
        while (cursor.hasMoreEntries()) {
            cursor.readEntries(1);
        }
        config.setRetentionTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionSizeInMB(0);
        CompletableFuture<Void> trimFuture = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimFuture);
        trimFuture.join();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(offloader.offloads.size() <= 1);
            assertTrue(ledger.ledgers.size() <= 1);
        });

        // cleanup.
        ledger.delete();
    }



    @Test
    public void testReadTerminatedFinalLedgerDeletedFromBookkeeper() throws Exception {
        MockLedgerOffloader offloader = spy(MockLedgerOffloader.class);
        MockClock clock = new MockClock();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(300000L);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        config.setClock(clock);

        String ledgerName = "terminated_final_ledger_read";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        for (int i = 0; i < 15; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        Position lastPosition = ledger.terminate();
        long finalLedgerId = lastPosition.getLedgerId();
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        assertEquals(ledger.offloadPrefix(lastPosition), lastPosition.getNext());
        LedgerInfo finalLedger = ledger.getLedgersInfo().get(finalLedgerId);
        assertTrue(finalLedger.getOffloadContext().isComplete());
        UUID finalLedgerUUID = new UUID(finalLedger.getOffloadContext().getUidMsb(),
                finalLedger.getOffloadContext().getUidLsb());

        // Delete the offloaded ledgers from bookkeeper, the final one included
        clock.advance(6, TimeUnit.MINUTES);
        CompletableFuture<Void> promise = new CompletableFuture<>();
        ledger.internalTrimConsumedLedgers(promise);
        promise.join();
        assertTrue(ledger.getLedgersInfo().get(finalLedgerId).getOffloadContext().isBookkeeperDeleted());
        assertEventuallyTrue(() -> !bkc.getLedgers().contains(finalLedgerId));

        // The final ledger is read from the offloader
        assertReadsAllEntries(ledger, 15);
        verify(offloader).readOffloaded(eq(finalLedgerId), eq(finalLedgerUUID), anyMap());

        // And it is still part of the managed ledger once reloaded
        ledger.close();
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(ledgerName, config);
        assertTrue(reopened.isTerminated());
        assertEquals(reopened.getLastConfirmedEntry(), lastPosition);
        assertTrue(reopened.getLedgersInfo().containsKey(finalLedgerId));
        assertEquals(reopened.getNumberOfEntries(), 15);
        assertReadsAllEntries(reopened, 15);
        verify(offloader, times(2)).readOffloaded(eq(finalLedgerId), eq(finalLedgerUUID), anyMap());

        CompletableFuture<Void> trimAfterReload = new CompletableFuture<>();
        reopened.internalTrimConsumedLedgers(trimAfterReload);
        trimAfterReload.join();
        assertTrue(reopened.getLedgersInfo().containsKey(finalLedgerId));

        // Without a ledger to write to, a read error and the close must still release the read handles
        assertNull(reopened.currentLedger);
        long firstLedgerId = reopened.getLedgersInfo().firstKey();
        reopened.invalidateLedgerHandle(reopened.getLedgerHandle(firstLedgerId).get());
        assertNull(reopened.ledgerCache.get(firstLedgerId));
        reopened.getLedgerHandle(finalLedgerId).get();
        assertFalse(reopened.ledgerCache.isEmpty());
        reopened.close();
        assertTrue(reopened.ledgerCache.isEmpty());
        assertThat(offloader.openedReadHandles.get()).isZero();
    }

    @Test(timeOut = 30000)
    public void testFailedTerminationKeepsFinalLedgerInBookKeeper() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        MockClock clock = new MockClock();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        config.setClock(clock);

        String ledgerName = "failed_termination_offload";
        long finalLedgerId;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            long firstLedgerId = ledger.addEntry("entry-0".getBytes(UTF_8)).getLedgerId();
            ledger.addEntry("entry-1".getBytes(UTF_8));
            Position lastPosition = ledger.addEntry("entry-2".getBytes(UTF_8));
            finalLedgerId = lastPosition.getLedgerId();
            assertThat(finalLedgerId).isNotEqualTo(firstLedgerId);

            metadataStore.failConditional(new MetadataStoreException("injected termination metadata failure"),
                    (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledgerName));
            assertThatThrownBy(ledger::terminate).isInstanceOf(ManagedLedgerException.class)
                    .hasRootCauseMessage("injected termination metadata failure");
            assertThat(factory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
            assertThat(ledger.getLastConfirmedEntry()).isEqualTo(lastPosition);

            assertThat(ledger.offloadPrefix(lastPosition)).isEqualTo(PositionFactory.create(finalLedgerId, 0));
            assertThat(offloader.offloadedLedgers()).containsExactly(firstLedgerId);

            offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
            CompletableFuture<Position> automaticOffload = new CompletableFuture<>();
            ledger.maybeOffloadInBackground(automaticOffload);
            automaticOffload.get(5, TimeUnit.SECONDS);
            assertThat(offloader.offloadedLedgers()).containsExactly(firstLedgerId);

            clock.advance(1, TimeUnit.MINUTES);
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trimmed);
            trimmed.get(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(firstLedgerId));
            assertThat(bkc.getLedgers()).contains(finalLedgerId);
            assertThat(factory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
        } finally {
            ledger.close();
        }

        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            assertThat(reopened.isTerminated()).isFalse();
            assertThat(reopened.getLedgersInfo()).containsKey(finalLedgerId);
            assertReadsAllEntries(reopened, 3);
        } finally {
            reopened.close();
        }
    }

    @DataProvider(name = "recoveryInterceptor")
    public Object[][] recoveryInterceptor() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "recoveryInterceptor")
    public void testRecoverOffloadedTailAfterEmptyLedgerRolloverAndFailedTermination(boolean withInterceptor)
            throws Exception {
        MockClock clock = new MockClock();
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(1);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        config.setLedgerOffloader(offloader);
        config.setClock(clock);

        String ledgerName = "offloaded_tail_after_empty_rollover_" + withInterceptor;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            long retainedLedgerId = ledger.addEntry("entry-0".getBytes(UTF_8)).getLedgerId();
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                    ledger.getCurrentLedger().getId() != retainedLedgerId
                            && ledger.getState() == ManagedLedgerImpl.State.LedgerOpened);
            ledger.offloadPrefix(PositionFactory.create(ledger.getCurrentLedger().getId(), 0));
            clock.advance(1, TimeUnit.SECONDS);
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.trimConsumedLedgersInBackground(false, trimmed);
            trimmed.get(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> !bkc.getLedgers().contains(retainedLedgerId));

            // Let the failed first append close the empty ledger, then hold the replacement ledger creation.
            bkc.addEntryFailAfter(0, BKException.Code.WriteException);
            CompletableFuture<Void> createLedger = bkc.promiseAfter(1);
            try {
                ledger.asyncAddEntry("unwritten".getBytes(UTF_8), mock(AsyncCallbacks.AddEntryCallback.class), null);
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> createLedger.getNumberOfDependents() > 0);

                metadataStore.failConditional(new MetadataStoreException("injected termination failure"),
                        (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                                && path.equals("/managed-ledgers/" + ledgerName));
                assertThatThrownBy(ledger::terminate).isInstanceOf(ManagedLedgerException.class)
                        .hasRootCauseMessage("injected termination failure");
                ledger.setProperty("key", "value");
            } finally {
                createLedger.completeExceptionally(new BKException.BKNotEnoughBookiesException());
            }
        } finally {
            ledger.close();
        }

        ManagedLedgerInterceptor interceptor = mock(ManagedLedgerInterceptor.class);
        if (withInterceptor) {
            doAnswer(invocation -> {
                LastEntryHandle handle = invocation.getArgument(1);
                return handle.readLastEntryAsync().thenAccept(lastEntry ->
                        assertThat(lastEntry.orElseThrow().getDataAndRelease()).isEqualTo("entry-0".getBytes(UTF_8)));
            }).when(interceptor).onManagedLedgerLastLedgerInitialize(eq(ledgerName), any());
            config.setManagedLedgerInterceptor(interceptor);
        }
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            if (withInterceptor) {
                verify(interceptor).onManagedLedgerLastLedgerInitialize(eq(ledgerName), any());
            } else {
                assertThat(offloader.openedReadHandles.get()).isZero();
            }
            assertThat(reopened.getProperties()).containsEntry("key", "value");
            assertThat(reopened.isTerminated()).isFalse();
            reopened.addEntry("entry-1".getBytes(UTF_8));
            assertReadsAllEntries(reopened, 2);
        } finally {
            reopened.close();
        }
        assertThat(offloader.openedReadHandles.get()).isZero();
    }

    @Test(timeOut = 30000)
    public void testMigrateTerminatedFinalLedgerDeletedFromBookkeeper() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        MockClock clock = new MockClock();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(300000L);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        config.setClock(clock);

        String ledgerName = "terminated_final_ledger_migration";
        Position lastPosition;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            for (int i = 0; i < 5; i++) {
                ledger.addEntry(("entry-" + i).getBytes(UTF_8));
            }
            lastPosition = ledger.terminate();
            assertThat(ledger.offloadPrefix(lastPosition)).isEqualTo(lastPosition.getNext());

            clock.advance(6, TimeUnit.MINUTES);
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trimmed);
            trimmed.get(5, TimeUnit.SECONDS);
            long finalLedgerId = lastPosition.getLedgerId();
            assertThat(ledger.getLedgersInfo().get(finalLedgerId).getOffloadContext().isBookkeeperDeleted()).isTrue();
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(finalLedgerId));
        } finally {
            ledger.close();
        }

        // Recovery has a durable terminated position but no BookKeeper handle to close for migration.
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            assertThat(reopened.currentLedger).isNull();
            assertThat(reopened.isTerminated()).isTrue();
            assertThat(reopened.isMigrated()).isFalse();
            assertThat(reopened.asyncMigrate().get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(reopened.isMigrated()).isTrue();

            ManagedLedgerInfo migratedInfo = factory.getManagedLedgerInfo(ledgerName);
            assertThat(migratedInfo.properties).containsEntry("migrated", "true");
            assertThat(migratedInfo.terminatedPosition.ledgerId).isEqualTo(lastPosition.getLedgerId());
            assertThat(migratedInfo.terminatedPosition.entryId).isEqualTo(lastPosition.getEntryId());

            assertThat(reopened.asyncMigrate().get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(factory.getManagedLedgerInfo(ledgerName).version).isEqualTo(migratedInfo.version);
        } finally {
            reopened.close();
        }

        ManagedLedgerImpl migrated = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try {
            assertThat(migrated.currentLedger).isNull();
            assertThat(migrated.isMigrated()).isTrue();
            assertThat(migrated.isTerminated()).isTrue();
            assertThat(migrated.getLastConfirmedEntry()).isEqualTo(lastPosition);
            assertThat(migrated.getProperties()).containsEntry("migrated", "true");
            assertThat(migrated.asyncMigrate().get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertReadsAllEntries(migrated, 5);
        } finally {
            migrated.close();
        }
        assertThat(offloader.openedReadHandles.get()).isZero();
    }

    private static void assertReadsAllEntries(ManagedLedgerImpl ledger, int numberOfEntries) throws Exception {
        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        int i = 0;
        while (i < numberOfEntries) {
            for (Entry e : cursor.readEntries(numberOfEntries)) {
                try {
                    assertEquals(new String(e.getData()), "entry-" + i++);
                } finally {
                    e.release();
                }
            }
        }
        assertFalse(cursor.hasMoreEntries());
    }

    @Test
    public void testSkipOffloadIfReadOnly() throws Exception {
        LedgerOffloader ol = new NonAppendableLedgerOffloader(spy(MockLedgerOffloader.class));
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(ol);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException mle) {
            assertTrue(mle.getMessage().contains("does not support offload"));
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        Assert.assertFalse(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        Assert.assertFalse(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isComplete());
        Assert.assertFalse(ledger.getLedgersInfoAsList().get(2).getOffloadContext().isComplete());

        // cleanup.
        ledger.delete();
    }

    private static class SeekTestOffloader extends MockLedgerOffloader {
        private final ConcurrentLinkedQueue<MockOffloadReadHandle> copies = new ConcurrentLinkedQueue<>();

        CompletableFuture<ReadHandle> trackCopy(MockOffloadReadHandle copy) {
            copies.add(copy);
            return CompletableFuture.completedFuture(copy);
        }

        @Override
        public void close() {
            copies.forEach(handle -> handle.entries.forEach(ByteBuf::release));
            offloads.values().forEach(handle -> ((MockOffloadReadHandle) handle).entries.forEach(ByteBuf::release));
        }
    }

    static final class IndexedOffloader extends SeekTestOffloader {
        final AtomicInteger indexLookups = new AtomicInteger();
        volatile PulsarMockReadHandleInterceptor readInterceptor;
        private final List<Long> offloadedReads = Collections.synchronizedList(new ArrayList<>());
        private final int indexInterval;

        IndexedOffloader(int indexInterval) {
            this.indexInterval = indexInterval;
        }

        @SneakyThrows
        @Override
        public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                           Map<String, String> offloadDriverMetadata) {
            return trackCopy(new MockOffloadReadHandle(offloads.get(uuid)) {
                @Override
                public long getIndexedEntryIdFloor(long entryId) {
                    indexLookups.incrementAndGet();
                    return entryId - entryId % indexInterval;
                }

                @Override
                public long getIndexedEntryIdCeiling(long entryId) {
                    long ceiling = entryId + (indexInterval - entryId % indexInterval) % indexInterval;
                    return ceiling <= getLastAddConfirmed() ? ceiling : -1;
                }

                @Override
                public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
                    offloadedReads.add(firstEntry);
                    var interceptor = readInterceptor;
                    var read = super.readAsync(firstEntry, lastEntry);
                    return interceptor == null ? read : read.thenCompose(data ->
                            interceptor.interceptReadAsync(ledgerId, firstEntry, lastEntry, data));
                }
            });
        }
    }

    @DataProvider(name = "positionFinders")
    public Object[][] positionFinders() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "positionFinders")
    public void testFindPositionProbesIndexedEntriesOfOffloadedLedgers(boolean seek) throws Exception {
        final int indexInterval = 10;
        @Cleanup
        IndexedOffloader offloader = new IndexedOffloader(indexInterval);
        List<Long> offloadedReads = offloader.offloadedReads;
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(100);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int numEntries = 250;
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < numEntries; i++) {
            positions.add(ledger.addEntry(Integer.toString(i).getBytes()));
        }
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertThat(ledger.getLedgersInfoAsList()).hasSize(3);
        assertThat(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete()).isTrue();
        assertThat(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isComplete()).isTrue();

        Range<Position> effectiveRange = Range.closed(positions.get(0), positions.get(numEntries - 1));
        for (int target = 1; target < numEntries; target++) {
            final int value = target;
            offloadedReads.clear();
            if (seek) {
                SeekResult result = ledger.asyncFindSeekPosition(Range.all(),
                        entry -> Integer.parseInt(new String(entry.getData(), UTF_8)) >= value)
                        .get(5, TimeUnit.SECONDS);
                assertThat(result).as("match for target %d", target)
                        .isEqualTo(new SeekResult.Matched(positions.get(target), effectiveRange));
                assertThat(result.seekPosition()).contains(positions.get(target));
            } else {
                Position found = ledger.asyncFindPosition(
                        entry -> Integer.parseInt(new String(entry.getDataAndRelease())) < value)
                        .get(5, TimeUnit.SECONDS);
                assertThat(found).as("position found for target %d", target).isEqualTo(positions.get(target));
            }
            if (target == 1) {
                // The first search starts with a cold cache. Entry zero alone would prove no index use.
                assertThat(offloader.indexLookups.get()).isPositive();
                assertThat(offloadedReads).anyMatch(id -> id > 0 && id % indexInterval == 0);
            }
            // Only the last steps of the search, around a single data block, read entries that are not indexed:
            // at most ceil(log2(indexInterval)) + 2 probes. Without probing indexed entries, it would be up to 9.
            long unindexedReads = offloadedReads.stream().filter(entryId -> entryId % indexInterval != 0).count();
            assertThat(unindexedReads).as("unindexed offloaded entries read for target %d: %s", target, offloadedReads)
                    .isLessThanOrEqualTo(6);
        }
    }

    @DataProvider
    public Object[][] closedOffloadHandles() {
        return new Object[][] {{false, 1}, {true, 1}, {true, 2}};
    }

    @Test(dataProvider = "closedOffloadHandles")
    public void testFindSeekPositionRetriesClosedOffloadHandles(boolean cacheEnabled, int closedHandles)
            throws Exception {
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(cacheEnabled ? 1024 * 1024 : 0);
        AtomicLong secondLedger = new AtomicLong(-1);
        AtomicInteger attempts = new AtomicInteger();
        OffloadReadHandleClosedException closed = new OffloadReadHandleClosedException();
        @Cleanup
        MockLedgerOffloader offloader = new SeekTestOffloader() {
            @SneakyThrows
            @Override
            public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                               Map<String, String> offloadDriverMetadata) {
                if (ledgerId == secondLedger.get() && attempts.incrementAndGet() <= closedHandles) {
                    // The spy shares the original offload's buffers and owns no copies.
                    ReadHandle expired = spy(offloads.get(uuid));
                    doReturn(CompletableFuture.failedFuture(closed)).when(expired).readAsync(anyLong(), anyLong());
                    return CompletableFuture.completedFuture(expired);
                }
                return trackCopy(new VerifyClosingReadHandle(offloads.get(uuid)));
            }
        };
        @Cleanup
        ManagedLedgerImpl ledger = openLedgerWithOffloadedEntries(offloader, 250);
        secondLedger.set(ledger.getLedgersInfoAsList().get(1).getLedgerId());
        Predicate<Entry> reached = entry -> Integer.parseInt(new String(entry.getData(), UTF_8)) >= 150;
        AtomicReference<Range<Position>> retryRange = new AtomicReference<>();
        SeekResult result = ledger.asyncFindSeekPosition(Range.all(), reached).exceptionallyCompose(error -> {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (cause instanceof FindPositionException failure
                    && failure.getStage() == FindPositionException.Stage.READ
                    && failure.getCause() instanceof OffloadReadHandleClosedException) {
                // The cache can reopen the handle once before the caller sees a failed probe.
                assertThat(attempts.get()).isEqualTo(cacheEnabled ? 2 : 1);
                assertThat(failure.getCause()).isSameAs(closed);
                assertThat(failure.getFailedAt().getLedgerId()).isEqualTo(secondLedger.get());
                assertThat(failure.getRemaining().contains(failure.getFailedAt())).isTrue();
                retryRange.set(failure.getRemaining());
                return ledger.asyncFindSeekPosition(failure.getRemaining(), reached);
            }
            return CompletableFuture.failedFuture(error);
        }).get(5, TimeUnit.SECONDS);
        assertThat(attempts.get()).isEqualTo(closedHandles + 1);
        Range<Position> expectedRange;
        if (cacheEnabled && closedHandles == 1) {
            assertThat(retryRange.get()).isNull();
            expectedRange = Range.closed(ledger.getFirstPosition().getNext(), ledger.getLastConfirmedEntry());
        } else {
            assertThat(retryRange.get()).isNotNull();
            expectedRange = retryRange.get();
        }
        assertThat(result).isEqualTo(new SeekResult.Matched(PositionFactory.create(secondLedger.get(), 50),
                expectedRange));
    }

    @Test
    public void testFindNewestMatchingFailsOnceWhenOffloadedLedgerCannotBeOpened() throws Exception {
        AtomicLong failingLedgerId = new AtomicLong(-1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
            @Override
            public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                               Map<String, String> offloadDriverMetadata) {
                if (ledgerId == failingLedgerId.get()) {
                    // e.g. the index of the offloaded ledger is missing from the tiered storage
                    return CompletableFuture.failedFuture(new BKException.BKNoSuchLedgerExistsException());
                }
                return super.readOffloaded(ledgerId, uuid, offloadDriverMetadata);
            }
        };
        ManagedLedgerImpl ledger = openLedgerWithOffloadedEntries(offloader, 250);
        failingLedgerId.set(ledger.getLedgersInfoAsList().get(1).getLedgerId());

        // The search opens the second offloaded ledger to choose a probe in it
        CountingFindEntryCallback callback = new CountingFindEntryCallback();
        ledger.newNonDurableCursor(PositionFactory.EARLIEST).asyncFindNewestMatching(
                ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                entry -> Integer.parseInt(new String(entry.getDataAndRelease())) < 150, callback, null, true);

        callback.awaitCalled();
        assertThat(callback.failures.get()).as("reported failures").isEqualTo(1);
        assertThat(callback.completions.get()).as("reported completions").isZero();
        ledger.close();
    }

    @Test
    public void testAsyncFindPositionFailsWhenOffloadedLedgerCannotBeOpened() throws Exception {
        AtomicLong failingLedgerId = new AtomicLong(-1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
            @Override
            public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                               Map<String, String> offloadDriverMetadata) {
                if (ledgerId == failingLedgerId.get()) {
                    return CompletableFuture.failedFuture(new BKException.BKNoSuchLedgerExistsException());
                }
                return super.readOffloaded(ledgerId, uuid, offloadDriverMetadata);
            }
        };
        ManagedLedgerImpl ledger = openLedgerWithOffloadedEntries(offloader, 250);
        failingLedgerId.set(ledger.getLedgersInfoAsList().get(1).getLedgerId());

        // A failed probe read must fail the future, not complete it with null:
        // admin callers map null to "not found" or dereference it.
        CompletableFuture<Position> future = ledger.asyncFindPosition(
                entry -> Integer.parseInt(new String(entry.getDataAndRelease())) < 150);
        assertThatThrownBy(future::get).hasCauseInstanceOf(ManagedLedgerException.class);
        ledger.close();
    }

    @Test
    public void testFindNewestMatchingFailsWhenProbeFailsAfterHandleOpenedAsynchronously() throws Exception {
        ManagedLedgerImpl ledger = spy(openLedgerWithOffloadedEntries(new MockLedgerOffloader(), 250));
        CompletableFuture<long[]> indexedEntryIds = new CompletableFuture<>();
        doReturn(indexedEntryIds).when(ledger).getIndexedEntryIdsAround(any());
        AtomicInteger reads = new AtomicInteger();
        doAnswer(invocation -> {
            // The first and last entries are read before the search chooses its first probe
            if (reads.incrementAndGet() <= 2) {
                return invocation.callRealMethod();
            }
            throw new IllegalStateException("read failure");
        }).when(ledger).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());

        CountingFindEntryCallback callback = startFindNewestMatching(ledger);
        // The read handle opens after the probe was chosen, so the search continues in a callback of its future
        verify(ledger, timeout(10_000)).getIndexedEntryIdsAround(any());
        indexedEntryIds.complete(null);

        callback.awaitCalled();
        assertThat(callback.failures.get()).as("reported failures").isEqualTo(1);
        assertThat(callback.completions.get()).as("reported completions").isZero();
        ledger.close();
    }

    @Test
    public void testFindNewestMatchingReportsOnlyTheFirstOutcome() throws Exception {
        ManagedLedgerImpl ledger = spy(openLedgerWithOffloadedEntries(new MockLedgerOffloader(), 250));
        CompletableFuture<long[]> indexedEntryIds = new CompletableFuture<>();
        doReturn(indexedEntryIds).when(ledger).getIndexedEntryIdsAround(any());
        AtomicInteger reads = new AtomicInteger();
        doAnswer(invocation -> {
            if (reads.incrementAndGet() <= 2) {
                return invocation.callRealMethod();
            }
            // The read reports its failure, which completes the search, and then throws
            ReadEntryCallback readCallback = invocation.getArgument(1);
            readCallback.readEntryFailed(new ManagedLedgerException("read failure"), invocation.getArgument(2));
            throw new IllegalStateException("failure after the search completed");
        }).when(ledger).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());

        CountingFindEntryCallback callback = startFindNewestMatching(ledger);
        verify(ledger, timeout(10_000)).getIndexedEntryIdsAround(any());
        indexedEntryIds.complete(null);

        callback.awaitCalled();
        assertThat(callback.failures.get()).as("reported failures").isEqualTo(1);
        assertThat(callback.completions.get()).as("reported completions").isZero();
        ledger.close();
    }

    private static CountingFindEntryCallback startFindNewestMatching(ManagedLedgerImpl ledger) {
        CountingFindEntryCallback callback = new CountingFindEntryCallback();
        Position firstPosition = PositionFactory.create(ledger.getLedgersInfoAsList().get(0).getLedgerId(), 0);
        new OpFindNewest(ledger, firstPosition, entry -> Integer.parseInt(new String(entry.getDataAndRelease())) < 150,
                ledger.getNumberOfEntries() - 1, callback, null).find();
        return callback;
    }

    private ManagedLedgerImpl openLedgerWithOffloadedEntries(LedgerOffloader offloader, int numEntries)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(100);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        for (int i = 0; i < numEntries; i++) {
            ledger.addEntry(Integer.toString(i).getBytes());
        }
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertThat(ledger.getLedgersInfoAsList()).hasSize(3);
        assertThat(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isComplete()).isTrue();
        return ledger;
    }

    /**
     * Counts the outcomes reported to a search callback, and keeps checking for a while after the first one, so that
     * a second outcome reported later is counted too.
     */
    private static class CountingFindEntryCallback implements AsyncCallbacks.FindEntryCallback {
        private final AtomicInteger completions = new AtomicInteger();
        private final AtomicInteger failures = new AtomicInteger();

        @Override
        public void findEntryComplete(Position position, Object ctx) {
            completions.incrementAndGet();
        }

        @Override
        public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                    Object ctx) {
            failures.incrementAndGet();
        }

        void awaitCalled() {
            Awaitility.await().until(() -> completions.get() + failures.get() > 0);
            // A second outcome would be reported shortly after the first one
            Awaitility.await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2))
                    .until(() -> completions.get() + failures.get() == 1);
        }
    }

    static class MockLedgerOffloader implements LedgerOffloader {
        ConcurrentHashMap<UUID, ReadHandle> offloads = new ConcurrentHashMap<UUID, ReadHandle>();


        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create("S3", "", "", "",
                null, null,
                null, null,
                OffloadPoliciesImpl.DEFAULT_MAX_BLOCK_SIZE_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_READ_BUFFER_SIZE_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS,
                OffloadPoliciesImpl.DEFAULT_OFFLOADED_READ_PRIORITY);

        Set<Long> offloadedLedgers() {
            return offloads.values().stream().map(ReadHandle::getId).collect(Collectors.toSet());
        }


        @Override
        public String getOffloadDriverName() {
            return "mock";
        }

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger,
                                               UUID uuid,
                                               Map<String, String> extraMetadata) {
            // Read asynchronously: offload runs on a thread of the mock BookKeeper's executor, which also completes
            // the reads, so a blocking read here would wait for its own thread
            return ledger.readAsync(0, ledger.getLastAddConfirmed()).thenAccept(entries -> {
                try (entries) {
                    offloads.put(uuid, new MockOffloadReadHandle(ledger, entries));
                }
            });
        }

        @SneakyThrows
        @Override
        public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                           Map<String, String> offloadDriverMetadata) {
            return CompletableFuture.completedFuture(new VerifyClosingReadHandle(offloads.get(uuid)));
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid,
                                                       Map<String, String> offloadDriverMetadata) {
            offloads.remove(uuid);
            return CompletableFuture.completedFuture(null);
        };

        @Override
        public OffloadPoliciesImpl getOffloadPolicies() {
            return offloadPolicies;
        }

        @Override
        public void close() {

        }

        private final AtomicInteger openedReadHandles = new AtomicInteger(0);

        @SuppressWarnings("try")
        class VerifyClosingReadHandle extends MockOffloadReadHandle {
            VerifyClosingReadHandle(ReadHandle toCopy) throws Exception {
                super(toCopy);
                openedReadHandles.incrementAndGet();
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                openedReadHandles.decrementAndGet();
                return super.closeAsync();
            }
        }
    }

    @SuppressWarnings("try")
    static class MockOffloadReadHandle implements ReadHandle, OffloadedLedgerHandle {
        final long id;
        final List<ByteBuf> entries = new ArrayList<>();
        final LedgerMetadata metadata;
        long lastAccessTimestamp = System.currentTimeMillis();

        MockOffloadReadHandle(ReadHandle toCopy) throws Exception {
            this(toCopy, toCopy.read(0, toCopy.getLastAddConfirmed()), true);
        }

        MockOffloadReadHandle(ReadHandle toCopy, LedgerEntries entries) {
            this(toCopy, entries, false);
        }

        private MockOffloadReadHandle(ReadHandle toCopy, LedgerEntries entries, boolean closeEntries) {
            id = toCopy.getId();
            for (LedgerEntry e : entries) {
                this.entries.add(e.getEntryBuffer().retainedSlice());
            }
            if (closeEntries) {
                entries.close();
            }
            metadata = new MockMetadata(toCopy.getLedgerMetadata());
        }

        @Override
        public long getId() {
            return id;
        }

        @Override
        public LedgerMetadata getLedgerMetadata() {
            return metadata;
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
            List<LedgerEntry> readEntries = new ArrayList<>();
            for (long eid = firstEntry; eid <= lastEntry; eid++) {
                ByteBuf buf = entries.get((int) eid).retainedSlice();
                readEntries.add(LedgerEntryImpl.create(id, eid, buf.readableBytes(), buf));
            }
            return CompletableFuture.completedFuture(LedgerEntriesImpl.create(readEntries));
        }

        @Override
        public CompletableFuture<LedgerEntries> readUnconfirmedAsync(long firstEntry, long lastEntry) {
            return readAsync(firstEntry, lastEntry);
        }

        @Override
        public CompletableFuture<Long> readLastAddConfirmedAsync() {
            return unsupported();
        }

        @Override
        public CompletableFuture<Long> tryReadLastAddConfirmedAsync() {
            return unsupported();
        }

        @Override
        public long getLastAddConfirmed() {
            return entries.size() - 1;
        }

        @Override
        public long getLength() {
            return metadata.getLength();
        }

        @Override
        public boolean isClosed() {
            return metadata.isClosed();
        }

        @Override
        public CompletableFuture<LastConfirmedAndEntry> readLastAddConfirmedAndEntryAsync(long entryId,
                                                                                          long timeOutInMillis,
                                                                                          boolean parallel) {
            return unsupported();
        }

        private <T> CompletableFuture<T> unsupported() {
            CompletableFuture<T> future = new CompletableFuture<>();
            future.completeExceptionally(new UnsupportedOperationException());
            return future;
        }

        @Override
        public long lastAccessTimestamp() {
            return lastAccessTimestamp;
        }

        public void setLastAccessTimestamp(long lastAccessTimestamp) {
            this.lastAccessTimestamp = lastAccessTimestamp;
        }
    }

    static class MockMetadata implements LedgerMetadata {
        private final int ensembleSize;
        private final int writeQuorumSize;
        private final int ackQuorumSize;
        private final long lastEntryId;
        private final long length;
        private final DigestType digestType;
        private final long ctime;
        private final boolean isClosed;
        private final int metadataFormatVersion;
        private final State state;
        private final byte[] password;
        private final Map<String, byte[]> customMetadata;
        private final long ledgerId;
        MockMetadata(LedgerMetadata toCopy) {
            ledgerId = toCopy.getLedgerId();
            ensembleSize = toCopy.getEnsembleSize();
            writeQuorumSize = toCopy.getWriteQuorumSize();
            ackQuorumSize = toCopy.getAckQuorumSize();
            lastEntryId = toCopy.getLastEntryId();
            length = toCopy.getLength();
            digestType = toCopy.getDigestType();
            ctime = toCopy.getCtime();
            isClosed = toCopy.isClosed();
            metadataFormatVersion = toCopy.getMetadataFormatVersion();
            state = toCopy.getState();
            password = Arrays.copyOf(toCopy.getPassword(), toCopy.getPassword().length);
            customMetadata = Map.copyOf(toCopy.getCustomMetadata());
        }

        @Override
        public long getLedgerId() {
            return ledgerId;
        }

        @Override
        public boolean hasPassword() {
            return true;
        }

        @Override
        public State getState() {
            return state;
        }

        @Override
        public int getMetadataFormatVersion() {
            return metadataFormatVersion;
        }

        @Override
        public long getCToken() {
            return 0;
        }

        @Override
        public int getEnsembleSize() {
            return ensembleSize;
        }

        @Override
        public int getWriteQuorumSize() {
            return writeQuorumSize;
        }

        @Override
        public int getAckQuorumSize() {
            return ackQuorumSize;
        }

        @Override
        public long getLastEntryId() {
            return lastEntryId;
        }

        @Override
        public long getLength() {
            return length;
        }

        @Override
        public DigestType getDigestType() {
            return digestType;
        }

        @Override
        public byte[] getPassword() {
            return password;
        }

        @Override
        public long getCtime() {
            return ctime;
        }

        @Override
        public boolean isClosed() {
            return isClosed;
        }

        @Override
        public Map<String, byte[]> getCustomMetadata() {
            return customMetadata;
        }

        @Override
        public List<BookieId> getEnsembleAt(long entryId) {
            throw new UnsupportedOperationException("Pulsar shouldn't look at this");
        }

        @Override
        public NavigableMap<Long, ? extends List<BookieId>> getAllEnsembles() {
            throw new UnsupportedOperationException("Pulsar shouldn't look at this");
        }

        @Override
        public String toSafeString() {
            return toString();
        }
    }
}
