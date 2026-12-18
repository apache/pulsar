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
package org.apache.bookkeeper.mledger.offload.filesystem.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LastConfirmedAndEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.io.MapFile;
import org.apache.hadoop.util.Progressable;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.assertj.core.api.ThrowableAssertAlternative;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Failure paths of the file system offloader: when writing an entry or closing the MapFile fails, the offload must
 * fail and the writer must still be released.
 */
public class FileSystemOffloaderFailureTest {
    private static final String INDEX_CLOSE_FAILURE = "Injected failure when closing the index file";
    private static final String DATA_CLOSE_FAILURE = "Injected failure when closing the data file";
    private static final int APPEND_FAILURE_ENTRIES = 2000;

    private OrderedScheduler scheduler;
    private OrderedExecutor bkExecutor;
    private File baseDir;

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("offloader").build();
        // The mock BookKeeper client needs an OrderedExecutor (not an OrderedScheduler) as its main worker pool.
        bkExecutor = OrderedExecutor.newBuilder().numThreads(1).name("offloader-bk").build();
        baseDir = Files.createTempDirectory("offload-failure").toFile();
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (bkExecutor != null) {
            bkExecutor.shutdownNow();
        }
        if (baseDir != null) {
            FileUtil.fullyDelete(baseDir);
        }
    }

    @BeforeMethod(alwaysRun = true)
    public void resetFileSystemState() {
        FailingAppendFileSystem.reset();
    }

    /**
     * Closing the index file fails with an {@link IOException}. This exercises the try-with-resources close of
     * the MapFile writer in {@code LedgerReader.run()} and asserts the offload fails, records a write-to-storage
     * error and an offload error.
     */
    @Test
    public void testOffloadFailsWhenClosingIndexFileFails() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, 10, 100);

        LedgerOffloaderStats offloaderStats = mock(LedgerOffloaderStats.class);
        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(IndexCloseFailingFileSystem.class), scheduler, offloaderStats);

        String managedLedgerName = TopicName.get("testOffloadFailsWhenClosingIndexFileFails")
                .getPersistenceNamingEncoding();
        CompletableFuture<Void> offloadFuture = offloader.offload(readHandle, UUID.randomUUID(),
                Map.of("ManagedLedgerName", managedLedgerName));

        assertOffloadFails(offloadFuture, "offload must fail when the index file fails to close")
                .isInstanceOf(IOException.class)
                .withMessage(INDEX_CLOSE_FAILURE);
        String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        verify(offloaderStats).recordWriteToStorageError(topicName);
        verify(offloaderStats).recordOffloadError(topicName);
    }

    /**
     * Closing the data file fails with an {@link IOException}. MapFile.Writer closes the data file before the
     * index file, so this covers a close failure at the other point in the writer close: the offload must fail
     * and record a write-to-storage error.
     */
    @Test
    public void testOffloadFailsWhenClosingDataFileFails() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, 10, 100);

        LedgerOffloaderStats offloaderStats = mock(LedgerOffloaderStats.class);
        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(DataCloseFailingFileSystem.class), scheduler, offloaderStats);

        String managedLedgerName = TopicName.get("testOffloadFailsWhenClosingDataFileFails")
                .getPersistenceNamingEncoding();
        CompletableFuture<Void> offloadFuture = offloader.offload(readHandle, UUID.randomUUID(),
                Map.of("ManagedLedgerName", managedLedgerName));

        assertOffloadFails(offloadFuture, "offload must fail when the data file fails to close")
                .isInstanceOf(IOException.class)
                .withMessage(DATA_CLOSE_FAILURE);
        String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        verify(offloaderStats).recordWriteToStorageError(topicName);
        verify(offloaderStats).recordOffloadError(topicName);
    }

    /**
     * Writing an entry fails with an {@link IOException} in the writer task. This exercises the failure path
     * before the end of the offload and asserts the offload fails, but the writer is still released: both the
     * data and index files are closed.
     */
    @Test
    public void testWriterIsClosedWhenAppendFails() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, APPEND_FAILURE_ENTRIES, 100);

        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(FailingAppendFileSystem.class), scheduler, mock(LedgerOffloaderStats.class));

        String managedLedgerName = TopicName.get("testWriterIsClosedWhenAppendFails")
                .getPersistenceNamingEncoding();
        assertOffloadFails(offloader.offload(readHandle, UUID.randomUUID(),
                        Map.of("ManagedLedgerName", managedLedgerName)),
                "offload must fail when an entry cannot be written")
                .isInstanceOf(IOException.class);

        assertThat(FailingAppendFileSystem.isDataClosed())
                .describedAs("the data file must be closed even when an append fails")
                .isTrue();
        assertThat(FailingAppendFileSystem.isIndexClosed())
                .describedAs("the index file must be closed even when an append fails")
                .isTrue();
    }

    /**
     * The writer task throws a runtime exception while writing. This exercises the non-IOException failure
     * path in FileSystemWriter and asserts the offload fails, but the failure is not recorded as a
     * write-to-storage error since it is not an {@link IOException}.
     */
    @Test
    public void testOffloadFailsWhenWriterThrowsRuntimeException() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, APPEND_FAILURE_ENTRIES, 100);

        LedgerOffloaderStats offloaderStats = mock(LedgerOffloaderStats.class);
        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(RuntimeFailingFileSystem.class), scheduler, offloaderStats);

        String managedLedgerName = TopicName.get("testOffloadFailsWhenWriterThrowsRuntimeException")
                .getPersistenceNamingEncoding();
        assertOffloadFails(offloader.offload(readHandle, UUID.randomUUID(),
                        Map.of("ManagedLedgerName", managedLedgerName)),
                "offload must fail when the writer throws a runtime exception")
                .isInstanceOf(IllegalStateException.class);
        String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        verify(offloaderStats).recordOffloadError(topicName);
        verify(offloaderStats, never()).recordWriteToStorageError(topicName);
    }

    /**
     * The writer task throws an {@link Error} while writing. This exercises the {@code catch (Throwable)} path
     * in FileSystemWriter: an Error must still fail the offload instead of being lost while the latch is
     * counted down, and is not recorded as a write-to-storage error.
     */
    @Test
    public void testOffloadFailsWhenWriterThrowsError() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, APPEND_FAILURE_ENTRIES, 100);

        LedgerOffloaderStats offloaderStats = mock(LedgerOffloaderStats.class);
        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(ErrorFailingFileSystem.class), scheduler, offloaderStats);

        String managedLedgerName = TopicName.get("testOffloadFailsWhenWriterThrowsError")
                .getPersistenceNamingEncoding();
        assertOffloadFails(offloader.offload(readHandle, UUID.randomUUID(),
                        Map.of("ManagedLedgerName", managedLedgerName)),
                "offload must fail when the writer throws an error")
                .isInstanceOf(AssertionError.class);
        String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        verify(offloaderStats).recordOffloadError(topicName);
        verify(offloaderStats, never()).recordWriteToStorageError(topicName);
    }

    /**
     * The read path returns fewer entries than the ledger contains. This exercises the entry-count check in
     * LedgerReader.run(): the offload must fail instead of closing a writer that is missing entries.
     */
    @Test
    public void testOffloadFailsWhenReadPathReturnsFewerEntries() throws Exception {
        @Cleanup
        BookKeeper bk = new PulsarMockBookKeeper(bkExecutor);
        @Cleanup
        ReadHandle readHandle = createReadHandle(bk, 10, 100);

        LedgerOffloaderStats offloaderStats = mock(LedgerOffloaderStats.class);
        @Cleanup
        FileSystemManagedLedgerOffloader offloader = FileSystemManagedLedgerOffloader.create(
                offloadPolicies(LocalFileSystem.class), scheduler, offloaderStats);

        // Control: offloading the full ledger succeeds.
        String controlLedgerName = TopicName.get("testOffloadWhenReadPathReturnsAllEntries")
                .getPersistenceNamingEncoding();
        offloader.offload(readHandle, UUID.randomUUID(), Map.of("ManagedLedgerName", controlLedgerName)).get();

        String managedLedgerName = TopicName.get("testOffloadFailsWhenReadPathReturnsFewerEntries")
                .getPersistenceNamingEncoding();
        assertOffloadFails(offloader.offload(new DroppingReadHandle(readHandle), UUID.randomUUID(),
                        Map.of("ManagedLedgerName", managedLedgerName)),
                "offload must fail when the read path returns fewer entries than the ledger contains")
                .isInstanceOf(IOException.class)
                .withMessage("Expected to offload 10 entries but wrote 9");
        String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        verify(offloaderStats).recordOffloadError(topicName);
        verify(offloaderStats, never()).recordWriteToStorageError(topicName);
    }

    private static ReadHandle createReadHandle(BookKeeper bk, int numberOfEntries, int entrySize) throws Exception {
        LedgerHandle lh = bk.createLedger(1, 1, 1, BookKeeper.DigestType.CRC32, "".getBytes());
        byte[] payload = new byte[entrySize];
        for (int i = 0; i < numberOfEntries; i++) {
            lh.addEntry(payload);
        }
        lh.close();
        return bk.newOpenLedgerOp()
                .withLedgerId(lh.getId())
                .withDigestType(DigestType.CRC32)
                .withPassword("".getBytes()).execute().get();
    }

    private static ThrowableAssertAlternative<?> assertOffloadFails(CompletableFuture<Void> offloadFuture,
                                                                   String description) {
        return assertThat(offloadFuture)
                .describedAs(description)
                .failsWithin(Duration.ofSeconds(30))
                .withThrowableOfType(ExecutionException.class)
                .havingCause();
    }

    private OffloadPoliciesImpl offloadPolicies(Class<? extends LocalFileSystem> fileSystemClass) throws IOException {
        // Replace the local file system with fileSystemClass. The FileSystem cache ignores the configuration, so
        // bypass it to not get a LocalFileSystem cached by another test.
        Configuration profile = new Configuration(false);
        profile.setClass("fs.file.impl", fileSystemClass, FileSystem.class);
        profile.setBoolean("fs.file.impl.disable.cache", true);
        File profileFile = new File(baseDir, fileSystemClass.getSimpleName() + "-core-site.xml");
        try (OutputStream out = new FileOutputStream(profileFile)) {
            profile.writeXml(out);
        }

        OffloadPoliciesImpl offloadPolicies = new OffloadPoliciesImpl();
        offloadPolicies.setManagedLedgerOffloadDriver("filesystem");
        offloadPolicies.setFileSystemURI("file://" + new File(baseDir, "offload").getAbsolutePath());
        offloadPolicies.setFileSystemProfilePath(profileFile.getAbsolutePath());
        return offloadPolicies;
    }

    /**
     * A local file system whose MapFile index files fail to close, like a storage that fails to persist the
     * buffered tail of a file.
     */
    public static class IndexCloseFailingFileSystem extends LocalFileSystem {
        @Override
        public FSDataOutputStream create(Path f, FsPermission permission, boolean overwrite, int bufferSize,
                                         short replication, long blockSize, Progressable progress)
                throws IOException {
            FSDataOutputStream out =
                    super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress);
            if (!MapFile.INDEX_FILE_NAME.equals(f.getName())) {
                return out;
            }
            return new FSDataOutputStream(out, null) {
                @Override
                public void close() throws IOException {
                    super.close();
                    throw new IOException(INDEX_CLOSE_FAILURE);
                }
            };
        }
    }

    /**
     * A local file system whose MapFile data files fail to close, like a storage that fails to persist the
     * buffered tail of a file.
     */
    public static class DataCloseFailingFileSystem extends LocalFileSystem {
        @Override
        public FSDataOutputStream create(Path f, FsPermission permission, boolean overwrite, int bufferSize,
                                         short replication, long blockSize, Progressable progress)
                throws IOException {
            FSDataOutputStream out =
                    super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress);
            if (!MapFile.DATA_FILE_NAME.equals(f.getName())) {
                return out;
            }
            return new FSDataOutputStream(out, null) {
                @Override
                public void close() throws IOException {
                    super.close();
                    throw new IOException(DATA_CLOSE_FAILURE);
                }
            };
        }
    }

    /**
     * A local file system whose MapFile data file stops accepting writes after a few kilobytes, like a full or
     * failing storage. It records whether the data and index streams were closed.
     */
    public static class FailingAppendFileSystem extends LocalFileSystem {
        private static final int FAIL_AFTER_BYTES = 5000;

        private static final AtomicInteger DATA_BYTES = new AtomicInteger();
        private static final AtomicBoolean DATA_CLOSED = new AtomicBoolean();
        private static final AtomicBoolean INDEX_CLOSED = new AtomicBoolean();

        static void reset() {
            DATA_BYTES.set(0);
            DATA_CLOSED.set(false);
            INDEX_CLOSED.set(false);
        }

        static boolean isDataClosed() {
            return DATA_CLOSED.get();
        }

        static boolean isIndexClosed() {
            return INDEX_CLOSED.get();
        }

        @Override
        public FSDataOutputStream create(Path f, FsPermission permission, boolean overwrite, int bufferSize,
                                         short replication, long blockSize, Progressable progress)
                throws IOException {
            FSDataOutputStream out =
                    super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress);
            boolean isData = MapFile.DATA_FILE_NAME.equals(f.getName());
            boolean isIndex = MapFile.INDEX_FILE_NAME.equals(f.getName());
            if (!isData && !isIndex) {
                return out;
            }
            return new FSDataOutputStream(out, null) {
                @Override
                public void write(int b) throws IOException {
                    failIfFull(isData, 1);
                    super.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    failIfFull(isData, len);
                    super.write(b, off, len);
                }

                @Override
                public void close() throws IOException {
                    if (isData) {
                        DATA_CLOSED.set(true);
                    } else {
                        INDEX_CLOSED.set(true);
                    }
                    super.close();
                }
            };
        }

        private static void failIfFull(boolean isData, int bytes) throws IOException {
            if (isData && DATA_BYTES.addAndGet(bytes) > FAIL_AFTER_BYTES) {
                throw new IOException("Injected append failure: storage is full");
            }
        }
    }

    /**
     * A local file system whose MapFile data file throws a runtime exception while being written, like a bug in
     * the writer or a storage implementation rather than a storage write failure.
     */
    public static class RuntimeFailingFileSystem extends LocalFileSystem {
        private static final int FAIL_AFTER_BYTES = 5000;

        @Override
        public FSDataOutputStream create(Path f, FsPermission permission, boolean overwrite, int bufferSize,
                                         short replication, long blockSize, Progressable progress)
                throws IOException {
            FSDataOutputStream out =
                    super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress);
            if (!MapFile.DATA_FILE_NAME.equals(f.getName())) {
                return out;
            }
            return new FSDataOutputStream(out, null) {
                private int written;

                @Override
                public void write(int b) throws IOException {
                    failIfFull(1);
                    super.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    failIfFull(len);
                    super.write(b, off, len);
                }

                private void failIfFull(int bytes) {
                    written += bytes;
                    if (written > FAIL_AFTER_BYTES) {
                        throw new IllegalStateException("Injected runtime write failure");
                    }
                }
            };
        }
    }

    /**
     * A local file system whose MapFile data file throws an {@link AssertionError} while being written, like an
     * assertion failure in a storage client.
     */
    public static class ErrorFailingFileSystem extends LocalFileSystem {
        private static final int FAIL_AFTER_BYTES = 5000;

        @Override
        public FSDataOutputStream create(Path f, FsPermission permission, boolean overwrite, int bufferSize,
                                         short replication, long blockSize, Progressable progress)
                throws IOException {
            FSDataOutputStream out =
                    super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress);
            if (!MapFile.DATA_FILE_NAME.equals(f.getName())) {
                return out;
            }
            return new FSDataOutputStream(out, null) {
                private int written;

                @Override
                public void write(int b) throws IOException {
                    failIfFull(1);
                    super.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    failIfFull(len);
                    super.write(b, off, len);
                }

                private void failIfFull(int bytes) {
                    written += bytes;
                    if (written > FAIL_AFTER_BYTES) {
                        throw new AssertionError("Injected error write failure");
                    }
                }
            };
        }
    }

    /**
     * A ReadHandle wrapper whose readAsync drops the last entry of each batch, simulating a read path that
     * returns fewer entries than the ledger contains.
     */
    private static final class DroppingReadHandle implements ReadHandle {
        private final ReadHandle delegate;

        DroppingReadHandle(ReadHandle delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
            return delegate.readAsync(firstEntry, lastEntry).thenApply(DroppingLedgerEntries::new);
        }

        @Override
        public CompletableFuture<LedgerEntries> readUnconfirmedAsync(long firstEntry, long lastEntry) {
            return delegate.readUnconfirmedAsync(firstEntry, lastEntry).thenApply(DroppingLedgerEntries::new);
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
        public CompletableFuture<LastConfirmedAndEntry> readLastAddConfirmedAndEntryAsync(
                long entryId, long timeOutInMillis, boolean parallelRead) {
            return delegate.readLastAddConfirmedAndEntryAsync(entryId, timeOutInMillis, parallelRead);
        }

        @Override
        public long getId() {
            return delegate.getId();
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return delegate.closeAsync();
        }

        @Override
        public LedgerMetadata getLedgerMetadata() {
            return delegate.getLedgerMetadata();
        }
    }

    /**
     * A LedgerEntries view that drops its last entry, keeping the close behavior of the wrapped view.
     */
    private static final class DroppingLedgerEntries implements LedgerEntries {
        private final LedgerEntries delegate;
        private final List<LedgerEntry> entries = new ArrayList<>();

        DroppingLedgerEntries(LedgerEntries delegate) {
            this.delegate = delegate;
            Iterator<LedgerEntry> iterator = delegate.iterator();
            while (iterator.hasNext()) {
                entries.add(iterator.next());
            }
            if (!entries.isEmpty()) {
                entries.remove(entries.size() - 1);
            }
        }

        @Override
        public LedgerEntry getEntry(long entryId) {
            return delegate.getEntry(entryId);
        }

        @Override
        public Iterator<LedgerEntry> iterator() {
            return entries.iterator();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
