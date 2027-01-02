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
package org.apache.bookkeeper.mledger.offload.opendal.impl;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.LedgerOffloader.OffloadHandle;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.OffloadedLedgerMetadata;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.LedgerOffloaderStatsImpl;
import org.apache.bookkeeper.mledger.offload.opendal.OpenDALLedgerOffloaderFactory;
import org.apache.bookkeeper.mledger.offload.opendal.provider.OpenDALOffloadConfiguration;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.opendal.Metadata;
import org.apache.opendal.Operator;
import org.apache.opendal.WriteOptions;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class OpenDALManagedLedgerOffloaderTest {

    private static final int TEST_BLOCK_SIZE = 256 * 1024; // 256 KiB blocks for fast multi-block tests
    private static final int TEST_READ_BUFFER_SIZE = 64 * 1024;
    private static final int ENTRY_SIZE = 1024;

    private OrderedScheduler scheduler;
    private OrderedExecutor bkExecutor;
    private PulsarMockBookKeeper bk;
    private ScheduledExecutorService statsExecutor;
    private LedgerOffloaderStats offloaderStats;
    private OffsetsCache entryOffsetsCache;

    @BeforeClass
    public void setup() throws Exception {
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(4).name("opendal-offloader").build();
        bkExecutor = OrderedExecutor.newBuilder().numThreads(1).name("opendal-bk").build();
        bk = new PulsarMockBookKeeper(bkExecutor);
        statsExecutor = Executors.newScheduledThreadPool(1);
        offloaderStats = LedgerOffloaderStats.create(true, true, statsExecutor, 60);
        entryOffsetsCache = new OffsetsCache();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanupMethod() {
        bk.getLedgerMap().clear();
        entryOffsetsCache.clear();
    }

    @AfterClass(alwaysRun = true)
    public void teardown() throws Exception {
        if (entryOffsetsCache != null) {
            entryOffsetsCache.close();
        }
        if (offloaderStats != null) {
            offloaderStats.close();
        }
        if (statsExecutor != null) {
            statsExecutor.shutdownNow();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (bkExecutor != null) {
            bkExecutor.shutdownNow();
        }
    }

    private ReadHandle buildReadHandle(int maxBlockSize, int blockCount) throws Exception {
        LedgerHandle lh = bk.createLedger(1, 1, 1, BookKeeper.DigestType.CRC32, "foobar".getBytes());
        Random random = new Random(lh.getId());
        int bytesWrittenCurrentBlock = DataBlockHeaderImpl.getDataStartOffset();
        int blocksWritten = 1;
        while (blocksWritten < blockCount || bytesWrittenCurrentBlock < maxBlockSize / 2) {
            byte[] entry = new byte[ENTRY_SIZE];
            random.nextBytes(entry);
            int sizeInBlock = entry.length + 12;
            if (bytesWrittenCurrentBlock + sizeInBlock > maxBlockSize) {
                bytesWrittenCurrentBlock = DataBlockHeaderImpl.getDataStartOffset();
                blocksWritten++;
            }
            lh.addEntry(entry);
            bytesWrittenCurrentBlock += sizeInBlock;
        }
        lh.close();
        return bk.newOpenLedgerOp()
                .withLedgerId(lh.getId())
                .withPassword("foobar".getBytes())
                .withDigestType(DigestType.CRC32)
                .execute().get();
    }

    private OpenDALManagedLedgerOffloader createFsOffloader(Path rootDir) {
        Map<String, String> props = new HashMap<>();
        props.put(OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_FS);
        props.put("opendal.root", rootDir.toAbsolutePath().toString());
        props.put("managedLedgerOffloadMaxBlockSizeInBytes", Integer.toString(TEST_BLOCK_SIZE));
        props.put("managedLedgerOffloadReadBufferSizeInBytes", Integer.toString(TEST_READ_BUFFER_SIZE));
        return OpenDALManagedLedgerOffloader.create(
                OpenDALOffloadConfiguration.create(props),
                Collections.emptyMap(),
                scheduler, scheduler, offloaderStats, entryOffsetsCache);
    }

    private OpenDALManagedLedgerOffloader createMemoryOffloader() {
        Map<String, String> props = new HashMap<>();
        props.put(OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL);
        props.put(OpenDALOffloadConfiguration.OPENDAL_SCHEME_KEY, "memory");
        props.put("managedLedgerOffloadMaxBlockSizeInBytes", Integer.toString(TEST_BLOCK_SIZE));
        props.put("managedLedgerOffloadReadBufferSizeInBytes", Integer.toString(TEST_READ_BUFFER_SIZE));
        return OpenDALManagedLedgerOffloader.create(
                OpenDALOffloadConfiguration.create(props),
                Collections.emptyMap(),
                scheduler, scheduler, offloaderStats, entryOffsetsCache);
    }

    @Test
    public void testFactoryDriverSupportAndCreation() throws Exception {
        try (OpenDALLedgerOffloaderFactory factory = new OpenDALLedgerOffloaderFactory()) {
            assertTrue(factory.isDriverSupported("opendal"));
            assertTrue(factory.isDriverSupported("opendal-s3"));
            assertTrue(factory.isDriverSupported("opendal-gcs"));
            assertTrue(factory.isDriverSupported("opendal-azblob"));
            assertTrue(factory.isDriverSupported("opendal-oss"));
            assertTrue(factory.isDriverSupported("opendal-fs"));
            assertTrue(factory.isDriverSupported("opendal-memory"));
            assertFalse(factory.isDriverSupported("aws-s3"));
            assertFalse(factory.isDriverSupported("google-cloud-storage"));

            Properties props = new Properties();
            props.setProperty("managedLedgerOffloadDriver", "opendal-memory");
            OffloadPoliciesImpl policies = OffloadPoliciesImpl.create(props);
            @Cleanup
            OpenDALManagedLedgerOffloader offloader = factory.create(policies, Collections.emptyMap(), scheduler);
            assertEquals(offloader.getOffloadDriverName(), "opendal-memory");
        }
    }

    @Test
    public void testOffloadAndReadMultiBlockFs() throws Exception {
        Path tmpDir = Files.createTempDirectory("pulsar-opendal-fs-");
        try {
            @Cleanup
            OpenDALManagedLedgerOffloader offloader = createFsOffloader(tmpDir);
            verifyOffloadReadSeekDelete(offloader);
        } finally {
            deleteRecursively(tmpDir);
        }
    }

    @Test
    public void testOffloadAndReadMultiBlockMemory() throws Exception {
        @Cleanup
        OpenDALManagedLedgerOffloader offloader = createMemoryOffloader();
        verifyOffloadReadSeekDelete(offloader);
    }

    private void verifyOffloadReadSeekDelete(OpenDALManagedLedgerOffloader offloader) throws Exception {
        @Cleanup
        ReadHandle toWrite = buildReadHandle(TEST_BLOCK_SIZE, 3);
        UUID uuid = UUID.randomUUID();
        String mlName = "public/default/persistent/opendal-test-topic";
        Map<String, String> extra = Map.of("ManagedLedgerName", mlName);

        offloader.offload(toWrite, uuid, extra).get();

        // Sequential full read
        @Cleanup
        OpenDALBackedReadHandleImpl toTest = (OpenDALBackedReadHandleImpl) offloader
                .readOffloaded(toWrite.getId(), uuid, extra).get();
        assertEquals(toTest.getLastAddConfirmed(), toWrite.getLastAddConfirmed());
        assertEquals(toTest.getState(), OpenDALBackedReadHandleImpl.State.Opened);

        long lac = toWrite.getLastAddConfirmed();
        try (LedgerEntries expected = toWrite.read(0, lac);
             LedgerEntries actual = toTest.read(0, lac)) {
            Iterator<LedgerEntry> expIt = expected.iterator();
            Iterator<LedgerEntry> actIt = actual.iterator();
            while (expIt.hasNext() && actIt.hasNext()) {
                LedgerEntry e1 = expIt.next();
                LedgerEntry e2 = actIt.next();
                assertEquals(e2.getLedgerId(), e1.getLedgerId());
                assertEquals(e2.getEntryId(), e1.getEntryId());
                assertEquals(e2.getLength(), e1.getLength());
                assertEquals(e2.getEntryBuffer(), e1.getEntryBuffer());
            }
            assertFalse(expIt.hasNext());
            assertFalse(actIt.hasNext());
        }

        // Random seek reads across blocks (backward + forward)
        long mid = lac / 2;
        try (LedgerEntries expected = toWrite.read(mid, mid + 5);
             LedgerEntries actual = toTest.read(mid, mid + 5)) {
            assertEquals(actual.getEntry(mid).getEntryBuffer(), expected.getEntry(mid).getEntryBuffer());
            assertEquals(actual.getEntry(mid + 5).getEntryBuffer(), expected.getEntry(mid + 5).getEntryBuffer());
        }
        try (LedgerEntries expected = toWrite.read(0, 2);
             LedgerEntries actual = toTest.read(0, 2)) {
            assertEquals(actual.getEntry(0).getEntryBuffer(), expected.getEntry(0).getEntryBuffer());
        }

        // Indexed floor/ceiling
        assertEquals(toTest.getIndexedEntryIdFloor(0), 0);
        assertTrue(toTest.getIndexedEntryIdFloor(lac) >= 0);

        // Close & verify reading closed handle fails
        toTest.close();
        assertEquals(toTest.getState(), OpenDALBackedReadHandleImpl.State.Closed);
        try {
            toTest.readAsync(0, 0).get();
            fail("Expected reading closed handle to fail");
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() instanceof ManagedLedgerException.OffloadReadHandleClosedException,
                    "Unexpected cause: " + expected.getCause());
        }

        // Verify metrics recorded
        String topic = TopicName.fromPersistenceNamingEncoding(mlName);
        LedgerOffloaderStatsImpl stats = (LedgerOffloaderStatsImpl) offloaderStats;
        assertTrue(stats.getOffloadBytes(topic) > 0);
        assertTrue(stats.getReadOffloadBytes(topic) > 0);
        assertEquals(stats.getOffloadError(topic), 0);

        // Delete & verify NotFound -> BKNoSuchLedgerExistsException
        offloader.deleteOffloaded(toWrite.getId(), uuid, Collections.emptyMap()).get();
        try {
            offloader.readOffloaded(toWrite.getId(), uuid, Collections.emptyMap()).get();
            fail("Expected BKNoSuchLedgerExistsException after delete");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BKException.BKNoSuchLedgerExistsException,
                    "Unexpected cause: " + e.getCause());
        }
    }

    @Test
    public void testScanLedgersAndCheckStorage() throws Exception {
        Path tmpDir = Files.createTempDirectory("pulsar-opendal-scan-");
        try {
            @Cleanup
            OpenDALManagedLedgerOffloader offloader = createFsOffloader(tmpDir);

            // Diagnostic storage check with TimeoutLayer
            offloader.checkStorageAsync(Duration.ofSeconds(10)).get();

            // Offload two ledgers and scan them
            @Cleanup
            ReadHandle lh1 = buildReadHandle(TEST_BLOCK_SIZE, 1);
            @Cleanup
            ReadHandle lh2 = buildReadHandle(TEST_BLOCK_SIZE, 1);
            UUID uuid1 = UUID.randomUUID();
            UUID uuid2 = UUID.randomUUID();
            offloader.offload(lh1, uuid1, Collections.emptyMap()).get();
            offloader.offload(lh2, uuid2, Collections.emptyMap()).get();

            List<OffloadedLedgerMetadata> found = new ArrayList<>();
            offloader.scanLedgers(md -> {
                found.add(md);
                return true;
            }, Collections.emptyMap());
            // Each ledger produces 1 data object + 1 index object = 4 objects total
            assertEquals(found.size(), 4);
            assertTrue(found.stream().anyMatch(m -> m.getLedgerId() == lh1.getId()
                    && uuid1.toString().equals(m.getUuid())));
            assertTrue(found.stream().anyMatch(m -> m.getLedgerId() == lh2.getId()
                    && uuid2.toString().equals(m.getUuid())));

            // Early stop
            List<OffloadedLedgerMetadata> limited = new ArrayList<>();
            offloader.scanLedgers(md -> {
                limited.add(md);
                return false;
            }, Collections.emptyMap());
            assertEquals(limited.size(), 1);
        } finally {
            deleteRecursively(tmpDir);
        }
    }

    @Test
    public void testStreamingOffloadReadAndDeleteV2() throws Exception {
        Path tmpDir = Files.createTempDirectory("pulsar-opendal-streaming-");
        try {
            Map<String, String> props = new HashMap<>();
            props.put(OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_FS);
            props.put("opendal.root", tmpDir.toAbsolutePath().toString());
            props.put(OpenDALOffloadConfiguration.MAX_OFFLOAD_SEGMENT_SIZE_IN_BYTES, "1000");
            props.put(OpenDALOffloadConfiguration.MAX_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC, "600");
            props.put("managedLedgerOffloadMaxBlockSizeInBytes", Integer.toString(TEST_BLOCK_SIZE));
            props.put("managedLedgerOffloadMinBlockSizeInBytes", Integer.toString(64 * 1024));
            props.put("managedLedgerOffloadReadBufferSizeInBytes", Integer.toString(TEST_READ_BUFFER_SIZE));

            @Cleanup
            OpenDALManagedLedgerOffloader offloader = OpenDALManagedLedgerOffloader.create(
                    OpenDALOffloadConfiguration.create(props),
                    Collections.emptyMap(),
                    scheduler, scheduler, offloaderStats, entryOffsetsCache);

            ManagedLedger ml = mock(ManagedLedger.class);
            when(ml.getName()).thenReturn("public/default/persistent/streaming-opendal");
            LedgerInfo ledgerInfo = new LedgerInfo().setLedgerId(0).setEntries(10).setSize(1000);
            when(ml.getLedgerInfo(anyLong())).thenReturn(CompletableFuture.completedFuture(ledgerInfo));

            UUID uuid = UUID.randomUUID();
            @Cleanup
            OffloadHandle handle = offloader.streamingOffload(ml, uuid, 0, 0, Collections.emptyMap()).get();

            Random random = new Random(42L);
            List<byte[]> payloads = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                byte[] data = new byte[100];
                random.nextBytes(data);
                payloads.add(data);
                EntryImpl entry = EntryImpl.create(0, i, data);
                try {
                    assertEquals(handle.offerEntry(entry), OffloadHandle.OfferEntryResult.SUCCESS);
                } finally {
                    entry.release();
                }
            }

            LedgerOffloader.OffloadResult result = handle.getOffloadResultAsync().get(30, TimeUnit.SECONDS);
            assertEquals(result.endLedger, 0);
            assertEquals(result.endEntry, 9);

            OffloadContext context = new OffloadContext();
            context.addOffloadSegment()
                    .setUidLsb(uuid.getLeastSignificantBits())
                    .setUidMsb(uuid.getMostSignificantBits())
                    .setComplete(true)
                    .setEndEntryId(9);

            @Cleanup
            ReadHandle readHandle = offloader.readOffloaded(0, context, Collections.emptyMap()).get();
            assertTrue(readHandle instanceof OffloadedLedgerHandle);
            try (LedgerEntries entries = readHandle.read(0, 9)) {
                int idx = 0;
                for (LedgerEntry entry : entries) {
                    byte[] actual = new byte[(int) entry.getLength()];
                    entry.getEntryBuffer().readBytes(actual);
                    assertEquals(actual, payloads.get(idx));
                    idx++;
                }
                assertEquals(idx, 10);
            }

            offloader.deleteOffloaded(uuid, Collections.emptyMap()).get();
            try {
                offloader.readOffloaded(0, context, Collections.emptyMap()).get();
                fail("Expected BKNoSuchLedgerExistsException after v2 delete");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof BKException.BKNoSuchLedgerExistsException);
            }
        } finally {
            deleteRecursively(tmpDir);
        }
    }

    @Test
    public void testRejectOpenOrEmptyLedger() throws Exception {
        @Cleanup
        OpenDALManagedLedgerOffloader offloader = createMemoryOffloader();
        LedgerHandle openLedger = bk.createLedger(1, 1, 1, BookKeeper.DigestType.CRC32, "foobar".getBytes());
        openLedger.addEntry("hello".getBytes());
        try {
            offloader.offload(openLedger, UUID.randomUUID(), Collections.emptyMap()).get();
            fail("Expected open ledger offload to fail");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
        } finally {
            openLedger.close();
        }
    }

    @Test
    public void testWireCompatibilityWithJCloudFixtures() throws Exception {
        // Read the real binary fixtures committed in tiered-storage/jcloud/src/test/resources/
        Path jcloudFixtures = Path.of("../jcloud/src/test/resources").toAbsolutePath().normalize();
        if (!Files.exists(jcloudFixtures.resolve("ledger-1-index"))) {
            jcloudFixtures = Path.of("tiered-storage/jcloud/src/test/resources").toAbsolutePath().normalize();
        }
        assertTrue(Files.exists(jcloudFixtures.resolve("ledger-1")), "Missing jcloud ledger-1 fixture");
        assertTrue(Files.exists(jcloudFixtures.resolve("ledger-1-index")), "Missing jcloud ledger-1-index fixture");

        try (Operator op = Operator.of("fs", Map.of("root", jcloudFixtures.toString()))) {
            @Cleanup
            ReadHandle handle = OpenDALBackedReadHandleImpl.open(
                    scheduler.chooseThread(1L),
                    op, "ledger-1", "ledger-1-index", false,
                    1L, TEST_READ_BUFFER_SIZE, offloaderStats, null, entryOffsetsCache);
            assertTrue(handle.getLastAddConfirmed() >= 0);
            try (LedgerEntries entries = handle.read(0, handle.getLastAddConfirmed())) {
                long count = 0;
                for (LedgerEntry entry : entries) {
                    assertEquals(entry.getEntryId(), count);
                    assertNotNull(entry.getEntryBuffer());
                    count++;
                }
                assertEquals(count, handle.getLastAddConfirmed() + 1);
            }
        }
    }

    @Test
    public void testS3WithUserMetadataAndIfMatchWhenConfigured() throws Exception {
        String endpoint = System.getenv("OPENDAL_TEST_S3_ENDPOINT");
        if (endpoint == null || endpoint.isEmpty()) {
            return;
        }
        String bucket = System.getenv().getOrDefault("OPENDAL_TEST_S3_BUCKET", "pulsar-offload-test");
        String region = System.getenv().getOrDefault("OPENDAL_TEST_S3_REGION", "us-east-1");
        String accessKey = System.getenv().getOrDefault("OPENDAL_TEST_S3_ACCESS_KEY", "minioadmin");
        String secretKey = System.getenv().getOrDefault("OPENDAL_TEST_S3_SECRET_KEY", "minioadmin");

        Map<String, String> props = new HashMap<>();
        props.put(OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_S3);
        props.put("s3ManagedLedgerOffloadBucket", bucket);
        props.put("s3ManagedLedgerOffloadRegion", region);
        props.put("s3ManagedLedgerOffloadServiceEndpoint", endpoint);
        props.put("s3ManagedLedgerOffloadCredentialId", accessKey);
        props.put("s3ManagedLedgerOffloadCredentialSecret", secretKey);
        props.put("managedLedgerOffloadMaxBlockSizeInBytes", Integer.toString(5 * 1024 * 1024));
        props.put("managedLedgerOffloadReadBufferSizeInBytes", Integer.toString(1 * 1024 * 1024));

        OpenDALOffloadConfiguration cfg = OpenDALOffloadConfiguration.create(props);
        @Cleanup
        OpenDALManagedLedgerOffloader offloader = OpenDALManagedLedgerOffloader.create(
                cfg, Map.of("ClusterName", "poc-cluster"),
                scheduler, scheduler, offloaderStats, entryOffsetsCache);

        // 1. Storage check
        offloader.checkStorageAsync(Duration.ofSeconds(10)).get();

        // 2. Multi-block S3 multipart offload (> 5 MiB so S3 multipart upload is exercised)
        @Cleanup
        ReadHandle toWrite = buildReadHandle(5 * 1024 * 1024, 2);
        UUID uuid = UUID.randomUUID();
        offloader.offload(toWrite, uuid, Map.of("ManagedLedgerName", "public/default/persistent/s3-poc")).get();

        // 3. Verify S3 userMetadata was persisted identically to jclouds
        String dataKey = OpenDALDataBlockUtils.dataBlockOffloadKey(toWrite.getId(), uuid);
        String indexKey = OpenDALDataBlockUtils.indexBlockOffloadKey(toWrite.getId(), uuid);
        try (Operator verifyOp = cfg.createOperator()) {
            Metadata dataMeta = verifyOp.stat(dataKey);
            assertEquals(dataMeta.userMetadata.get(OpenDALDataBlockUtils.METADATA_FORMAT_VERSION_KEY_LOWER), "1");
            assertEquals(dataMeta.userMetadata.get("role"), "data");
            assertEquals(dataMeta.userMetadata.get("clustername"), "poc-cluster");
            assertNotNull(dataMeta.etag);

            Metadata indexMeta = verifyOp.stat(indexKey);
            assertEquals(indexMeta.userMetadata.get(OpenDALDataBlockUtils.METADATA_FORMAT_VERSION_KEY_LOWER), "1");
            assertEquals(indexMeta.userMetadata.get("role"), "index");

            // 4. Full read with userMetadata validation + If-Match binding across range refills
            @Cleanup
            ReadHandle toRead = offloader.readOffloaded(toWrite.getId(), uuid, Collections.emptyMap()).get();
            try (LedgerEntries expected = toWrite.read(0, toWrite.getLastAddConfirmed());
                 LedgerEntries actual = toRead.read(0, toWrite.getLastAddConfirmed())) {
                Iterator<LedgerEntry> expIt = expected.iterator();
                Iterator<LedgerEntry> actIt = actual.iterator();
                while (expIt.hasNext() && actIt.hasNext()) {
                    assertEquals(actIt.next().getEntryBuffer(), expIt.next().getEntryBuffer());
                }
                assertFalse(expIt.hasNext());
                assertFalse(actIt.hasNext());
            }

            // 5. Verify format version check rejects corrupted/wrong version metadata
            String badKey = "bad-version-" + uuid;
            verifyOp.write(badKey, new byte[] {1, 2, 3},
                    WriteOptions.builder()
                            .userMetadata(Map.of(OpenDALDataBlockUtils.METADATA_FORMAT_VERSION_KEY_LOWER, "999"))
                            .build());
            try {
                OpenDALDataBlockUtils.checkVersion(badKey, verifyOp.stat(badKey));
                fail("Expected version check to reject version 999");
            } catch (IOException expected) {
                assertTrue(expected.getMessage().contains("Invalid object version 999"));
            } finally {
                verifyOp.delete(badKey);
            }
        }

        // 6. Clean up S3 objects
        offloader.deleteOffloaded(toWrite.getId(), uuid, Collections.emptyMap()).get();
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignore) {
                }
            });
        }
    }
}
