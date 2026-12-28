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
package org.apache.pulsar.broker.delayed;

import static org.assertj.core.api.Assertions.assertThat;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.delayed.bucket.BookkeeperBucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.bucket.BucketNotExistException;
import org.apache.pulsar.broker.delayed.proto.DelayedIndex;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegmentMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BookkeeperBucketSnapshotStorageTest extends MockedPulsarServiceBaseTest {

    private BookkeeperBucketSnapshotStorage bucketSnapshotStorage;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        bucketSnapshotStorage = new BookkeeperBucketSnapshotStorage(pulsar);
        bucketSnapshotStorage.start();
    }

    @AfterClass
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        bucketSnapshotStorage.close();
    }

    private static final String TOPIC_NAME = "topicName";
    private static final String CURSOR_NAME = "sub";

    @Test
    public void testCreateSnapshot() throws ExecutionException, InterruptedException {
        SnapshotMetadata snapshotMetadata = SnapshotMetadata.newBuilder().build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();
        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);
    }

    @Test
    public void testGetSnapshot() throws ExecutionException, InterruptedException {
        SnapshotSegmentMetadata segmentMetadata =
                SnapshotSegmentMetadata.newBuilder()
                        .setMinScheduleTimestamp(System.currentTimeMillis())
                        .setMaxScheduleTimestamp(System.currentTimeMillis())
                        .putDelayedIndexBitMap(100L, ByteString.copyFrom(new byte[1])).build();

        SnapshotMetadata snapshotMetadata =
                SnapshotMetadata.newBuilder()
                        .addMetadataList(segmentMetadata)
                        .build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();

        long timeMillis = System.currentTimeMillis();
        DelayedIndex delayedIndex = new DelayedIndex().setLedgerId(100L).setEntryId(10L)
                        .setTimestamp(timeMillis);
        SnapshotSegment snapshotSegment = new SnapshotSegment();
        snapshotSegment.addIndexe().copyFrom(delayedIndex);
        bucketSnapshotSegments.add(snapshotSegment);
        bucketSnapshotSegments.add(snapshotSegment);

        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);

        CompletableFuture<List<SnapshotSegment>> bucketSnapshotSegment =
                bucketSnapshotStorage.getBucketSnapshotSegment(bucketId, 1, 3);

        List<SnapshotSegment> snapshotSegments = bucketSnapshotSegment.get();
        Assert.assertEquals(2, snapshotSegments.size());
        for (SnapshotSegment segment : snapshotSegments) {
            for (DelayedIndex index : segment.getIndexesList()) {
                Assert.assertEquals(100L, index.getLedgerId());
                Assert.assertEquals(10L, index.getEntryId());
                Assert.assertEquals(timeMillis, index.getTimestamp());
            }
        }

        pulsarTestContext.getMockBookKeeper().failAfter(0, BKException.Code.NoSuchEntryException);
        assertThat(bucketSnapshotStorage.getBucketSnapshotSegment(bucketId, 1, 1))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withRootCauseInstanceOf(BKException.BKNoSuchEntryException.class);
    }

    @Test
    public void testGetSnapshotMetadata() throws ExecutionException, InterruptedException {
        long timeMillis = System.currentTimeMillis();

        Map<Long, ByteString> map = new HashMap<>();
        map.put(100L, ByteString.copyFrom("test1", StandardCharsets.UTF_8));
        map.put(200L, ByteString.copyFrom("test2", StandardCharsets.UTF_8));

        SnapshotSegmentMetadata segmentMetadata =
                SnapshotSegmentMetadata.newBuilder()
                        .setMaxScheduleTimestamp(timeMillis)
                        .setMinScheduleTimestamp(timeMillis)
                        .putAllDelayedIndexBitMap(map).build();

        SnapshotMetadata snapshotMetadata =
                SnapshotMetadata.newBuilder()
                        .addMetadataList(segmentMetadata)
                        .build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();

        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);

        SnapshotMetadata bucketSnapshotMetadata =
                bucketSnapshotStorage.getBucketSnapshotMetadata(bucketId).get();

        SnapshotSegmentMetadata metadata =
                bucketSnapshotMetadata.getMetadataList(0);

        Assert.assertEquals(timeMillis, metadata.getMaxScheduleTimestamp());
        Assert.assertEquals("test1", metadata.getDelayedIndexBitMapMap().get(100L).toStringUtf8());
        Assert.assertEquals("test2", metadata.getDelayedIndexBitMapMap().get(200L).toStringUtf8());
    }

    @Test
    public void testDeleteSnapshot() throws ExecutionException, InterruptedException {
        SnapshotMetadata snapshotMetadata =
                SnapshotMetadata.newBuilder().build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();
        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);

        bucketSnapshotStorage.deleteBucketSnapshot(bucketId).get();

        try {
            bucketSnapshotStorage.getBucketSnapshotMetadata(bucketId).get();
            Assert.fail("Should fail");
        } catch (Exception e) {
            Assert.assertTrue(e.getCause().getMessage().contains("No such ledger exists"));
        }
    }

    @Test
    public void testGetBucketSnapshotLength() throws ExecutionException, InterruptedException {
        SnapshotSegmentMetadata segmentMetadata =
                SnapshotSegmentMetadata.newBuilder()
                        .setMinScheduleTimestamp(System.currentTimeMillis())
                        .setMaxScheduleTimestamp(System.currentTimeMillis())
                        .putDelayedIndexBitMap(100L, ByteString.copyFrom(new byte[1])).build();

        SnapshotMetadata snapshotMetadata =
                SnapshotMetadata.newBuilder()
                        .addMetadataList(segmentMetadata)
                        .build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();

        long timeMillis = System.currentTimeMillis();
        DelayedIndex delayedIndex = new DelayedIndex().setLedgerId(100L).setEntryId(10L).setTimestamp(timeMillis);
        SnapshotSegment snapshotSegment = new SnapshotSegment();
        snapshotSegment.addIndexe().copyFrom(delayedIndex);
        bucketSnapshotSegments.add(snapshotSegment);
        bucketSnapshotSegments.add(snapshotSegment);

        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);

        Long bucketSnapshotLength = bucketSnapshotStorage.getBucketSnapshotLength(bucketId).get();
        System.out.println(bucketSnapshotLength);
        Assert.assertTrue(bucketSnapshotLength > 0L);
    }

    @Test
    public void testConcurrencyGet() throws ExecutionException, InterruptedException {
        SnapshotSegmentMetadata segmentMetadata =
                SnapshotSegmentMetadata.newBuilder()
                        .setMinScheduleTimestamp(System.currentTimeMillis())
                        .setMaxScheduleTimestamp(System.currentTimeMillis())
                        .putDelayedIndexBitMap(100L, ByteString.copyFrom(new byte[1])).build();

        SnapshotMetadata snapshotMetadata =
                SnapshotMetadata.newBuilder()
                        .addMetadataList(segmentMetadata)
                        .build();
        List<SnapshotSegment> bucketSnapshotSegments = new ArrayList<>();

        long timeMillis = System.currentTimeMillis();
        DelayedIndex delayedIndex = new DelayedIndex().setLedgerId(100L).setEntryId(10L).setTimestamp(timeMillis);
        SnapshotSegment snapshotSegment = new SnapshotSegment();
        snapshotSegment.addIndexe().copyFrom(delayedIndex);
        bucketSnapshotSegments.add(snapshotSegment);
        bucketSnapshotSegments.add(snapshotSegment);

        CompletableFuture<Long> future =
                bucketSnapshotStorage.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, UUID.randomUUID().toString(), TOPIC_NAME, CURSOR_NAME);
        Long bucketId = future.get();
        Assert.assertNotNull(bucketId);

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            CompletableFuture<Void> future0 = CompletableFuture.runAsync(() -> {
                List<SnapshotSegment> list =
                        bucketSnapshotStorage.getBucketSnapshotSegment(bucketId, 1, 3).join();
                Assert.assertTrue(list.size() > 0);
            });
            futures.add(future0);
        }

        FutureUtil.waitForAll(futures).join();
    }

    @DataProvider
    public Object[][] failedStepsAfterLedgerCreation() {
        // BookKeeper operations of the snapshot: 0 create, 1 add metadata, 2 add segment, 3 close
        return new Object[][]{{1, "Add entry"}, {2, "Add entry"}, {3, "Close ledger"}};
    }

    @Test(dataProvider = "failedStepsAfterLedgerCreation")
    public void testLedgerIsDeletedWhenSnapshotCreationFails(int failedStep, String failedOperation) {
        PulsarMockBookKeeper bookKeeper = pulsarTestContext.getMockBookKeeper();
        String bucketKey = UUID.randomUUID().toString();
        SnapshotSegment snapshotSegment = new SnapshotSegment();
        snapshotSegment.addIndexe().setLedgerId(100L).setEntryId(10L).setTimestamp(1L);

        bookKeeper.failAfter(failedStep, BKException.Code.ZKException);
        assertThat(bucketSnapshotStorage.createBucketSnapshot(SnapshotMetadata.getDefaultInstance(),
                List.of(snapshotSegment), bucketKey, TOPIC_NAME, CURSOR_NAME))
                .failsWithin(10, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withMessageContaining("operation=" + failedOperation);

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(getSnapshotLedgers(bookKeeper, bucketKey)).isEmpty());
    }

    private static List<Long> getSnapshotLedgers(PulsarMockBookKeeper bookKeeper, String bucketKey) {
        byte[] expected = bucketKey.getBytes(StandardCharsets.UTF_8);
        return bookKeeper.getLedgerMap().entrySet().stream()
                .filter(ledger -> Arrays.equals(expected, ledger.getValue().getLedgerMetadata().getCustomMetadata()
                        .get(LedgerMetadataUtils.METADATA_PROPERTY_DELAYED_INDEX_BUCKET_KEY)))
                .map(Map.Entry::getKey)
                .toList();
    }

    @Test
    public void testMissingLedgerOnMetadataServerIsTreatedAsAlreadyDeleted() {
        // The metadata-store BK driver reports -25 for a ledger whose metadata is gone; like -7,
        // there is nothing left to clean up.
        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.NoSuchLedgerExistsOnMetadataServerException);
        assertThat(bucketSnapshotStorage.deleteBucketSnapshot(42L)).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testOpenLedgerMapsMissingOnMetadataServerToBucketNotExist() {
        // Recovery must see -25 like -7, so a stale property self-heals.
        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.NoSuchLedgerExistsOnMetadataServerException);
        assertThat(bucketSnapshotStorage.getBucketSnapshotMetadata(42L))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(BucketNotExistException.class);
    }

    @Test
    public void testDeleteBucketSnapshotsDeletesOnlySnapshotsOfTheSubscription() throws Exception {
        long snapshot = createEmptySnapshot(TOPIC_NAME, CURSOR_NAME);
        long snapshotOfOtherSubscription = createEmptySnapshot(TOPIC_NAME, "other-sub");
        long snapshotOfOtherTopic = createEmptySnapshot("otherTopicName", CURSOR_NAME);
        long ledgerWithoutMetadata = pulsarTestContext.getMockBookKeeper()
                .createLedger(BookKeeper.DigestType.CRC32C, new byte[0]).getId();

        Map<String, String> cursorProperties = Map.of(
                "user-property", String.valueOf(snapshotOfOtherSubscription),
                bucketKey(1), String.valueOf(snapshot),
                bucketKey(2), String.valueOf(snapshotOfOtherSubscription),
                bucketKey(3), String.valueOf(snapshotOfOtherTopic),
                bucketKey(4), String.valueOf(ledgerWithoutMetadata),
                bucketKey(5), String.valueOf(Long.MAX_VALUE),
                bucketKey(6), "malformed");
        assertThat(BookkeeperBucketSnapshotStorage.deleteBucketSnapshots(pulsar, TOPIC_NAME, CURSOR_NAME,
                cursorProperties)).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers())
                .doesNotContain(snapshot)
                .contains(snapshotOfOtherSubscription, snapshotOfOtherTopic, ledgerWithoutMetadata);
    }

    @Test
    public void testDeleteBucketSnapshotsCanBeRetriedAfterFailure() throws Exception {
        long snapshot = createEmptySnapshot(TOPIC_NAME, CURSOR_NAME);
        Map<String, String> cursorProperties = Map.of(bucketKey(1), String.valueOf(snapshot));

        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.MetaStoreException);
        assertThat(BookkeeperBucketSnapshotStorage.deleteBucketSnapshots(pulsar, TOPIC_NAME, CURSOR_NAME,
                cursorProperties))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withRootCauseInstanceOf(BKException.class);
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers()).contains(snapshot);

        assertThat(BookkeeperBucketSnapshotStorage.deleteBucketSnapshots(pulsar, TOPIC_NAME, CURSOR_NAME,
                cursorProperties)).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers()).doesNotContain(snapshot);
    }

    private long createEmptySnapshot(String topicName, String cursorName) throws Exception {
        return bucketSnapshotStorage.createBucketSnapshot(SnapshotMetadata.newBuilder().build(), List.of(),
                UUID.randomUUID().toString(), topicName, cursorName).get();
    }

    private static String bucketKey(int ledgerId) {
        return BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_" + ledgerId + "_" + ledgerId;
    }
}
