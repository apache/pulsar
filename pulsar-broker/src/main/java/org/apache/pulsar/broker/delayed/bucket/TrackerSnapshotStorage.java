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
package org.apache.pulsar.broker.delayed.bucket;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;

/**
 * The view that one tracker has of the {@link BucketSnapshotStorage}, which all trackers of the broker share.
 * It remembers which snapshots the tracker has read, so that the storage doesn't keep them open once the tracker
 * is closed. Work that is still running then, such as a merge, can read snapshots after the close: such a read
 * releases its snapshot when it completes.
 */
@RequiredArgsConstructor
class TrackerSnapshotStorage {

    private final BucketSnapshotStorage storage;

    private final Set<Long> readBucketIds = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;

    CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                 List<SnapshotSegment> bucketSnapshotSegments,
                                                 String bucketKey, String topicName, String cursorName) {
        return storage.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey, topicName,
                cursorName);
    }

    CompletableFuture<SnapshotMetadata> getBucketSnapshotMetadata(long bucketId) {
        return trackRead(bucketId, storage.getBucketSnapshotMetadata(bucketId));
    }

    CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId, long firstSegmentEntryId,
                                                                      long lastSegmentEntryId) {
        return trackRead(bucketId,
                storage.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId));
    }

    CompletableFuture<Long> getBucketSnapshotLength(long bucketId) {
        return trackRead(bucketId, storage.getBucketSnapshotLength(bucketId));
    }

    CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
        readBucketIds.remove(bucketId);
        return storage.deleteBucketSnapshot(bucketId);
    }

    /**
     * Release the snapshots that the tracker has read. The shared storage stays open.
     */
    void close() {
        // Set before the loop: a read that doesn't see the flag has already added its id.
        closed = true;
        readBucketIds.forEach(storage::releaseBucketSnapshot);
    }

    private <T> CompletableFuture<T> trackRead(long bucketId, CompletableFuture<T> readFuture) {
        // The read has started, so the storage may already keep the snapshot open. Adding the id only now
        // ensures that a concurrent delete can't drop the id of a snapshot that is opened after the delete.
        readBucketIds.add(bucketId);
        return readFuture.whenComplete((__, ex) -> {
            if (closed) {
                storage.releaseBucketSnapshot(bucketId);
            }
        });
    }
}
