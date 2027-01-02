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
package org.apache.pulsar.broker.service.scalable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;

/**
 * In-memory versioned view of a scalable topic's segment DAG.
 *
 * <p>This is an immutable snapshot. Mutation methods (split, merge, prune) return new instances
 * with the updated state.
 */
public class SegmentLayout {
    @Getter
    private final long epoch;
    @Getter
    private final long nextSegmentId;
    @Getter
    private final Map<Long, SegmentInfo> allSegments;
    @Getter
    private final Map<Long, SegmentInfo> activeSegments;

    public SegmentLayout(long epoch, long nextSegmentId, Map<Long, SegmentInfo> allSegments) {
        this.epoch = epoch;
        this.nextSegmentId = nextSegmentId;
        this.allSegments = Collections.unmodifiableMap(new LinkedHashMap<>(allSegments));
        this.activeSegments = allSegments.values().stream()
                .filter(SegmentInfo::isActive)
                .collect(Collectors.toUnmodifiableMap(SegmentInfo::segmentId, s -> s));
    }

    public static SegmentLayout fromMetadata(ScalableTopicMetadata metadata) {
        return new SegmentLayout(metadata.getEpoch(), metadata.getNextSegmentId(), metadata.getSegments());
    }

    /**
     * Find the active segment whose hash range contains the given hash value.
     */
    public SegmentInfo findActiveSegment(int hash) {
        for (SegmentInfo segment : activeSegments.values()) {
            if (segment.hashRange().contains(hash)) {
                return segment;
            }
        }
        throw new IllegalStateException("No active segment covers hash: " + hash);
    }

    /**
     * Get the full lineage chain for a segment (ancestors + descendants).
     */
    public List<SegmentInfo> getLineage(long segmentId) {
        List<SegmentInfo> lineage = new ArrayList<>();
        collectAncestors(segmentId, lineage);
        SegmentInfo self = allSegments.get(segmentId);
        if (self != null) {
            lineage.add(self);
        }
        collectDescendants(segmentId, lineage);
        return lineage;
    }

    /**
     * Get direct children of a segment.
     */
    public List<SegmentInfo> getChildren(long segmentId) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            return List.of();
        }
        return segment.childIds().stream()
                .map(allSegments::get)
                .filter(s -> s != null)
                .collect(Collectors.toList());
    }

    /**
     * Get direct parents of a segment.
     */
    public List<SegmentInfo> getParents(long segmentId) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            return List.of();
        }
        return segment.parentIds().stream()
                .map(allSegments::get)
                .filter(s -> s != null)
                .collect(Collectors.toList());
    }

    /**
     * Number of merge operations in a segment's ancestry, including the segment itself.
     *
     * <p>A merge is the only operation that produces a segment with more than one parent
     * (a split produces children with exactly one parent), so the merge depth is the count
     * of segments in this segment's ancestor chain — itself included — that have
     * {@code parentIds.size() >= 2}.
     *
     * <p>Used by auto split/merge (PIP-483) to cap split↔merge churn: a pair is only
     * merge-eligible while neither side's merge depth has reached the configured maximum,
     * which bounds the merge depth of the resulting child.
     *
     * @param segmentId the segment to measure
     * @return the number of merges in this segment's lineage (0 for a never-merged segment)
     */
    public int mergeDepth(long segmentId) {
        int depth = 0;
        Deque<Long> toVisit = new ArrayDeque<>();
        Set<Long> visited = new HashSet<>();
        toVisit.add(segmentId);
        while (!toVisit.isEmpty()) {
            long id = toVisit.poll();
            if (!visited.add(id)) {
                continue;
            }
            SegmentInfo segment = allSegments.get(id);
            if (segment == null) {
                continue;
            }
            if (segment.parentIds().size() >= 2) {
                depth++;
            }
            toVisit.addAll(segment.parentIds());
        }
        return depth;
    }

    /**
     * Produce a new layout by splitting a segment at its midpoint.
     *
     * @param segmentId the active segment to split
     * @param nowMs     wall-clock millis used as the parent's seal time and the
     *                  children's create time. Caller passes a single value so
     *                  CAS retries and follow-up reads agree.
     * @return a new SegmentLayout with the split applied
     */
    public SegmentLayout splitSegment(long segmentId, long nowMs) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            throw new SegmentNotFoundException("Segment not found: " + segmentId);
        }
        if (!segment.isActive()) {
            throw new IllegalArgumentException("Cannot split non-active segment: " + segmentId);
        }

        HashRange[] splitRanges = segment.hashRange().split();
        long newEpoch = epoch + 1;
        long childId1 = nextSegmentId;
        long childId2 = nextSegmentId + 1;

        // PIP-486: a split divides the parent's entry-buckets between its children — N/2 each (at least
        // 1) — so the topic's total stays ≈ the budget as it fans out into more, narrower segments.
        List<Integer> childEntryBucketSplits =
                EntryBucketSplits.equalWidth(Math.max(1, segment.bucketCount() / 2));
        SegmentInfo sealedParent = segment.sealed(newEpoch, nowMs, List.of(childId1, childId2));
        SegmentInfo child1 = SegmentInfo.active(childId1, splitRanges[0],
                List.of(segmentId), newEpoch, nowMs).withEntryBucketSplits(childEntryBucketSplits);
        SegmentInfo child2 = SegmentInfo.active(childId2, splitRanges[1],
                List.of(segmentId), newEpoch, nowMs).withEntryBucketSplits(childEntryBucketSplits);

        Map<Long, SegmentInfo> newSegments = new LinkedHashMap<>(allSegments);
        newSegments.put(segmentId, sealedParent);
        newSegments.put(childId1, child1);
        newSegments.put(childId2, child2);

        return new SegmentLayout(newEpoch, nextSegmentId + 2, newSegments);
    }

    /**
     * Produce a new layout by merging two adjacent active segments.
     *
     * @param segmentId1 the first segment (must be active and adjacent to segmentId2)
     * @param segmentId2 the second segment (must be active and adjacent to segmentId1)
     * @param nowMs      wall-clock millis used as the parents' seal time and the
     *                   merged child's create time
     * @return a new SegmentLayout with the merge applied
     */
    public SegmentLayout mergeSegments(long segmentId1, long segmentId2, long nowMs) {
        return mergeSegments(segmentId1, segmentId2, nowMs, EntryBucketSplits.MAX_BUCKETS);
    }

    /**
     * As {@link #mergeSegments(long, long, long)}, clamping the merged segment's entry-bucket
     * count to {@code maxBucketsPerSegment} (the configured per-segment ceiling): the merged
     * segment recovers the parents' buckets, but never past the hard ceiling.
     */
    public SegmentLayout mergeSegments(long segmentId1, long segmentId2, long nowMs,
                                       int maxBucketsPerSegment) {
        SegmentInfo seg1 = allSegments.get(segmentId1);
        SegmentInfo seg2 = allSegments.get(segmentId2);
        if (seg1 == null || seg2 == null) {
            throw new SegmentNotFoundException("Segment not found: " + segmentId1 + ", " + segmentId2);
        }
        if (!seg1.isActive() || !seg2.isActive()) {
            throw new IllegalArgumentException("Both segments must be active");
        }
        if (!seg1.hashRange().isAdjacentTo(seg2.hashRange())) {
            throw new IllegalArgumentException("Segments are not adjacent: "
                    + seg1.hashRange() + " and " + seg2.hashRange());
        }

        long newEpoch = epoch + 1;
        long mergedId = nextSegmentId;
        HashRange mergedRange = seg1.hashRange().merge(seg2.hashRange());

        // PIP-486: a merge is the inverse of a split — the merged segment recovers both parents' buckets
        // (N1 + N2), so the topic's total entry-bucket count stays ≈ the budget as segments coalesce.
        List<Integer> mergedEntryBucketSplits = EntryBucketSplits.equalWidth(
                Math.min(seg1.bucketCount() + seg2.bucketCount(), maxBucketsPerSegment));
        SegmentInfo sealed1 = seg1.sealed(newEpoch, nowMs, List.of(mergedId));
        SegmentInfo sealed2 = seg2.sealed(newEpoch, nowMs, List.of(mergedId));
        SegmentInfo merged = SegmentInfo.active(mergedId, mergedRange,
                List.of(segmentId1, segmentId2), newEpoch, nowMs)
                .withEntryBucketSplits(mergedEntryBucketSplits);

        Map<Long, SegmentInfo> newSegments = new LinkedHashMap<>(allSegments);
        newSegments.put(segmentId1, sealed1);
        newSegments.put(segmentId2, sealed2);
        newSegments.put(mergedId, merged);

        return new SegmentLayout(newEpoch, nextSegmentId + 1, newSegments);
    }

    /**
     * Produce a new layout by rebucketing a segment: seal it and create a single successor
     * with the <b>same hash range</b> but a new entry-bucket boundary list (PIP-486 "rebucket
     * rollover"). A segment's bucketing is immutable for its life, so changing N is a layout
     * operation: the sealed predecessor drains under its old buckets while the successor takes
     * new writes under the new ones — the ordinary seal → successor flow, so per-key order
     * across the change is preserved by the existing machinery.
     *
     * @param segmentId the active segment to rebucket
     * @param newSplits the successor's entry-bucket split points (ascending start hashes of
     *                  buckets {@code 1..N-1}; empty = a single bucket spanning the ring)
     * @param nowMs     wall-clock millis used as the parent's seal time and the successor's
     *                  create time
     * @return a new SegmentLayout with the rollover applied
     */
    public SegmentLayout rebucketSegment(long segmentId, List<Integer> newSplits, long nowMs) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            throw new IllegalArgumentException("Segment not found: " + segmentId);
        }
        if (!segment.isActive()) {
            throw new IllegalArgumentException("Cannot rebucket non-active segment: " + segmentId);
        }
        if (newSplits.equals(segment.entryBucketSplits())) {
            throw new IllegalArgumentException(
                    "Segment " + segmentId + " already has the requested entry-bucket splits");
        }

        long newEpoch = epoch + 1;
        long successorId = nextSegmentId;
        SegmentInfo sealedParent = segment.sealed(newEpoch, nowMs, List.of(successorId));
        SegmentInfo successor = SegmentInfo.active(successorId, segment.hashRange(),
                List.of(segmentId), newEpoch, nowMs).withEntryBucketSplits(newSplits);

        Map<Long, SegmentInfo> newSegments = new LinkedHashMap<>(allSegments);
        newSegments.put(segmentId, sealedParent);
        newSegments.put(successorId, successor);

        return new SegmentLayout(newEpoch, nextSegmentId + 1, newSegments);
    }

    /**
     * Prune an expired segment from the DAG. The segment must be sealed. It is dropped from
     * its children's parent lists without linking them to its own parents, so callers prune
     * a segment only once none of its parents are left in the DAG (ancestors first).
     *
     * @param segmentId the segment to prune
     * @return a new SegmentLayout with the segment removed
     */
    public SegmentLayout pruneSegment(long segmentId) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            throw new IllegalArgumentException("Segment not found: " + segmentId);
        }
        if (segment.isActive()) {
            throw new IllegalArgumentException("Cannot prune an active segment: " + segmentId);
        }

        Map<Long, SegmentInfo> newSegments = new LinkedHashMap<>(allSegments);
        newSegments.remove(segmentId);

        // Remove this segment from its children's parent lists
        for (long childId : segment.childIds()) {
            SegmentInfo child = newSegments.get(childId);
            if (child != null) {
                List<Long> newParentIds = child.parentIds().stream()
                        .filter(id -> id != segmentId)
                        .collect(Collectors.toList());
                newSegments.put(childId, child.withParentIds(newParentIds));
            }
        }

        // Remove this segment from its parents' child lists
        for (long parentId : segment.parentIds()) {
            SegmentInfo parent = newSegments.get(parentId);
            if (parent != null) {
                List<Long> newChildIds = parent.childIds().stream()
                        .filter(id -> id != segmentId)
                        .collect(Collectors.toList());
                newSegments.put(parentId, parent.withChildIds(newChildIds));
            }
        }

        return new SegmentLayout(epoch + 1, nextSegmentId, newSegments);
    }

    /**
     * Convert back to metadata for persistence, carrying over the non-layout fields
     * (properties, per-topic auto-scale policy, deleted mark) from the record being replaced.
     * Layout mutations must never silently drop fields they don't model.
     */
    public ScalableTopicMetadata toMetadata(ScalableTopicMetadata original) {
        return ScalableTopicMetadata.builder()
                .epoch(epoch)
                .nextSegmentId(nextSegmentId)
                .segments(new LinkedHashMap<>(allSegments))
                .properties(original.getProperties())
                .autoScalePolicy(original.getAutoScalePolicy())
                .deleted(original.isDeleted())
                .build();
    }

    private void collectAncestors(long segmentId, List<SegmentInfo> result) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            return;
        }
        for (long parentId : segment.parentIds()) {
            collectAncestors(parentId, result);
            SegmentInfo parent = allSegments.get(parentId);
            if (parent != null) {
                result.add(parent);
            }
        }
    }

    private void collectDescendants(long segmentId, List<SegmentInfo> result) {
        SegmentInfo segment = allSegments.get(segmentId);
        if (segment == null) {
            return;
        }
        for (long childId : segment.childIds()) {
            SegmentInfo child = allSegments.get(childId);
            if (child != null) {
                result.add(child);
            }
            collectDescendants(childId, result);
        }
    }
}
