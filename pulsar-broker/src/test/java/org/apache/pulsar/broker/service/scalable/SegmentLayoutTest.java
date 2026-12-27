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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.testng.annotations.Test;

public class SegmentLayoutTest {

    @Test
    public void testInitialLayout() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        assertEquals(layout.getEpoch(), 0);
        assertEquals(layout.getActiveSegments().size(), 2);
        assertEquals(layout.getAllSegments().size(), 2);

        SegmentInfo seg0 = layout.getAllSegments().get(0L);
        SegmentInfo seg1 = layout.getAllSegments().get(1L);
        assertNotNull(seg0);
        assertNotNull(seg1);

        assertEquals(seg0.hashRange(), HashRange.of(0x0000, 0x7FFF));
        assertEquals(seg1.hashRange(), HashRange.of(0x8000, 0xFFFF));
        assertTrue(seg0.isActive());
        assertTrue(seg1.isActive());
    }

    @Test
    public void testSingleSegmentInitialLayout() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        assertEquals(layout.getActiveSegments().size(), 1);
        SegmentInfo seg = layout.getAllSegments().get(0L);
        assertEquals(seg.hashRange(), HashRange.full());
    }

    @Test
    public void testFourSegmentInitialLayout() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(4, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        assertEquals(layout.getActiveSegments().size(), 4);
        // Verify ranges cover the full space without gaps
        int expectedStart = 0;
        for (int i = 0; i < 4; i++) {
            SegmentInfo seg = layout.getAllSegments().get((long) i);
            assertEquals(seg.hashRange().start(), expectedStart);
            expectedStart = seg.hashRange().end() + 1;
        }
        // Last segment should end at 0xFFFF
        assertEquals(layout.getAllSegments().get(3L).hashRange().end(), 0xFFFF);
    }

    @Test
    public void testFindActiveSegment() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        SegmentInfo found = layout.findActiveSegment(0x1000);
        assertEquals(found.segmentId(), 0);

        found = layout.findActiveSegment(0x9000);
        assertEquals(found.segmentId(), 1);
    }

    @Test
    public void testSplitSegment() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        assertEquals(afterSplit.getEpoch(), 1);
        assertEquals(afterSplit.getActiveSegments().size(), 3); // 1 original + 2 new
        assertEquals(afterSplit.getAllSegments().size(), 4); // 2 original + 2 new

        // Original segment should be sealed
        SegmentInfo sealed = afterSplit.getAllSegments().get(0L);
        assertTrue(sealed.isSealed());
        assertEquals(sealed.childIds(), List.of(2L, 3L));

        // New segments should be active
        SegmentInfo child1 = afterSplit.getAllSegments().get(2L);
        SegmentInfo child2 = afterSplit.getAllSegments().get(3L);
        assertTrue(child1.isActive());
        assertTrue(child2.isActive());
        assertEquals(child1.parentIds(), List.of(0L));
        assertEquals(child2.parentIds(), List.of(0L));

        // Ranges should cover the original range
        assertEquals(child1.hashRange(), HashRange.of(0x0000, 0x3FFF));
        assertEquals(child2.hashRange(), HashRange.of(0x4000, 0x7FFF));
    }

    @Test
    public void testSplitNonActiveSegment() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        // Segment 0 is now sealed, cannot split again
        assertThrows(IllegalArgumentException.class, () -> afterSplit.splitSegment(0, 0L));
    }

    @Test
    public void testSplitAndMergeUnknownSegmentThrowSegmentNotFound() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        assertThrows(SegmentNotFoundException.class, () -> layout.splitSegment(99, 0L));
        try {
            layout.mergeSegments(0, 99, 0L);
            org.testng.Assert.fail("expected SegmentNotFoundException");
        } catch (SegmentNotFoundException e) {
            assertTrue(e.getMessage().contains("0"));
            assertTrue(e.getMessage().contains("99"));
        }
        assertThrows(SegmentNotFoundException.class, () -> layout.mergeSegments(99, 0, 0L));
    }

    @Test
    public void testMergeSegments() {
        // Start with 2 segments, split seg-0, then merge the children back
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L); // seg-2 [0000-3fff], seg-3 [4000-7fff]

        SegmentLayout afterMerge = afterSplit.mergeSegments(2, 3, 0L);

        assertEquals(afterMerge.getEpoch(), 2);
        assertEquals(afterMerge.getActiveSegments().size(), 2); // merged + seg-1

        // Children should be sealed
        assertTrue(afterMerge.getAllSegments().get(2L).isSealed());
        assertTrue(afterMerge.getAllSegments().get(3L).isSealed());

        // Merged segment should be active with original range
        SegmentInfo merged = afterMerge.getAllSegments().get(4L);
        assertTrue(merged.isActive());
        assertEquals(merged.hashRange(), HashRange.of(0x0000, 0x7FFF));
        assertEquals(merged.parentIds(), List.of(2L, 3L));
    }

    @Test
    public void testRebucketSegment() {
        // 1 segment, budget 4 -> the initial segment has N=4 buckets.
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        SegmentLayout after = layout.rebucketSegment(0, EntryBucketSplits.equalWidth(8), 123L);

        assertEquals(after.getEpoch(), 1);
        assertEquals(after.getActiveSegments().size(), 1);
        assertEquals(after.getAllSegments().size(), 2);

        SegmentInfo sealed = after.getAllSegments().get(0L);
        assertTrue(sealed.isSealed());
        assertEquals(sealed.childIds(), List.of(1L));
        assertEquals(sealed.sealedAtMs(), 123L);

        // The successor keeps the range and carries the new bucketing.
        SegmentInfo successor = after.getAllSegments().get(1L);
        assertTrue(successor.isActive());
        assertEquals(successor.parentIds(), List.of(0L));
        assertEquals(successor.hashRange(), sealed.hashRange());
        assertEquals(successor.bucketCount(), 8);
        assertEquals(successor.createdAtMs(), 123L);
    }

    @Test
    public void testRebucketRejectsInvalidTargets() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        // Unknown segment.
        assertThrows(IllegalArgumentException.class,
                () -> layout.rebucketSegment(99, EntryBucketSplits.equalWidth(8), 0L));
        // Unchanged bucketing (initial segment already has N=4).
        assertThrows(IllegalArgumentException.class,
                () -> layout.rebucketSegment(0, EntryBucketSplits.equalWidth(4), 0L));
        // Sealed segment.
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);
        assertThrows(IllegalArgumentException.class,
                () -> afterSplit.rebucketSegment(0, EntryBucketSplits.equalWidth(8), 0L));
    }

    @Test
    public void testSplitRecordsWallClockTimestamps() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        long splitAt = 1_700_000_000_000L;
        SegmentLayout after = layout.splitSegment(0, splitAt);

        // Parent gets sealedAtMs = splitAt; createdAtMs is preserved from layout creation.
        SegmentInfo parent = after.getAllSegments().get(0L);
        assertTrue(parent.isSealed());
        assertEquals(parent.sealedAtMs(), splitAt);
        assertTrue(parent.createdAtMs() > 0, "createdAtMs must be set at create time");

        // Both children get createdAtMs = splitAt and sealedAtMs = -1 (active).
        // initialMetadata(1) has nextSegmentId=1, so split-children are 1 and 2.
        SegmentInfo child1 = after.getAllSegments().get(1L);
        SegmentInfo child2 = after.getAllSegments().get(2L);
        assertEquals(child1.createdAtMs(), splitAt);
        assertEquals(child2.createdAtMs(), splitAt);
        assertEquals(child1.sealedAtMs(), -1L);
        assertEquals(child2.sealedAtMs(), -1L);
    }

    @Test
    public void testMergeRecordsWallClockTimestamps() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        long splitAt = 1_700_000_000_000L;
        SegmentLayout afterSplit = layout.splitSegment(0, splitAt);
        long mergeAt = splitAt + 60_000L;
        SegmentLayout afterMerge = afterSplit.mergeSegments(2, 3, mergeAt);

        // Both sealed split-children carry sealedAtMs = mergeAt.
        assertEquals(afterMerge.getAllSegments().get(2L).sealedAtMs(), mergeAt);
        assertEquals(afterMerge.getAllSegments().get(3L).sealedAtMs(), mergeAt);

        // Merged child has createdAtMs = mergeAt.
        SegmentInfo merged = afterMerge.getAllSegments().get(4L);
        assertEquals(merged.createdAtMs(), mergeAt);
        assertEquals(merged.sealedAtMs(), -1L);
    }

    @Test
    public void testMergeNonAdjacentSegments() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(4, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        // Segments 0 and 2 are not adjacent
        assertThrows(IllegalArgumentException.class, () -> layout.mergeSegments(0, 2, 0L));
    }

    @Test
    public void testPruneSegment() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        // Prune sealed segment 0
        SegmentLayout afterPrune = afterSplit.pruneSegment(0);

        assertFalse(afterPrune.getAllSegments().containsKey(0L));
        // Children should have empty parent lists now
        assertEquals(afterPrune.getAllSegments().get(2L).parentIds(), List.of());
        assertEquals(afterPrune.getAllSegments().get(3L).parentIds(), List.of());
    }

    @Test
    public void testCannotPruneActiveSegment() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);

        assertThrows(IllegalArgumentException.class, () -> layout.pruneSegment(0));
    }

    @Test
    public void testGetChildren() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        List<SegmentInfo> children = afterSplit.getChildren(0);
        assertEquals(children.size(), 2);
        assertEquals(children.get(0).segmentId(), 1);
        assertEquals(children.get(1).segmentId(), 2);
    }

    @Test
    public void testGetParents() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        List<SegmentInfo> parents = afterSplit.getParents(1);
        assertEquals(parents.size(), 1);
        assertEquals(parents.get(0).segmentId(), 0);

        // Root has no parents
        assertEquals(afterSplit.getParents(0).size(), 0);
    }

    @Test
    public void testGetLineage() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(1, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        List<SegmentInfo> lineage = afterSplit.getLineage(0);
        // Lineage of seg-0: itself + its two children
        assertEquals(lineage.size(), 3);
    }

    @Test
    public void testToMetadata() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of("key", "value"));
        // A layout mutation must round-trip every non-layout field, not just properties.
        metadata.setAutoScalePolicy(org.apache.pulsar.common.policies.data.AutoScalePolicyOverride
                .builder().enabled(false).maxSegments(8).build());
        metadata.setDeleted(true);
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);

        ScalableTopicMetadata restored = afterSplit.toMetadata(metadata);
        assertEquals(restored.getEpoch(), 1);
        assertEquals(restored.getNextSegmentId(), 4);
        assertEquals(restored.getSegments().size(), 4);
        assertEquals(restored.getProperties().get("key"), "value");
        assertEquals(restored.getAutoScalePolicy(), metadata.getAutoScalePolicy(),
                "split/merge must not drop the per-topic auto-scale policy");
        assertTrue(restored.isDeleted(), "split/merge must not drop the deleted mark");
    }

    @Test
    public void testNextSegmentIdAdvances() {
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        assertEquals(layout.getNextSegmentId(), 2);

        SegmentLayout split1 = layout.splitSegment(0, 0L);
        assertEquals(split1.getNextSegmentId(), 4);

        SegmentLayout split2 = split1.splitSegment(1, 0L);
        assertEquals(split2.getNextSegmentId(), 6);
    }

    @Test
    public void testMergeDepthZeroForNeverMergedSegments() {
        SegmentLayout layout = SegmentLayout.fromMetadata(
                ScalableTopicController.createInitialMetadata(2, 4, Map.of()));
        assertEquals(layout.mergeDepth(0), 0);
        assertEquals(layout.mergeDepth(1), 0);

        // Splits never increase merge depth.
        SegmentLayout afterSplit = layout.splitSegment(0, 0L);
        assertEquals(afterSplit.mergeDepth(2), 0);
        assertEquals(afterSplit.mergeDepth(3), 0);
    }

    @Test
    public void testMergeDepthCountsMergesInLineage() {
        // split(0) → {1,2}; merge(1,2) → {3}; split(3) → {4,5}.
        SegmentLayout layout = SegmentLayout
                .fromMetadata(ScalableTopicController.createInitialMetadata(1, 4, Map.of()))
                .splitSegment(0, 0L)
                .mergeSegments(1, 2, 0L)
                .splitSegment(3, 0L);

        // The merged node 3 contributes one merge to the ancestry of 4 and 5.
        assertEquals(layout.mergeDepth(3), 1);
        assertEquals(layout.mergeDepth(4), 1);
        assertEquals(layout.mergeDepth(5), 1);

        // A second merge in the lineage bumps it to 2.
        SegmentLayout twice = layout.mergeSegments(4, 5, 0L);
        long mergedAgain = twice.getNextSegmentId() - 1;
        assertEquals(twice.mergeDepth(mergedAgain), 2);
    }
}
