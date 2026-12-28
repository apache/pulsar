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
package org.apache.bookkeeper.mledger.util;

import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.compareToWithAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetOverlap;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PositionAckSetUtilTest {

    @DataProvider
    public static Object[][] batchSizes() {
        return new Object[][] {{1}, {2}, {63}, {64}, {65}, {128}, {130}, {192}};
    }

    @Test(dataProvider = "batchSizes")
    public void isAckSetOverlapTest(int batchSize) {
        List<BitSet> acknowledgments = new ArrayList<>();
        // Nothing, all messages, and each word without a set bit
        acknowledgments.add(new BitSet());
        for (int from = 0; from < batchSize; from += 64) {
            acknowledgments.add(range(from, Math.min(from + 64, batchSize)));
            acknowledgments.add(range(from, batchSize));
            acknowledgments.add(range(0, Math.min(from + 64, batchSize)));
        }
        // Single messages at the ends of the words
        for (int index : new int[] {0, 1, 62, 63, 64, 65, 127, 128, 129, 191}) {
            if (index < batchSize) {
                acknowledgments.add(range(index, index + 1));
            }
        }
        for (BitSet first : acknowledgments) {
            for (BitSet second : acknowledgments) {
                for (long[] firstAckSet : ackSets(first, batchSize)) {
                    for (long[] secondAckSet : ackSets(second, batchSize)) {
                        assertEquals(isAckSetOverlap(firstAckSet, secondAckSet, batchSize), first.intersects(second),
                                "acknowledged " + first + " and " + second + ", ack sets "
                                        + Arrays.toString(firstAckSet) + " and " + Arrays.toString(secondAckSet));
                    }
                }
            }
        }
    }

    private static BitSet range(int from, int to) {
        BitSet range = new BitSet();
        range.set(from, to);
        return range;
    }

    /** The ack set without and with its trailing empty words, and with the bits behind the batch set. */
    private static List<long[]> ackSets(BitSet acknowledged, int batchSize) {
        int words = (batchSize + 63) / 64;
        BitSet ackSet = range(0, batchSize);
        ackSet.andNot(acknowledged);
        BitSet filled = range(0, words * 64);
        filled.andNot(acknowledged);
        return List.of(ackSet.toLongArray(), Arrays.copyOf(ackSet.toLongArray(), words), filled.toLongArray());
    }

    @Test
    public void isAckSetOverlapWithoutAckSetOrBatchSizeTest() {
        long[] all = new long[0];
        assertFalse(isAckSetOverlap(null, all, 2));
        assertFalse(isAckSetOverlap(all, null, 2));
        assertFalse(isAckSetOverlap(all, all, 0));
        assertFalse(isAckSetOverlap(new long[] {0b01}, new long[] {0b01, 0b10}, 0));
        assertTrue(isAckSetOverlap(all, all, 1));
    }

    @Test
    public void andAckSetTrimsTrailingZeroWordsTest() {
        // High words AND to zero → result must be trimmed like BitSet#toLongArray would
        assertEquals(andAckSet(new long[]{-1L, 0b01L}, new long[]{-1L, 0b10L}), new long[]{-1L});
        assertEquals(andAckSet(new long[]{0b01L}, new long[]{0b10L}), new long[0]);
    }

    @Test
    public void compareToWithAckSetForCumulativeAckTest() {
        Position positionOne = PositionFactory.create(1, 1);
        Position positionTwo = PositionFactory.create(1, 2);
        assertEquals(compareToWithAckSet(positionOne, positionTwo), -1);
        positionTwo = PositionFactory.create(2, 1);
        assertEquals(compareToWithAckSet(positionOne, positionTwo), -1);
        positionTwo = PositionFactory.create(0, 1);
        assertEquals(compareToWithAckSet(positionOne, positionTwo), 1);
        positionTwo = PositionFactory.create(1, 0);
        assertEquals(compareToWithAckSet(positionOne, positionTwo), 1);
        positionTwo = PositionFactory.create(1, 1);
        assertEquals(compareToWithAckSet(positionOne, positionTwo), 0);

        BitSet bitSetOne = new BitSet();
        BitSet bitSetTwo = new BitSet();
        bitSetOne.set(0, 63);
        bitSetTwo.set(0, 63);
        bitSetOne.clear(0, 10);
        bitSetTwo.clear(0, 10);
        positionOne = AckSetStateUtil.createPositionWithAckSet(1, 1, bitSetOne.toLongArray());
        positionTwo = AckSetStateUtil.createPositionWithAckSet(1, 1, bitSetTwo.toLongArray());
        assertEquals(compareToWithAckSet(positionOne, positionTwo), 0);

        bitSetOne.clear(10, 12);
        AckSetState positionOneAckSetState = AckSetStateUtil.getAckSetState(positionOne);
        positionOneAckSetState.setAckSet(bitSetOne.toLongArray());
        assertEquals(compareToWithAckSet(positionOne, positionTwo), 2);

        bitSetOne.set(8, 12);
        positionOneAckSetState.setAckSet(bitSetOne.toLongArray());
        assertEquals(compareToWithAckSet(positionOne, positionTwo), -2);
    }

    @Test
    public void andAckSetTest() {
        Position positionOne = AckSetStateUtil.createPositionWithAckSet(1, 1, new long[0]);
        Position positionTwo = AckSetStateUtil.createPositionWithAckSet(1, 2, new long[0]);
        BitSet bitSetOne = new BitSet();
        BitSet bitSetTwo = new BitSet();
        bitSetOne.set(0);
        bitSetOne.set(2);
        bitSetOne.set(4);
        bitSetOne.set(6);
        bitSetOne.set(8);
        AckSetState positionOneAckSetState = AckSetStateUtil.getAckSetState(positionOne);
        positionOneAckSetState.setAckSet(bitSetOne.toLongArray());
        AckSetState positionTwoAckSetState = AckSetStateUtil.getAckSetState(positionTwo);
        positionTwoAckSetState.setAckSet(bitSetTwo.toLongArray());
        andAckSet(positionOne, positionTwo);
        BitSetRecyclable bitSetRecyclable = BitSetRecyclable.valueOf(positionOneAckSetState.getAckSet());
        assertTrue(bitSetRecyclable.isEmpty());

        bitSetTwo.set(2);
        bitSetTwo.set(4);

        positionOneAckSetState.setAckSet(bitSetOne.toLongArray());
        positionTwoAckSetState.setAckSet(bitSetTwo.toLongArray());
        andAckSet(positionOne, positionTwo);

        bitSetRecyclable = BitSetRecyclable.valueOf(positionOneAckSetState.getAckSet());
        BitSetRecyclable bitSetRecyclableTwo = BitSetRecyclable.valueOf(bitSetTwo.toLongArray());
        assertEquals(bitSetRecyclable, bitSetRecyclableTwo);

    }
}
