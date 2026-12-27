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

import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;

public class PositionAckSetUtil {

    /**
     * Returns whether a message of the batch is acknowledged in both ack sets, where its bit is 0. Trailing words
     * without a set bit can be missing in an ack set, so an empty one means that all messages are acknowledged.
     *
     * @param ackSet an ack set, or null if there is none
     * @param otherAckSet an ack set, or null if there is none
     * @param batchSize the number of messages in the batch. If it isn't known (0), no overlap can be found.
     */
    public static boolean isAckSetOverlap(long[] ackSet, long[] otherAckSet, int batchSize) {
        if (ackSet == null || otherAckSet == null) {
            return false;
        }
        for (int word = 0, remaining = batchSize; remaining > 0; word++, remaining -= Long.SIZE) {
            long acknowledgedInBoth = ~(wordOf(ackSet, word) | wordOf(otherAckSet, word));
            long messages = remaining >= Long.SIZE ? -1L : (1L << remaining) - 1;
            if ((acknowledgedInBoth & messages) != 0) {
                return true;
            }
        }
        return false;
    }

    private static long wordOf(long[] ackSet, int word) {
        return word < ackSet.length ? ackSet[word] : 0;
    }

    //This method is do `and` operation for position's ack set
    public static void andAckSet(Position currentPosition, Position otherPosition) {
        if (currentPosition == null || otherPosition == null) {
            return;
        }
        AckSetState currentAckSetState = AckSetStateUtil.getAckSetState(currentPosition);
        AckSetState otherAckSetState = AckSetStateUtil.getAckSetState(otherPosition);
        currentAckSetState.setAckSet(andAckSet(currentAckSetState.getAckSet(), otherAckSetState.getAckSet()));
    }

    //This method is do `and` operation for ack set
    public static long[] andAckSet(long[] firstAckSet, long[] secondAckSet) {
        BitSetRecyclable thisAckSet = BitSetRecyclable.valueOf(firstAckSet);
        BitSetRecyclable otherAckSet = BitSetRecyclable.valueOf(secondAckSet);
        thisAckSet.and(otherAckSet);
        long[] ackSet = thisAckSet.toLongArray();
        thisAckSet.recycle();
        otherAckSet.recycle();
        return ackSet;
    }

    public static boolean isAckSetEmpty(long[] ackSet) {
        BitSetRecyclable bitSet =  BitSetRecyclable.create().resetWords(ackSet);
        boolean isEmpty = bitSet.isEmpty();
        bitSet.recycle();
        return isEmpty;
    }

    //This method is compare two position which position is bigger than another one.
    //When the ledgerId and entryId in this position is same to another one and two position all have ack set, it will
    //compare the ack set next bit index is bigger than another one.
    public static int compareToWithAckSet(Position currentPosition, Position otherPosition) {
        if (currentPosition == null || otherPosition == null) {
            throw new IllegalArgumentException("Two positions can't be null! "
                    + "current position : [" + currentPosition + "] other position : [" + otherPosition + "]");
        }
        int result = currentPosition.compareTo(otherPosition);
        if (result == 0) {
            BitSetRecyclable otherAckSet;
            BitSetRecyclable currentAckSet;

            long[] otherAckSetArr = AckSetStateUtil.getAckSetArrayOrNull(otherPosition);
            if (otherAckSetArr == null) {
                otherAckSet = BitSetRecyclable.create();
            } else {
                otherAckSet = BitSetRecyclable.valueOf(otherAckSetArr);
            }

            long[] currentAckSetArr = AckSetStateUtil.getAckSetArrayOrNull(currentPosition);
            if (currentAckSetArr == null) {
                currentAckSet = BitSetRecyclable.create();
            } else {
                currentAckSet = BitSetRecyclable.valueOf(currentAckSetArr);
            }

            if (currentAckSet.isEmpty() || otherAckSet.isEmpty()) {
                //when ack set is empty, the nextSetBit will return -1, so we should return the inverse value.
                result = -(currentAckSet.nextSetBit(0) - otherAckSet.nextSetBit(0));
            } else {
                result = currentAckSet.nextSetBit(0) - otherAckSet.nextSetBit(0);
            }
            currentAckSet.recycle();
            otherAckSet.recycle();
        }
        return result;
    }

}
