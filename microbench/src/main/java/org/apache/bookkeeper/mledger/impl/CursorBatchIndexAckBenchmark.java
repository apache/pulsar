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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.BatchedEntryDeletionIndexInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Encodes a cursor checkpoint with only the last message of each batch still unacknowledged.
 * Both paths reuse a warmed {@link PositionInfo} and serialize all batch indexes without truncation.
 * The benchmark excludes truncation checks, cursor locking and storage I/O.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class CursorBatchIndexAckBenchmark {
    private static final int ENTRIES_PER_LEDGER = 50_000;
    private static final Position MARK_DELETE = PositionFactory.create(99_999, ENTRIES_PER_LEDGER - 1);

    @Param({"1", "1000", "50000", "200000"})
    public int entryCount;

    @Param({"64", "1000"})
    public int batchSize;

    private Map<Position, BitSet> indexes;
    private final PositionInfo checkpoint = new PositionInfo();

    @Setup
    public void setup() {
        var batches = new ConcurrentSkipListMap<Position, BitSet>();
        for (int i = 0; i < entryCount; i++) {
            BitSet remaining = new BitSet(batchSize);
            remaining.set(batchSize - 1);
            long ledgerId = MARK_DELETE.getLedgerId() + 1 + i / ENTRIES_PER_LEDGER;
            batches.put(PositionFactory.create(ledgerId, i % ENTRIES_PER_LEDGER), remaining);
        }
        indexes = batches.tailMap(MARK_DELETE, false);
        if (!Arrays.equals(listAndCopy(), direct())) {
            throw new IllegalStateException("Batch index checkpoints differ");
        }
    }

    @Benchmark
    public byte[] listAndCopy() {
        List<BatchedEntryDeletionIndexInfo> entries = new ArrayList<>();
        var iterator = indexes.entrySet().iterator();
        while (iterator.hasNext() && entries.size() < entryCount) {
            var entry = iterator.next();
            var info = new BatchedEntryDeletionIndexInfo();
            info.setPosition().setLedgerId(entry.getKey().getLedgerId()).setEntryId(entry.getKey().getEntryId());
            for (long word : entry.getValue().toLongArray()) {
                info.addDeleteSet(word);
            }
            entries.add(info);
        }
        return resetCheckpoint().addAllBatchedEntryDeletionIndexInfos(entries).toByteArray();
    }

    @Benchmark
    public byte[] direct() {
        resetCheckpoint();
        ManagedCursorImpl.addBatchDeletedIndexes(indexes, entryCount, checkpoint::addBatchedEntryDeletionIndexInfo);
        return checkpoint.toByteArray();
    }

    private PositionInfo resetCheckpoint() {
        return checkpoint.clear().setLedgerId(MARK_DELETE.getLedgerId()).setEntryId(MARK_DELETE.getEntryId());
    }
}
