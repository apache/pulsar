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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainerTest.MockManagedCursor;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.testng.annotations.Test;

public class ManagedCursorContainerRemovalTest extends MockedBookKeeperTestCase {
    @Test
    public void testRemoveCursorWithIntermediateUpdateMaintainsMinimum() {
        ManagedCursorContainer container = new ManagedCursorContainer();
        int[] ranks = {9, 9, 9, 12, 6, 8, 4};
        Map<String, MockManagedCursor> cursors = new LinkedHashMap<>();
        for (int i = 0; i < ranks.length; i++) {
            String name = Character.toString('a' + i);
            Position position = PositionFactory.create(ranks[i], 0);
            MockManagedCursor cursor = new MockManagedCursor(container, name, position);
            cursors.put(name, cursor);
            container.add(cursor, position);
        }
        container.removeCursor("b");
        cursors.get("e").markDelete(PositionFactory.create(9, 0));
        container.removeCursor("g");
        assertEquals(container.getSlowestReaderPosition(), PositionFactory.create(8, 0),
                "The heap must report the real slowest cursor");
    }

    @Test
    public void testTrimRetainsLedgerBeforeSlowestCursorPosition() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setEnsembleSize(1).setWriteQuorumSize(1).setAckQuorumSize(1);
        config.setMaxEntriesPerLedger(3);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        // Keep all data while arranging the sequential cursor operations.
        config.setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("heap-trim-verification", config);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 39; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        // Rank n denotes the first entry of data ledger n, leaving two entries unacknowledged.
        Position p4 = positions.get(9);
        Position p6 = positions.get(15);
        Position p8 = positions.get(21);
        Position p9 = positions.get(24);
        Position p12 = positions.get(33);
        assertTrue(p8.getLedgerId() < p9.getLedgerId());
        assertEquals(p8.getEntryId(), 0L);
        Map<String, ManagedCursor> cursors = new LinkedHashMap<>();
        for (String name : List.of("a", "b", "c", "d", "e", "f", "g")) {
            cursors.put(name, ledger.openCursor(name, InitialPosition.Earliest));
        }
        // All cursors start at the same earliest position; only forward acknowledgements follow.
        for (String name : List.of("b", "d", "g", "a", "f", "c", "e")) {
            Position target = switch (name) {
                case "d" -> p12;
                case "g" -> p4;
                case "f" -> p8;
                case "e" -> p6;
                default -> p9;
            };
            cursors.get(name).markDelete(target);
        }
        ledger.deleteCursor("b");
        cursors.get("e").markDelete(p9);
        ledger.deleteCursor("g");
        CompletableFuture<Void> arrangeTrim = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(arrangeTrim);
        arrangeTrim.get(10, TimeUnit.SECONDS);

        ManagedCursor slowest = cursors.get("f");
        assertEquals(slowest.getMarkDeletedPosition(), p8);
        assertTrue(bkc.getLedgers().contains(p8.getLedgerId()));

        config.setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
        CompletableFuture<Void> trim = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trim);
        trim.get(10, TimeUnit.SECONDS);
        assertFalse(ledger.getLedgersInfo().containsKey(p6.getLedgerId()),
                "Trimming must remove the fully acknowledged ledger");
        assertTrue(ledger.getLedgersInfo().containsKey(p8.getLedgerId()),
                "Trimming must retain the ledger with two entries still unacknowledged by durable cursor f");
        assertTrue(bkc.getLedgers().contains(p8.getLedgerId()),
                "Trimming must not delete the BookKeeper ledger with unacknowledged entries");
        assertEquals(ledger.getCursors().getSlowestReaderPosition(), p8,
                "The slowest cursor position must be the minimum across all cursors");
    }
}
