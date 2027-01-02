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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import java.util.ArrayList;
import java.util.List;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorRepositionNotificationTest extends MockedBookKeeperTestCase {

    private enum Moves {
        SEEK_THEN_SEEK, REWIND_THEN_READ, REWIND_THEN_ACK
    }

    @DataProvider
    public Object[][] positionUpdates() {
        return new Object[][] {
                {false, Moves.SEEK_THEN_SEEK}, {true, Moves.SEEK_THEN_SEEK},
                {false, Moves.REWIND_THEN_READ}, {true, Moves.REWIND_THEN_READ},
                {false, Moves.REWIND_THEN_ACK}, {true, Moves.REWIND_THEN_ACK}
        };
    }

    @Test(dataProvider = "positionUpdates", timeOut = 30000)
    public void testDelayedRepositionNotification(boolean expectedReadCount, Moves moves) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        config.setReadAheadEnabled(false);
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open("delayed-reposition", config);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            positions.add(original.addEntry(new byte[]{(byte) i}));
        }
        @Cleanup
        ManagedLedgerImpl ledger = spy(original);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor", InitialPosition.Earliest);

        boolean seek = moves == Moves.SEEK_THEN_SEEK;
        Position delayed = seek ? positions.get(8) : positions.get(0);
        if (!seek) {
            cursor.seek(positions.get(8));
        }
        // The cursor publishes its position under the write lock. Hold just the subsequent notification.
        clearInvocations(ledger);
        doNothing().doCallRealMethod().when(ledger).onCursorReadPositionUpdated(cursor, delayed);
        if (seek) {
            cursor.seek(delayed);
        } else {
            cursor.rewind();
        }
        verify(ledger).onCursorReadPositionUpdated(cursor, delayed);
        assertThat(cursor.getReadPosition()).isEqualTo(delayed);

        Position expected = switch (moves) {
            case SEEK_THEN_SEEK -> {
                cursor.seek(positions.get(2));
                yield positions.get(2);
            }
            case REWIND_THEN_READ -> {
                cursor.readEntries(1).forEach(Entry::release);
                yield positions.get(1);
            }
            case REWIND_THEN_ACK -> {
                cursor.markDelete(positions.get(2));
                yield positions.get(3);
            }
        };
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(expected);
        ledger.onCursorReadPositionUpdated(cursor, delayed);
        assertThat(cursor.getReadPosition()).isEqualTo(expected);
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition())
                .as("the old notification must not overwrite the newer position").isEqualTo(expected);
    }
}
