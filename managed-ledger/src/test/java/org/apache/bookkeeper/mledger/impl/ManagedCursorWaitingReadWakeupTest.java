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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A read that waits for new entries must not miss the next one, whatever happens during its delayed check. */
public class ManagedCursorWaitingReadWakeupTest extends MockedBookKeeperTestCase {

    private interface Action {
        void run() throws Exception;
    }

    private enum Clear {
        NOT, BEFORE_CHECK, AFTER_FIRST_LOOK
    }

    private final ConcurrentLinkedQueue<Runnable> checks = new ConcurrentLinkedQueue<>();
    private volatile Action afterFirstLook;
    private ManagedLedgerImpl ledger;
    private ManagedCursorImpl cursor;

    @BeforeMethod
    public void openCursor() throws Exception {
        checks.clear();
        afterFirstLook = null;
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setNewEntriesCheckDelayInMillis(1);
        ledger = spy((ManagedLedgerImpl) factory.open("waiting-read-wakeup", config));
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            checks.add(invocation.getArgument(0));
            return mock(ScheduledFuture.class);
        }).when(scheduler).schedule(any(Runnable.class), anyLong(), any());
        // The checks run from the task that a ledger's cursors share. The clock stands still, and a check with a delay
        // of 1 ms is within the task's tolerance.
        CoalescingDelayedTasks sharedTask = new CoalescingDelayedTasks(scheduler, () -> 0);
        doAnswer(invocation -> {
            sharedTask.schedule(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(ledger).scheduleNewEntriesCheck(any(Runnable.class), anyLong());
        doAnswer(invocation -> {
            ManagedCursorImpl spied = spy((ManagedCursorImpl) invocation.callRealMethod());
            doAnswer(look -> {
                Object result = look.callRealMethod();
                Action action = afterFirstLook;
                if (action != null) {
                    afterFirstLook = null;
                    action.run();
                }
                return result;
            }).when(spied).hasMoreEntries();
            return spied;
        }).when(ledger).createCursor(any(), anyString());
        cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
    }

    @DataProvider
    public Object[][] clears() {
        List<Object[]> cases = new ArrayList<>();
        for (Clear clear : Clear.values()) {
            cases.add(new Object[]{clear, false});
            cases.add(new Object[]{clear, true});
        }
        return cases.toArray(Object[][]::new);
    }

    /**
     * @param heldBack whether the read waits because of its max position, as with an open transaction. The entry is
     *                 there before the read then, otherwise it is added while the read waits.
     */
    @Test(dataProvider = "clears", timeOut = 60000)
    public void testNextEntryIsReadAfterClear(Clear clear, boolean heldBack) throws Exception {
        CompletableFuture<List<Position>> read;
        Position skipped;
        if (heldBack) {
            skipped = add("skipped");
            read = read(PositionFactory.EARLIEST);
        } else {
            read = read(PositionFactory.LATEST);
            skipped = add("skipped");
        }
        assertThat(cursor.hasPendingReadRequest()).isTrue();

        if (clear == Clear.BEFORE_CHECK) {
            cursor.clearBacklog();
        }
        runCheck(clear == Clear.AFTER_FIRST_LOOK ? cursor::clearBacklog : () -> { });

        Position next = add("next");
        if (heldBack) {
            // Its max position doesn't let it return an entry. The reads that follow have no such limit
            assertEnds(read);
            assertThat(read.join()).isEmpty();
        }
        List<Position> positions = readUntil(next, read);
        if (clear == Clear.NOT) {
            assertThat(positions).containsExactly(skipped, next);
        } else {
            assertThat(positions).containsExactly(next);
        }
    }

    @Test(timeOut = 60000)
    public void testEntryAddedAfterFirstLookIsRead() throws Exception {
        CompletableFuture<List<Position>> read = read(PositionFactory.LATEST);
        List<Position> added = new ArrayList<>();
        runCheck(() -> {
            added.add(add("during the check"));
            // The add returns before the ledger has notified the waiting cursors. Let it finish that before the check
            // goes on and registers the cursor, so that only the check itself can find the entry.
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
        });
        assertThat(read).succeedsWithin(5, TimeUnit.SECONDS).isEqualTo(added);
    }

    private Position add(String data) throws Exception {
        return ledger.addEntry(data.getBytes(StandardCharsets.UTF_8));
    }

    /** Runs the delayed check of the waiting read, and the action on its thread after it has looked for entries. */
    private void runCheck(Action action) {
        assertThat(checks).hasSize(1);
        afterFirstLook = action;
        checks.remove().run();
        assertThat(afterFirstLook).isNull();
    }

    private void assertEnds(CompletableFuture<List<Position>> read) {
        assertThat(read).as("The read has to end, waiting read: %s, registered cursors: %s",
                cursor.hasPendingReadRequest(), ledger.getWaitingCursorsCount())
                .succeedsWithin(5, TimeUnit.SECONDS);
    }

    /** A read can end without entries. Then the next one follows, as in a dispatcher. */
    private List<Position> readUntil(Position last, CompletableFuture<List<Position>> firstRead) {
        List<Position> positions = new ArrayList<>();
        CompletableFuture<List<Position>> read = firstRead;
        while (true) {
            assertEnds(read);
            positions.addAll(read.join());
            if (positions.contains(last)) {
                return positions;
            }
            read = read(PositionFactory.LATEST);
        }
    }

    private CompletableFuture<List<Position>> read(Position maxPosition) {
        CompletableFuture<List<Position>> future = new CompletableFuture<>();
        cursor.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                List<Position> positions = entries.stream().map(Entry::getPosition).toList();
                entries.forEach(Entry::release);
                future.complete(positions);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, maxPosition);
        return future;
    }
}
