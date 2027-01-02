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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorCacheEvictionTest extends MockedBookKeeperTestCase {

    @DataProvider(name = "cacheEvictionModes")
    public Object[][] cacheEvictionModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testDelayedActiveReadNotificationAfterSeek(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open("delayed-active-read", config);
        Position first = original.addEntry(new byte[]{1});
        Position second = original.addEntry(new byte[]{2});
        Position third = original.addEntry(new byte[]{3});
        // Build the spy after publication so a cache miss sees the same LAC as the real ledger.
        @Cleanup ManagedLedgerImpl ledger = spy(original);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor", InitialPosition.Earliest);

        for (Position target : List.of(third, first)) {
            cursor.seek(first);
            // Defer just the notification from read completion until the later seek has been published.
            clearInvocations(ledger);
            doNothing().doCallRealMethod().when(ledger).onCursorReadPositionUpdated(cursor, second);
            cursor.readEntries(1).forEach(Entry::release);
            verify(ledger).onCursorReadPositionUpdated(cursor, second);
            assertThat(cursor.getReadPosition()).isEqualTo(second);
            cursor.seek(target);
            ledger.onCursorReadPositionUpdated(cursor, second);
            assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(target);
        }
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testDelayedNotificationsAfterReopeningCursor(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reopened-cursor", config);
        ManagedCursorImpl old = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry(new byte[]{1});
        ledger.addEntry(new byte[]{2});
        old.seek(first);
        ledger.deleteCursor(old.getName());
        old.setActive();
        assertThat(old.isActive()).isFalse();
        ManagedCursorImpl reopened = (ManagedCursorImpl) ledger.openCursor(old.getName());
        Position current = reopened.getReadPosition();
        assertThat(current).isNotEqualTo(first);

        ledger.onCursorReadPositionUpdated(old, first);
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(current);
        ledger.onCursorMarkDeletePositionUpdated(old, first);
        assertThat(ledger.getCursors().getSlowestCursorPosition()).isEqualTo(reopened.getMarkDeletedPosition());
        assertThat(ledger.isCursorActive(old)).isFalse();
        ledger.deactivateCursor(old);
        assertThat(ledger.isCursorActive(reopened)).isTrue();
        if (expectedReadCount) {
            assertThat(ledger.getNumberOfCursorsAtSamePositionOrBefore(old)).isZero();
            assertThat(ledger.getNumberOfCursorsAtSamePositionOrBefore(reopened)).isOne();
        }
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testDeleteNonDurableCursorDuringActivation(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open("delete-during-activation", config);
        original.addEntry(new byte[]{1});
        @Cleanup ManagedLedgerImpl ledger = spy(original);
        String name = "cursor";
        ManagedCursor old = ledger.newNonDurableCursor(PositionFactory.EARLIEST, name);
        old.setInactive();

        FutureTask<Void> deletion = new FutureTask<>(() -> {
            ledger.deleteCursor(name);
            return null;
        });
        doAnswer(invocation -> {
            invocation.callRealMethod();
            // Delete after registration but before setActive publishes the flag. Deletion either
            // finishes too early or waits for this activation to release the cursor's activity lock.
            Thread deleter = new DefaultThreadFactory("delete-during-activation", true).newThread(deletion);
            deleter.start();
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> deletion.isDone()
                    || (old.isClosed() && deleter.getState() == Thread.State.BLOCKED));
            return null;
        }).when(ledger).activateCursor(old);
        old.setActive();
        deletion.get(5, TimeUnit.SECONDS);

        ManagedCursor replacement = ledger.newNonDurableCursor(PositionFactory.LATEST, name);
        assertThat(ledger.getActiveCursors().get(name)).as("immediately after reopening").isSameAs(replacement);
        replacement.setInactive();
        replacement.setActive();
        assertThat(ledger.getActiveCursors().get(name)).isSameAs(replacement);
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(replacement.getReadPosition());
        if (expectedReadCount) {
            assertThat(ledger.getNumberOfCursorsAtSamePositionOrBefore(replacement)).isOne();
        }
    }

    @Test(timeOut = 30000)
    public void testQueuedCacheEvictionHonorsRewind() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(false);
        config.setCacheEvictionByMarkDeletedPosition(false);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("rewind-before-eviction", config);
        ManagedCursor cursor = ledger.openCursor("cursor");
        Position first = ledger.addEntry(new byte[]{1});
        Position second = ledger.addEntry(new byte[]{2});
        assertThat(ledger.entryCache.getSize()).isEqualTo(2);
        // Run both moves on the eviction executor so the queued eviction can only run after the rewind.
        ledger.getExecutor().submit(() -> {
            cursor.seek(second);
            cursor.rewind();
        }).get(5, TimeUnit.SECONDS);
        ledger.waitForPendingCacheEvictions();
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(first);
        assertThat(ledger.entryCache.getSize()).isEqualTo(2);
    }
}
