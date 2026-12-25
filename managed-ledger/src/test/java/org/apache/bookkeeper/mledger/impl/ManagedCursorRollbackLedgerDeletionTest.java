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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests what happens to the cursor ledger when cursor recovery cannot use it and rolls the cursor back to the position
 * in the metadata store.
 */
public class ManagedCursorRollbackLedgerDeletionTest extends MockedBookKeeperTestCase {
    private static final String LEDGER_NAME = "cursor-rollback";
    private static final String CURSOR_NAME = "cursor";

    // The mark-delete position in the metadata store.
    private Position metadataPosition;
    // The newer mark-delete position in the cursor ledger.
    private Position cursorLedgerPosition;
    private long oldCursorLedgerId;

    // The next owner opens and creates a data ledger before it opens the cursor ledger and reads its last entry, so the
    // third and the fourth BookKeeper operations are the ones on the cursor ledger.
    @DataProvider(name = "unusableCursorLedgers")
    public Object[][] unusableCursorLedgers() {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        ManagedLedgerConfig forceRecovery = new ManagedLedgerConfig();
        forceRecovery.setLedgerForceRecovery(true);
        return new Object[][] {
                {"open failure", config,
                        (Runnable) () -> bkc.failAfter(2, BKException.Code.LedgerRecoveryException)},
                {"read failure", config,
                        (Runnable) () -> bkc.failAfter(3, BKException.Code.ReadException)},
                {"no entries", config,
                        (Runnable) () -> bkc.returnEmptyLedgerAfter(1)},
                {"open failure with forced recovery", forceRecovery,
                        (Runnable) () -> bkc.failAfter(2, BKException.Code.BookieHandleNotAvailableException)},
                {"read failure with forced recovery", forceRecovery,
                        (Runnable) () -> bkc.failAfter(3, BKException.Code.BookieHandleNotAvailableException)},
        };
    }

    @Test(timeOut = 30000, dataProvider = "unusableCursorLedgers")
    public void testRollbackDeletesOldCursorLedger(String reason, ManagedLedgerConfig config, Runnable injectFailure)
            throws Exception {
        createCursorLedger();
        injectFailure.run();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl nextOwner = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursorImpl cursor = (ManagedCursorImpl) nextOwner.open(LEDGER_NAME, config).openCursor(CURSOR_NAME);

        assertThat(cursor.getMarkDeletedPosition()).as("the cursor must roll back").isEqualTo(metadataPosition);
        assertThat(cursor.getCursorLedger()).isEqualTo(-1);
        Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers())
                .as("the cursor ledger that the metadata no longer references must be deleted")
                .doesNotContain(oldCursorLedgerId));
    }

    @Test(timeOut = 30000)
    public void testFailedRollbackKeepsOldCursorLedger() throws Exception {
        createCursorLedger();
        bkc.failAfter(2, BKException.Code.LedgerRecoveryException);
        metadataStore.failConditional(new MetadataStoreException("injected"), (type, path) ->
                type == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/" + LEDGER_NAME + "/" + CURSOR_NAME));

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl failedOwner = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        assertThatThrownBy(() -> failedOwner.open(LEDGER_NAME).openCursor(CURSOR_NAME))
                .isInstanceOf(ManagedLedgerException.class);

        // The metadata still references the cursor ledger, so the next recovery must be able to read it.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl nextOwner = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursorImpl cursor = (ManagedCursorImpl) nextOwner.open(LEDGER_NAME).openCursor(CURSOR_NAME);
        assertThat(cursor.getCursorLedger()).isEqualTo(oldCursorLedgerId);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(cursorLedgerPosition);
    }

    // The owner is not closed, as if the broker had crashed.
    private void createCursorLedger() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(LEDGER_NAME);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
        // The first mark-delete creates the cursor ledger. It is written only there, not to the metadata store.
        metadataPosition = cursor.getMarkDeletedPosition();
        cursorLedgerPosition = ledger.addEntry(new byte[1]);
        ledger.addEntry(new byte[1]);
        cursor.markDelete(cursorLedgerPosition);
        Awaitility.await().until(() -> cursor.getState().equals("Open"));
        oldCursorLedgerId = cursor.getCursorLedger();
        assertThat(bkc.getLedgers()).contains(oldCursorLedgerId);
    }
}
