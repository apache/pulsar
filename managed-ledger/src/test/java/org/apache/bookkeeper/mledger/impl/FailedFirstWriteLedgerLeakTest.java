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
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class FailedFirstWriteLedgerLeakTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] failFirstWrite() {
        return new Object[][] {{false}, {true}};
    }

    private ManagedLedger openEmptyLedger(boolean failFirstWrite) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("empty-ledger");
        long ledgerId = ledger.getCurrentLedger().getId();
        if (failFirstWrite) {
            // Fail the first append, allow the empty ledger to close, then fail creation of its replacement.
            bkc.addEntryFailAfter(0, BKException.Code.WriteException);
            bkc.failAfter(1, BKException.Code.NotEnoughBookiesException);
            assertThatThrownBy(() -> ledger.addEntry(new byte[1])).isInstanceOf(ManagedLedgerException.class);
            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.WriteFailed);
        }
        assertThat(bkc.getLedgers()).containsExactly(ledgerId);
        return ledger;
    }

    @Test(timeOut = 20000, dataProvider = "failFirstWrite")
    public void deleteEmptyLedger(boolean failFirstWrite) throws Exception {
        openEmptyLedger(failFirstWrite).delete();
        assertThat(bkc.getLedgers()).as("ledgers left after the delete").isEmpty();
    }

    @Test(timeOut = 20000)
    public void retryDeleteAfterBookKeeperFailure() throws Exception {
        ManagedLedger ledger = openEmptyLedger(true);
        bkc.failNow(BKException.Code.WriteException);
        assertThatThrownBy(ledger::delete).isInstanceOf(ManagedLedgerException.class);
        assertThat(bkc.getLedgers()).hasSize(1);

        ledger.delete();
        assertThat(bkc.getLedgers()).isEmpty();
    }

    @Test(timeOut = 20000, dataProvider = "failFirstWrite")
    public void terminateAndDeleteEmptyLedger(boolean failFirstWrite) throws Exception {
        ManagedLedger ledger = openEmptyLedger(failFirstWrite);
        ledger.terminate();
        ledger.close();

        // The factory now has only the persisted ledger list to work with.
        factory.delete(ledger.getName());
        assertThat(bkc.getLedgers()).as("ledgers left after the delete").isEmpty();
    }

    @Test(timeOut = 20000)
    public void metadataUpdateAfterTerminationKeepsEmptyLedger() throws Exception {
        ManagedLedger ledger = openEmptyLedger(true);
        long ledgerId = ledger.terminate().getLedgerId();
        assertThat(ledger.getLedgersInfo()).containsOnlyKeys(ledgerId);
        ledger.setProperty("key", "value");
        ledger.close();

        factory.delete(ledger.getName());
        assertThat(bkc.getLedgers()).isEmpty();
    }

    @Test(timeOut = 20000)
    public void successfulRolloverDoesNotRestoreDiscardedLedgerOnTermination() throws Exception {
        ManagedLedger ledger = openEmptyLedger(true);
        ledger.readyToCreateNewLedger();
        long replacementId = ledger.addEntry(new byte[1]).getLedgerId();
        ledger.terminate();
        assertThat(ledger.getLedgersInfo()).containsOnlyKeys(replacementId);
        ledger.delete();
        assertThat(bkc.getLedgers()).isEmpty();
    }

    @Test(timeOut = 20000, dataProvider = "failFirstWrite")
    public void reopenAndDeleteEmptyLedger(boolean failFirstWrite) throws Exception {
        ManagedLedger ledger = openEmptyLedger(failFirstWrite);
        ledger.close();
        factory.open(ledger.getName()).delete();
        assertThat(bkc.getLedgers()).as("ledgers left after the delete").isEmpty();
    }
}
