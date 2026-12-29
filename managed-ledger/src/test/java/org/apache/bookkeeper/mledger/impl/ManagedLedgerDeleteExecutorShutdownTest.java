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
import static org.assertj.core.api.Assertions.catchThrowable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

/**
 * Regression test for apache/pulsar#28086: when the dedicated ledger deletion executor has been shut down
 * (as BrokerService.closeAsync() does before closing the topics), submitting a ledger deletion to it throws
 * RejectedExecutionException. The exception must fail the delete callback so callers complete and clean up,
 * instead of escaping and leaving the managed ledger deletion hanging forever.
 */
public class ManagedLedgerDeleteExecutorShutdownTest extends MockedBookKeeperTestCase {

    @Test(timeOut = 60_000)
    public void testAsyncDeleteFailsCallbackWhenLedgerDeleteExecutorIsShutdown() throws Exception {
        ExecutorService deleteExecutor = Executors.newSingleThreadExecutor();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setLedgerDeletionSemaphore(new Semaphore(1))
                .setLedgerDeleteExecutor(deleteExecutor);
        ManagedLedger ledger = factory.open("ml-delete-executor-shutdown", config);
        ledger.addEntry(new byte[] { 1, 2, 3 });
        assertThat(bkc.getLedgers()).hasSize(1);

        // Simulate what BrokerService.closeAsync() does: shut down the dedicated ledger deletion executor
        // while the managed ledger is still open.
        deleteExecutor.shutdownNow();

        CompletableFuture<Void> deletion = new CompletableFuture<>();
        ledger.asyncDelete(new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                deletion.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                deletion.completeExceptionally(exception);
            }
        }, null);

        // The rejected submission must fail the delete callback so the caller completes. Before the fix, the
        // RejectedExecutionException thrown by deleteLedgerExecutor.execute(...) escapes deleteAllLedgers and
        // is swallowed by the whenComplete in asyncDelete, so neither callback method is ever invoked and
        // the deletion hangs.
        Throwable outcome = catchThrowable(() -> deletion.get(10, TimeUnit.SECONDS));
        if (outcome instanceof TimeoutException) {
            throw new AssertionError("The delete callback was never invoked within 10 seconds: the managed ledger"
                    + " deletion hangs because the RejectedExecutionException thrown by the shut-down ledger"
                    + " deletion executor is not reported to the callback", outcome);
        }
        assertThat(outcome)
                .as("The delete callback must fail with an exception when the ledger deletion executor rejects"
                        + " the task")
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ManagedLedgerException.class);
    }
}