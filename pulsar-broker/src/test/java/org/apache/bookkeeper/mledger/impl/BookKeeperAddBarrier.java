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

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import io.netty.buffer.ByteBuf;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.AsyncCallback.AddCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerHandle;

/** Holds a real BookKeeper add response before the managed ledger can advance its last confirmed entry. */
public final class BookKeeperAddBarrier implements AutoCloseable {
    private final ManagedLedgerImpl ledger;
    private final LedgerHandle handle;
    private final LedgerHandle intercept;
    private final CompletableFuture<Integer> response = new CompletableFuture<>();
    private final CompletableFuture<Void> resume = new CompletableFuture<>();

    public BookKeeperAddBarrier(ManagedLedgerImpl ledger) {
        this.ledger = ledger;
        handle = ledger.currentLedger;
        intercept = mock(LedgerHandle.class, delegatesTo(handle));
        doAnswer(invocation -> {
            // Only intercept this add. Termination closes the original handle.
            ledger.currentLedger = handle;
            AddCallback callback = invocation.getArgument(1);
            ByteBuf data = invocation.getArgument(0);
            handle.asyncAddEntry(data, (rc, lh, entryId, ctx) -> {
                response.complete(rc);
                resume.join();
                callback.addComplete(rc, lh, entryId, ctx);
            }, invocation.getArgument(2));
            return null;
        }).when(intercept).asyncAddEntry(any(ByteBuf.class), any(AddCallback.class), any());
        ledger.currentLedger = intercept;
    }

    public void awaitSuccess() throws Exception {
        int rc = response.get(5, TimeUnit.SECONDS);
        if (rc != BKException.Code.OK) {
            throw BKException.create(rc);
        }
    }

    @Override
    public void close() {
        if (ledger.currentLedger == intercept) {
            ledger.currentLedger = handle;
        }
        resume.complete(null);
    }
}
