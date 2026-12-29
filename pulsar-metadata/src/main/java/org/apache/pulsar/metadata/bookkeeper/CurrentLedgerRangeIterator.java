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
package org.apache.pulsar.metadata.bookkeeper;

import static org.apache.pulsar.metadata.bookkeeper.AbstractMetadataDriver.BLOCKING_CALL_TIMEOUT;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRange;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRangeIterator;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.metadata.impl.DualMetadataStore;

/**
 * Fails instead of returning an outdated list of ledgers, if this process has missed the end of a metadata migration.
 *
 * <p>The garbage collection of a bookie deletes the ledgers that it has, but that aren't in the ranges, in the gaps
 * between them or after the last one. It takes its own ledgers before it lists these. So the list is complete enough if
 * the migration isn't completed when that is checked after a range was read: no ledger was created in the target store
 * before that.
 */
class CurrentLedgerRangeIterator implements LedgerRangeIterator {
    private final LedgerRangeIterator iterator;
    private final DualMetadataStore store;
    // Once for the whole list: a part of it is outdated if the store switches meanwhile
    private Boolean fromTargetStore;
    private boolean ended;
    private Exception failure;

    CurrentLedgerRangeIterator(LedgerRangeIterator iterator, DualMetadataStore store) {
        this.iterator = iterator;
        this.store = store;
    }

    @Override
    public synchronized boolean hasNext() throws IOException {
        start();
        if (ended) {
            return false;
        }
        try {
            if (iterator.hasNext()) {
                return true;
            }
        } catch (IOException | RuntimeException e) {
            failure = e;
            throw e;
        }
        check();
        // Callers may ask again for each ledger of the last range
        ended = true;
        return false;
    }

    @Override
    public synchronized LedgerRange next() throws IOException {
        start();
        LedgerRange range;
        try {
            range = iterator.next();
        } catch (IOException | RuntimeException e) {
            failure = e;
            throw e;
        }
        check();
        return range;
    }

    private void start() throws IOException {
        if (failure != null) {
            // The iterator may have moved on after the range that wasn't returned
            throw new IOException("The ledgers can't be listed after an earlier failure", failure);
        }
        if (fromTargetStore == null) {
            fromTargetStore = store.getMigrationPhase() == MigrationPhase.COMPLETED;
        }
    }

    private void check() throws IOException {
        IOException outdated;
        try {
            store.checkAnswerIsCurrent(fromTargetStore).get(BLOCKING_CALL_TIMEOUT, TimeUnit.MILLISECONDS);
            return;
        } catch (ExecutionException e) {
            String reason = e.getCause() instanceof TimeoutException
                    ? "the migration state couldn't be read in time" : e.getCause().getMessage();
            outdated = new IOException("The list of ledgers can be outdated: " + reason, e.getCause());
        } catch (TimeoutException e) {
            outdated = new IOException("The list of ledgers can be outdated: the migration state couldn't be read", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            outdated = new IOException("Interrupted while reading the migration state", e);
        }
        failure = outdated;
        throw outdated;
    }
}
