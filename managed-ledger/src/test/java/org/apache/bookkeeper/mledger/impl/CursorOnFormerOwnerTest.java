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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class CursorOnFormerOwnerTest extends MockedBookKeeperTestCase {
    private ManagedLedgerConfig config;
    private ManagedLedgerFactoryImpl newFactory;
    private ManagedLedgerImpl newOwner;

    @BeforeMethod
    public void setUpConfig() {
        config = initManagedLedgerConfig(new ManagedLedgerConfig()).setMaxEntriesPerLedger(2)
                .setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
    }

    @Override
    protected void cleanUpTestCase() throws Exception {
        if (newFactory != null) {
            newFactory.shutdownAsync().get(10, TimeUnit.SECONDS);
            newFactory = null;
        }
    }

    private static ManagedLedger open(ManagedLedgerFactoryImpl ledgerFactory, String name,
            ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) throws Exception {
        CompletableFuture<ManagedLedger> future = new CompletableFuture<>();
        ledgerFactory.asyncOpen(name, config, new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                future.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, ownershipChecker, null);
        return future.get(5, TimeUnit.SECONDS);
    }

    private static CompletableFuture<ManagedCursor> openCursorAsync(ManagedLedger ledger, String name) {
        CompletableFuture<ManagedCursor> future = new CompletableFuture<>();
        ledger.asyncOpenCursor(name, new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                future.complete(cursor);
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private void openNewOwnerWithSubscriptionOnFormerOwner(boolean withOwnershipChecker) throws Exception {
        ManagedLedger formerOwner = factory.open("former-owner", config);
        newFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        newOwner = withOwnershipChecker
                ? (ManagedLedgerImpl) open(newFactory, "former-owner", config,
                        () -> CompletableFuture.completedFuture(true))
                : (ManagedLedgerImpl) newFactory.open("former-owner", config);
        formerOwner.openCursor("subscription");
    }

    @Test(timeOut = 30_000)
    public void subscriptionCanBeOpenedOnTheNewOwner() throws Exception {
        openNewOwnerWithSubscriptionOnFormerOwner(true);
        ManagedCursor cursor = newOwner.openCursor("subscription");

        assertThat(cursor).isNotNull();
        assertThat(newOwner.getCursors().get("subscription")).isSameAs(cursor);
    }

    @Test(timeOut = 30_000)
    public void entriesAreKeptForSubscriptionRecoveredByNewOwner() throws Exception {
        openNewOwnerWithSubscriptionOnFormerOwner(false);
        List<String> confirmed = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            newOwner.addEntry(("entry-" + i).getBytes(UTF_8));
            confirmed.add("entry-" + i);
        }

        ManagedCursor recovered = newOwner.openCursor("subscription");
        assertThat(recovered.hasMoreEntries()).isTrue();
        CompletableFuture<Void> trim = new CompletableFuture<>();
        newOwner.trimConsumedLedgersInBackground(trim);
        trim.get(5, TimeUnit.SECONDS);

        // The topic is loaded again, and the subscription is read
        newOwner.close();
        ManagedCursor cursor = newFactory.open("former-owner", config).openCursor("subscription");
        List<String> read = new ArrayList<>();
        while (cursor.hasMoreEntries()) {
            for (Entry entry : cursor.readEntries(10)) {
                read.add(new String(entry.getData(), UTF_8));
                entry.release();
            }
        }
        assertThat(read).isEqualTo(confirmed);
    }

    @Test(timeOut = 30_000)
    public void formerOwnerCannotCreateSubscriptionAfterLosingOwnership() throws Exception {
        AtomicBoolean owned = new AtomicBoolean(true);
        ManagedLedger formerOwner = open(factory, "former-owner", config,
                () -> CompletableFuture.completedFuture(owned.get()));
        newFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        newOwner = (ManagedLedgerImpl) open(newFactory, "former-owner", config,
                () -> CompletableFuture.completedFuture(true));

        owned.set(false);
        assertThatThrownBy(() -> formerOwner.openCursor("subscription"))
                .isInstanceOf(ManagedLedgerFencedException.class);
        assertThat(metadataStore.exists("/managed-ledgers/former-owner/subscription").get(5, TimeUnit.SECONDS))
                .isFalse();
        assertThat(newOwner.openCursor("subscription")).isNotNull();
    }

    @Test(timeOut = 30_000)
    public void ownershipCheckErrorFailsSubscriptionCreation() throws Exception {
        ManagedLedger formerOwner = open(factory, "former-owner", config, () -> {
            throw new IllegalStateException("ownership check failed");
        });
        newFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        newOwner = (ManagedLedgerImpl) newFactory.open("former-owner", config);

        assertThatThrownBy(() -> formerOwner.openCursor("subscription"))
                .isInstanceOf(ManagedLedgerException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(metadataStore.exists("/managed-ledgers/former-owner/subscription").get(5, TimeUnit.SECONDS))
                .isFalse();
    }

    @Test(timeOut = 30_000)
    public void concurrentOpensShareCursorWhileOwnershipIsChecked() throws Exception {
        CompletableFuture<Boolean> ownership = new CompletableFuture<>();
        ManagedLedger ledger = open(factory, "concurrent", config, () -> ownership);
        CompletableFuture<ManagedCursor> first = openCursorAsync(ledger, "subscription");
        CompletableFuture<ManagedCursor> second = openCursorAsync(ledger, "subscription");
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();

        ownership.complete(true);
        assertThat(first.get(5, TimeUnit.SECONDS)).isSameAs(second.get(5, TimeUnit.SECONDS));
    }
}
