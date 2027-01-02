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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class ManagedCursorUpdatePropertiesTest extends MockedBookKeeperTestCase {

    private ManagedLedger ledger;
    private ManagedCursor cursor;

    @Override
    protected void setUpTestCase() throws Exception {
        ledger = factory.open("update-cursor-properties-test-ledger");
        cursor = ledger.openCursor("c1");
    }

    @Test
    public void testUpdateCursorPropertiesAppliesTheWholeFunction() throws Exception {
        assertThat(cursor.putCursorProperty("keep", "1")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("drop", "1")).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.updateCursorProperties(properties -> {
            properties.put("added", "2");
            properties.put("keep", "3");
            properties.remove("drop");
            return properties;
        })).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.getCursorProperties())
                .containsEntry("keep", "3")
                .containsEntry("added", "2")
                .doesNotContainKey("drop");
    }

    @Test
    public void testConditionalRemovalOnlyAppliesWhileValueMatches() throws Exception {
        assertThat(cursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.updateCursorProperties(conditionalRemoval("k", "other")))
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties()).containsEntry("k", "a");

        assertThat(cursor.updateCursorProperties(conditionalRemoval("k", "a")))
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties()).doesNotContainKey("k");
    }

    @Test
    public void testRemoveMissingPropertyRejectsStaleMetadataVersion() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledger.getName()).openCursor(cursor.getName());
        assertThat(externalCursor.putCursorProperty("k", "value")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties()).doesNotContainKey("k");

        assertThat(cursor.removeCursorProperty("k")).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat()
                .extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(factory.getCursorPropertiesAsync(ledger.getName(), cursor.getName()).get(5, TimeUnit.SECONDS))
                .containsEntry("k", "value");
    }

    private static Function<Map<String, String>, Map<String, String>> conditionalRemoval(
            String key, String expectedValue) {
        return properties -> {
            if (expectedValue.equals(properties.get(key))) {
                properties.remove(key);
            }
            return properties;
        };
    }

    @Test
    public void testUpdateCursorPropertiesOnEmptyProperties() throws Exception {
        assertThat(cursor.getCursorProperties()).isEmpty();

        assertThat(cursor.updateCursorProperties(properties -> {
            properties.put("first", "1");
            return properties;
        })).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.getCursorProperties()).containsEntry("first", "1");
    }

    @Test
    public void testUpdateCursorPropertiesCanRemoveEverything() throws Exception {
        assertThat(cursor.putCursorProperty("a", "1")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("b", "2")).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.updateCursorProperties(properties -> {
            properties.clear();
            return properties;
        })).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.getCursorProperties()).isEmpty();
    }

    @Test
    public void testUpdateCursorPropertiesPropagatesFunctionFailureWithoutSideEffects() throws Exception {
        assertThat(cursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);

        RuntimeException failure = new RuntimeException("boom");
        assertThat(cursor.updateCursorProperties(properties -> {
            properties.put("leak", "1");
            throw failure;
        })).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingCause().isSameAs(failure);

        assertThat(cursor.getCursorProperties()).containsEntry("k", "a").doesNotContainKey("leak");
    }

    @Test
    public void testUpdateCursorPropertiesRejectsNullReturn() throws Exception {
        assertThat(cursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(cursor.updateCursorProperties(properties -> null))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingCause().isInstanceOf(NullPointerException.class);

        assertThat(cursor.getCursorProperties()).containsEntry("k", "a");
        // The store write was skipped, so the version is untouched and a later update succeeds
        // without a version conflict.
        assertThat(cursor.putCursorProperty("k", "b")).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testUpdateCursorPropertiesSurvivesReopen() throws Exception {
        assertThat(cursor.updateCursorProperties(properties -> {
            properties.put("durable", "1");
            return properties;
        })).succeedsWithin(5, TimeUnit.SECONDS);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger ledger2 = factory2.open("update-cursor-properties-test-ledger");
        ManagedCursor reopenedCursor = ledger2.openCursor("c1");

        assertThat(reopenedCursor.getCursorProperties()).containsEntry("durable", "1");
    }

    @Test(timeOut = 60_000)
    public void testConcurrentUpdateCursorPropertiesBothSurviveRetry() throws Exception {
        // Two closures racing on the metadata version: both retry BadVersion, so both must
        // succeed and the final state must contain both edits.
        for (int i = 0; i < 100; i++) {
            assertThat(cursor.updateCursorProperties(properties -> {
                properties.remove("left");
                properties.remove("right");
                return properties;
            })).succeedsWithin(5, TimeUnit.SECONDS);

            CompletableFuture<Void> left = flattened(() -> Futures.executeWithRetry(
                    () -> cursor.updateCursorProperties(properties -> {
                        properties.put("left", "1");
                        return properties;
                    }), ManagedLedgerException.BadVersionException.class, 50));
            CompletableFuture<Void> right = flattened(() -> Futures.executeWithRetry(
                    () -> cursor.updateCursorProperties(properties -> {
                        properties.put("right", "1");
                        return properties;
                    }), ManagedLedgerException.BadVersionException.class, 50));

            assertThat(left).succeedsWithin(20, TimeUnit.SECONDS);
            assertThat(right).succeedsWithin(20, TimeUnit.SECONDS);
            assertThat(cursor.getCursorProperties()).as("iteration " + i)
                    .containsEntry("left", "1")
                    .containsEntry("right", "1");
        }
    }

    @Test(timeOut = 60_000)
    public void testConcurrentReplacementSurvivesConditionalRemoval() throws Exception {
        // A putCursorProperty(k, b) overlapping a conditional removal of (k, a) must leave the
        // property at b once the put has been applied, whichever way the removal interleaves.
        // The removal either succeeds or fails with BadVersion; both preserve the invariant. The
        // put races on the metadata version, so like the broker callers it retries until it
        // succeeds.
        for (int i = 0; i < 100; i++) {
            assertThat(Futures.executeWithRetry(() -> cursor.putCursorProperty("k", "a"),
                    ManagedLedgerException.BadVersionException.class, 50))
                    .succeedsWithin(10, TimeUnit.SECONDS);

            CompletableFuture<Void> removal = flattened(() ->
                    cursor.updateCursorProperties(conditionalRemoval("k", "a")));
            CompletableFuture<Void> replacement = flattened(() ->
                    Futures.executeWithRetry(() -> cursor.putCursorProperty("k", "b"),
                            ManagedLedgerException.BadVersionException.class, 50));

            CompletableFuture<Void> removalSettled = removal.handle((__, ex) -> {
                if (ex == null) {
                    return null;
                }
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                if (cause instanceof ManagedLedgerException.BadVersionException) {
                    return null;
                }
                throw new CompletionException(cause);
            });
            assertThat(replacement).succeedsWithin(20, TimeUnit.SECONDS);
            assertThat(removalSettled).succeedsWithin(20, TimeUnit.SECONDS);
            assertThat(cursor.getCursorProperties()).as("iteration " + i).containsEntry("k", "b");
        }
    }

    @Test
    public void testConcurrentNonDurableUpdatesKeepBothEdits() throws Exception {
        // A non-durable cursor has no store version guarding the write, so the update runs the
        // read, the function and the publication as one critical section. Without it, two
        // concurrent updates would both succeed and only the last edit would survive.
        ManagedCursor nonDurable = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        for (int i = 0; i < 10; i++) {
            nonDurable.updateCursorProperties(properties -> {
                properties.clear();
                return properties;
            }).get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> left = flattened(() -> nonDurable.updateCursorProperties(properties -> {
                try {
                    // Hold the read snapshot open so the right update reads the same state.
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                properties.put("left", "1");
                return properties;
            }));
            Thread.sleep(10);
            CompletableFuture<Void> right = flattened(() -> nonDurable.updateCursorProperties(properties -> {
                properties.put("right", "1");
                return properties;
            }));

            assertThat(left).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(right).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(nonDurable.getCursorProperties()).as("iteration " + i)
                    .containsEntry("left", "1")
                    .containsEntry("right", "1");
        }
    }

    @Test
    public void testDefaultUpdateCursorPropertiesAppliesPerKeyDifferences() {
        // The interface default is a best-effort fallback: it applies the per-key differences
        // through putCursorProperty/removeCursorProperty, and a throwing function fails the
        // returned future instead of throwing synchronously.
        Map<String, String> properties = new java.util.concurrent.ConcurrentHashMap<>();
        ManagedCursor cursorWithDefault = Mockito.mock(ManagedCursor.class, CALLS_REAL_METHODS);
        Mockito.doAnswer(invocation -> {
            properties.put(invocation.getArgument(0), invocation.getArgument(1));
            return CompletableFuture.completedFuture(null);
        }).when(cursorWithDefault).putCursorProperty(Mockito.anyString(), Mockito.anyString());
        Mockito.doAnswer(invocation -> {
            properties.remove(invocation.getArgument(0));
            return CompletableFuture.completedFuture(null);
        }).when(cursorWithDefault).removeCursorProperty(Mockito.anyString());
        Mockito.doReturn(properties).when(cursorWithDefault).getCursorProperties();

        assertThat(cursorWithDefault.updateCursorProperties(current -> {
            current.put("added", "2");
            current.put("keep", "3");
            current.remove("drop");
            return current;
        })).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(properties)
                .containsEntry("added", "2")
                .containsEntry("keep", "3")
                .doesNotContainKey("drop");

        RuntimeException failure = new RuntimeException("boom");
        assertThat(cursorWithDefault.updateCursorProperties(current -> {
            throw failure;
        })).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingCause().isSameAs(failure);

        // A concurrent writer changes the live map after the baseline copy: the diff must use the
        // baseline, so a closure that returns its input unchanged issues no write instead of
        // overwriting the writer with the stale value.
        properties.put("K", "A");
        clearInvocations(cursorWithDefault);
        assertThat(cursorWithDefault.updateCursorProperties(current -> {
            properties.put("K", "B");
            return current;
        })).succeedsWithin(5, TimeUnit.SECONDS);
        verify(cursorWithDefault, never()).putCursorProperty(Mockito.anyString(), Mockito.anyString());
        verify(cursorWithDefault, never()).removeCursorProperty(Mockito.anyString());

        // A null property map behaves as an empty one instead of throwing synchronously.
        Mockito.doReturn(null).when(cursorWithDefault).getCursorProperties();
        assertThat(cursorWithDefault.updateCursorProperties(current -> current))
                .succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testCursorPropertiesRefreshFromStoreOnVersionConflict() throws Exception {
        // Another factory's cursor commits first; the local write fails with BadVersionException
        // and, before the caller observes the failure, the cached snapshot already shows the
        // stored state the retry needs.
        String ledgerName = "version-conflict-refresh-ledger";
        String cursorName = "c1";
        ManagedLedger ownedLedger = openLedgerWithOwnershipChecker(ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor ownedCursor = ownedLedger.openCursor(cursorName);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(ownedCursor.getCursorProperties()).doesNotContainKey("k");

        CompletableFuture<Void> write = ownedCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnFailure =
                write.handle((__, ex) -> ownedCursor.getCursorProperties());

        assertThat(write).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(observedOnFailure.join()).containsEntry("k", "external");
    }

    @Test
    public void testCursorPropertiesRefreshFromStoreWhenCommitResponseIsLost() throws Exception {
        // The store commits the write and its response is lost. The refresh recognizes the
        // cursor's own publication, so the call completes successfully, and the cached
        // properties already reflect the committed write when the caller observes the result.
        String ledgerName = "lost-commit-response-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = isolatedFactory.open(ledgerName);
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        assertThat(isolatedCursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);

        failNextPut.set(true);
        CompletableFuture<Void> write = isolatedCursor.putCursorProperty("k", "b");
        CompletableFuture<Map<String, String>> observedOnCompletion =
                write.handle((__, ex) -> isolatedCursor.getCursorProperties());

        assertThat(write).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(committed.get()).as("the store committed the write before its response failed").isNotNull();
        assertThat(observedOnCompletion.join()).containsEntry("k", "b");
        CompletableFuture<Map<String, String>> durableRead =
                isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
        assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(durableRead.join()).containsEntry("k", "b");
    }

    @Test
    public void testCursorPropertiesDoNotAdoptAnotherWriterWithoutOwnershipChecker() throws Exception {
        // Without an ownership checker the refresh must adopt only the cursor's own committed
        // write: adopting another writer's version would let a later position persist or close
        // CAS succeed against it.
        String ledgerName = "no-checker-foreign-write-ledger";
        String cursorName = "c1";
        ManagedLedger localLedger = factory.open(ledgerName);
        ManagedCursor localCursor = localLedger.openCursor(cursorName);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> write = localCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnFailure =
                write.handle((__, ex) -> localCursor.getCursorProperties());

        assertThat(write).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(observedOnFailure.join()).doesNotContainKey("k");
    }

    @Test
    public void testCursorPropertiesStayUnchangedWhenOwnershipIsLost() throws Exception {
        String ledgerName = "ownership-lost-refresh-ledger";
        String cursorName = "c1";
        AtomicBoolean owns = new AtomicBoolean(true);
        ManagedLedger ownedLedger = openLedgerWithOwnershipChecker(ledgerName,
                () -> CompletableFuture.completedFuture(owns.get()));
        ManagedCursor ownedCursor = ownedLedger.openCursor(cursorName);
        owns.set(false);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> write = ownedCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnFailure =
                write.handle((__, ex) -> ownedCursor.getCursorProperties());

        assertThat(write).failsWithin(5, TimeUnit.SECONDS);
        assertThat(observedOnFailure.join()).doesNotContainKey("k");
    }

    @Test
    public void testCursorPropertiesStayUnchangedWhenOwnershipCheckFails() throws Exception {
        String ledgerName = "ownership-check-failed-refresh-ledger";
        String cursorName = "c1";
        AtomicBoolean ownershipAvailable = new AtomicBoolean(true);
        ManagedLedger ownedLedger = openLedgerWithOwnershipChecker(ledgerName,
                () -> ownershipAvailable.get() ? CompletableFuture.completedFuture(true)
                        : FutureUtil.failedFuture(new RuntimeException("ownership check unavailable")));
        ManagedCursor ownedCursor = ownedLedger.openCursor(cursorName);
        ownershipAvailable.set(false);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> write = ownedCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnFailure =
                write.handle((__, ex) -> ownedCursor.getCursorProperties());

        assertThat(write).failsWithin(5, TimeUnit.SECONDS);
        assertThat(observedOnFailure.join()).doesNotContainKey("k");
    }

    @Test
    public void testCursorPropertiesRefreshFailureFailsWithOriginalError() throws Exception {
        // When the re-read itself fails, the caller sees the original error and the cache keeps
        // the pre-write state.
        String ledgerName = "refresh-read-failed-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("cursor node read unavailable")))
                .when(spyStore).get(eq(path), any());
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> write = isolatedCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnFailure =
                write.handle((__, ex) -> isolatedCursor.getCursorProperties());

        assertThat(write).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(observedOnFailure.join()).isEmpty();
    }

    @Test
    public void testCursorPropertiesRefreshKeepsNewerLocalVersion() throws Exception {
        // The re-read delivers a snapshot that a later refresh has already moved past: the
        // not-older guard keeps the newer local state instead of going back.
        String ledgerName = "refresh-keeps-newer-local-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        CompletableFuture<Void> releaseFirstRead = new CompletableFuture<>();
        AtomicInteger reads = new AtomicInteger();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (reads.getAndIncrement() == 0) {
                // Capture the stored value now, deliver it only once released.
                return real.thenCompose(value -> releaseFirstRead.thenApply(__ -> value));
            }
            return real;
        }).when(spyStore).get(eq(path), any());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        // The conflict's re-read captures {k=external} and is held.
        CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "local");
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> reads.get() == 1);

        // A later conflict refreshes the local snapshot to a newer stored state.
        assertThat(externalCursor.putCursorProperty("k", "external2")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.putCursorProperty("k", "local2")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external2");

        releaseFirstRead.complete(null);
        assertThat(firstWrite).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external2");
    }

    private ManagedLedger openLedgerWithOwnershipChecker(String ledgerName,
                                                         Supplier<CompletableFuture<Boolean>> checker)
            throws InterruptedException {
        return openLedgerWithOwnershipChecker(factory, ledgerName, checker);
    }

    private ManagedLedger openLedgerWithOwnershipChecker(ManagedLedgerFactory ledgerFactory, String ledgerName,
                                                         Supplier<CompletableFuture<Boolean>> checker)
            throws InterruptedException {
        CountDownLatch openLatch = new CountDownLatch(1);
        AtomicReference<ManagedLedger> opened = new AtomicReference<>();
        ledgerFactory.asyncOpen(ledgerName, new ManagedLedgerConfig(), new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger managedLedger, Object ctx) {
                opened.set(managedLedger);
                openLatch.countDown();
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                openLatch.countDown();
            }
        }, checker, null);
        assertThat(openLatch.await(10, TimeUnit.SECONDS)).as("the ledger opens").isTrue();
        return opened.get();
    }

    private FaultInjectionMetadataStore cursorStoreWithLostPutResponse(String path, AtomicBoolean failNextPut,
                                                                      AtomicReference<Stat> committed) {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                return real.thenCompose(stat -> {
                    committed.set(stat);
                    return CompletableFuture.<Stat>failedFuture(
                            new MetadataStoreException("write response was lost"));
                });
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        return spyStore;
    }

    /**
     * Returns the pre-write cursor node on reads of {@code path} until that path is synced after the next cursor
     * write commits and loses its reply, or while {@code staleSnapshot} is set.
     */
    private FaultInjectionMetadataStore staleCursorStore(String path, AtomicBoolean failNextPut,
                                                         AtomicReference<GetResult> staleSnapshot,
                                                         AtomicBoolean synced) {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                staleSnapshot.set(metadataStore.get(path, Set.of()).join().orElseThrow());
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                return real.thenCompose(stat -> CompletableFuture.<Stat>failedFuture(
                        new MetadataStoreException("write response was lost")));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        doAnswer(invocation -> {
            GetResult stale = staleSnapshot.get();
            if (stale != null && !synced.get()) {
                return CompletableFuture.completedFuture(Optional.of(stale));
            }
            return invocation.callRealMethod();
        }).when(spyStore).get(eq(path), any());
        doAnswer(invocation -> {
            synced.set(true);
            return invocation.callRealMethod();
        }).when(spyStore).sync(path);
        return spyStore;
    }

    @Test
    public void testCursorPropertiesReadBackSyncsBeforeReadingOnLostResponse() throws Exception {
        String ledgerName = "property-read-back-sync-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicBoolean synced = new AtomicBoolean();
        AtomicReference<GetResult> staleSnapshot = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = staleCursorStore(path, failNextPut, staleSnapshot, synced);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = isolatedFactory.open(ledgerName);
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        assertThat(isolatedCursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);

        failNextPut.set(true);
        assertThat(isolatedCursor.putCursorProperty("k", "b")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(synced).as("the read-back must sync the cursor node first").isTrue();
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "b");
    }

    @Test
    public void testCursorLedgerPublicationReadBackSyncsBeforeReadingOnLostResponse() throws Exception {
        String ledgerName = "publication-read-back-sync-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicBoolean synced = new AtomicBoolean();
        AtomicReference<GetResult> staleSnapshot = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = staleCursorStore(path, failNextPut, staleSnapshot, synced);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        openCursorLedger(isolatedLedger, isolatedCursor);

        failNextPut.set(true);
        assertThat(createCursorMetadataLedger(isolatedCursor)).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(synced).as("the read-back must sync the cursor node first").isTrue();
    }

    @Test
    public void testMarkDeleteVersionRefreshSyncsBeforeReadingStoredProperties() throws Exception {
        String ledgerName = "version-refresh-sync-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicReference<GetResult> staleSnapshot = new AtomicReference<>();
        AtomicBoolean synced = new AtomicBoolean();
        FaultInjectionMetadataStore spyStore = staleCursorStore(path, new AtomicBoolean(), staleSnapshot, synced);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        Position position = openCursorLedger(isolatedLedger, isolatedCursor);
        staleSnapshot.set(metadataStore.get(path, Set.of()).join().orElseThrow());

        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> markDelete = markDeleteWithMetadataStoreFallback(isolatedCursor, position);
        assertThat(markDelete).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(synced).as("the version refresh must sync the cursor node first").isTrue();
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external");
    }

    @Test
    public void testMarkDeleteVersionRefreshAdoptsStoredProperties() throws Exception {
        // The mark-delete persist fails with BadVersion after another factory's cursor wrote the
        // metadata. The ownership refresh must adopt the stored properties together with the
        // fresh version: leaving the stale properties paired with the fresh version would let an
        // update computed from the stale properties win the store's version check.
        CountDownLatch openLatch = new CountDownLatch(1);
        AtomicReference<ManagedLedger> openedLedger = new AtomicReference<>();
        factory.asyncOpen("version-refresh-test-ledger", new ManagedLedgerConfig(),
                new AsyncCallbacks.OpenLedgerCallback() {
                    @Override
                    public void openLedgerComplete(ManagedLedger managedLedger, Object ctx) {
                        openedLedger.set(managedLedger);
                        openLatch.countDown();
                    }

                    @Override
                    public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        openLatch.countDown();
                    }
                }, () -> CompletableFuture.completedFuture(true), null);
        assertThat(openLatch.await(10, TimeUnit.SECONDS)).isTrue();
        ManagedLedger ownedLedger = openedLedger.get();
        ManagedCursor ownedCursor = ownedLedger.openCursor("c1");
        assertThat(ownedCursor.putCursorProperty("k", "a")).succeedsWithin(5, TimeUnit.SECONDS);
        Position position = ownedLedger.addEntry("entry".getBytes(StandardCharsets.UTF_8));

        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open("version-refresh-test-ledger").openCursor("c1");
        assertThat(externalCursor.putCursorProperty("k", "b")).succeedsWithin(5, TimeUnit.SECONDS);

        CompletableFuture<Void> markDelete = new CompletableFuture<>();
        ownedCursor.asyncMarkDelete(position, new AsyncCallbacks.MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                markDelete.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                markDelete.completeExceptionally(exception);
            }
        }, null);
        // The refresh fails the top-level call so the next mark-delete retries, so settling with
        // BadVersion is expected either way.
        CompletableFuture<Void> markDeleteSettled = markDelete.handle((res, ex) -> {
            if (ex == null) {
                return null;
            }
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof ManagedLedgerException.BadVersionException) {
                return null;
            }
            throw new CompletionException(cause);
        });
        assertThat(markDeleteSettled).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(ownedCursor.getCursorProperties()).containsEntry("k", "b");
    }

    @Test
    public void testDelayedSuccessReplyKeepsTheNewerSnapshot() throws Exception {
        // A write commits but its success reply is delayed. A conflicting update refreshes the
        // cache to the committed version, and a later write moves it past that. Replaying the
        // delayed reply must report success without rolling the cache back to the older version.
        String ledgerName = "delayed-success-reply-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean delayNextPut = new AtomicBoolean();
        CompletableFuture<Void> releaseFirstReply = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
            if (delayNextPut.compareAndSet(true, false)) {
                return real.thenCompose(stat -> releaseFirstReply.thenApply(__ -> stat));
            }
            return real;
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());

        // The first write commits, but its reply is held back.
        delayNextPut.set(true);
        CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "first");
        CompletableFuture<Map<String, String>> observedOnFirstCompletion =
                firstWrite.handle((__, ex) -> isolatedCursor.getCursorProperties());

        // The conflicting update refreshes the cache to the committed {k=first} and fails.
        assertThat(isolatedCursor.putCursorProperty("k", "second")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "first");

        // A later write commits and moves the cache to {k=third}.
        assertThat(isolatedCursor.putCursorProperty("k", "third")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "third");

        // The delayed reply arrives: success, without rolling the cache back.
        releaseFirstReply.complete(null);
        assertThat(firstWrite).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(observedOnFirstCompletion.join()).containsEntry("k", "third");
        CompletableFuture<Map<String, String>> durableRead =
                isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
        assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(durableRead.join()).containsEntry("k", "third");
    }

    @Test
    public void testDelayedReadOfPreviousCursorNodeDoesNotRollBackAfterRecreation() throws Exception {
        String ledgerName = "delayed-read-after-cursor-node-recreation-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean delayNextRead = new AtomicBoolean();
        AtomicInteger delayedReads = new AtomicInteger();
        AtomicReference<GetResult> delayedSnapshot = new AtomicReference<>();
        CompletableFuture<Void> releaseDelayedRead = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (delayNextRead.compareAndSet(true, false)) {
                delayedReads.incrementAndGet();
                return real.thenCompose(value -> {
                    value.ifPresent(delayedSnapshot::set);
                    return releaseDelayedRead.thenApply(__ -> value);
                });
            }
            return real;
        }).when(spyStore).get(eq(path), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        assertThat(isolatedCursor.putCursorProperty("k", "old")).succeedsWithin(5, TimeUnit.SECONDS);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        // The conflict refresh captures the old cursor node and is held.
        delayNextRead.set(true);
        CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "local");
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> delayedReads.get() == 1);

        assertThat(externalCursor.putCursorProperty("k", "external2")).succeedsWithin(5, TimeUnit.SECONDS);
        GetResult newerNode = metadataStore.get(path, Set.of()).join().orElseThrow();
        metadataStore.delete(path, Optional.of(newerNode.getStat().getVersion())).join();
        Thread.sleep(10);
        Stat recreated = metadataStore.put(path, newerNode.getValue(), Optional.of(-1L)).join();
        assertThat(recreated.getCreationTimestamp())
                .isGreaterThan(delayedSnapshot.get().getStat().getCreationTimestamp());
        // Move the recreated node to the delayed read's version. A stale adoption would then make
        // the cached version match the recreated node, allowing the next CAS to persist stale data.
        for (long version = recreated.getVersion();
                version < delayedSnapshot.get().getStat().getVersion(); version++) {
            metadataStore.put(path, newerNode.getValue(), Optional.of(version)).join();
        }

        assertThat(isolatedCursor.putCursorProperty("k", "second")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external2");
        releaseDelayedRead.complete(null);
        assertThat(firstWrite).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties())
                .as("the previous node's delayed read must not replace the recreated node")
                .containsEntry("k", "external2");

        assertThat(isolatedCursor.putCursorProperty("hijack", "1")).succeedsWithin(5, TimeUnit.SECONDS);
        CompletableFuture<Map<String, String>> durableRead =
                isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
        assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(durableRead.join()).containsEntry("k", "external2").containsEntry("hijack", "1");
    }

    @Test
    public void testDelayedReadWithLargerTimestampDoesNotRollBackAfterStoreMigration() throws Exception {
        // An online metadata-store migration copies the value and the version but not the
        // creation timestamp: the target store assigns its own, which can be smaller than the
        // source's. A refresh read that the source served before the cutover carries the larger
        // timestamp and must not override the cache after the cursor has written successfully on
        // the target.
        String ledgerName = "migration-larger-timestamp-read-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean delayNextRead = new AtomicBoolean();
        AtomicInteger delayedReads = new AtomicInteger();
        CompletableFuture<Void> releaseDelayedRead = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (delayNextRead.compareAndSet(true, false)) {
                delayedReads.incrementAndGet();
                return real.thenCompose(value -> releaseDelayedRead.thenApply(__ -> value.map(result -> {
                    // The source store's clock ran ahead of the target's: the same record and
                    // version with a larger creation timestamp.
                    Stat sourceStat = result.getStat();
                    return new GetResult(result.getValue(),
                            new Stat(path, sourceStat.getVersion(),
                                    sourceStat.getCreationTimestamp() + TimeUnit.HOURS.toMillis(1),
                                    sourceStat.getModificationTimestamp(), sourceStat.isEphemeral(),
                                    sourceStat.isCreatedBySelf()));
                })));
            }
            return real;
        }).when(spyStore).get(eq(path), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        assertThat(isolatedCursor.putCursorProperty("k", "old")).succeedsWithin(5, TimeUnit.SECONDS);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        // The conflict refresh is served by the source store and held.
        delayNextRead.set(true);
        CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "local");
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> delayedReads.get() == 1);

        // After the cutover a target write advances the cursor; its creation timestamp is smaller
        // than the held source read's. The next write's refresh adopts the target record while
        // the source read is still held.
        assertThat(externalCursor.putCursorProperty("k", "external2")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.putCursorProperty("k", "second")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external2");

        releaseDelayedRead.complete(null);
        assertThat(firstWrite).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties())
                .as("the larger source timestamp must not override the moved cache")
                .containsEntry("k", "external2");

        // The next write CASes from the target record, not from the source read's version.
        assertThat(isolatedCursor.putCursorProperty("hijack", "1")).succeedsWithin(5, TimeUnit.SECONDS);
        CompletableFuture<Map<String, String>> durableRead =
                isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
        assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(durableRead.join()).containsEntry("k", "external2").containsEntry("hijack", "1");
    }

    @Test
    public void testCursorPropertiesSkipAdoptionWithoutCheckerAfterClose() throws Exception {
        // Without a checker the refresh recognizes the cursor's own committed write, but the
        // cursor has closed by the time the re-read is served: the cache is left as it was,
        // and the committed write is still reported as success.
        String ledgerName = "no-checker-close-refresh-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        CompletableFuture<Void> releaseFirstRead = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = isolatedFactory.open(ledgerName);
        ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                return real.thenCompose(stat -> CompletableFuture.<Stat>failedFuture(
                        new MetadataStoreException("write response was lost")));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        AtomicInteger reads = new AtomicInteger();
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (reads.getAndIncrement() == 0) {
                return real.thenCompose(value -> releaseFirstRead.thenApply(__ -> value));
            }
            return real;
        }).when(spyStore).get(eq(path), any());

        // The write commits, but its response is lost, and the conflict's re-read is held
        // until the cursor has closed.
        failNextPut.set(true);
        CompletableFuture<Void> write = isolatedCursor.putCursorProperty("k", "local");
        CompletableFuture<Map<String, String>> observedOnCompletion =
                write.handle((__, ex) -> isolatedCursor.getCursorProperties());
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> reads.get() == 1);
        // The close persist CASes with the pre-write version the cache still holds, while the
        // held write has already advanced the store: the close fails, and the state stays in
        // Closing, which counts as closed.
        assertThatThrownBy(isolatedCursor::close)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        releaseFirstRead.complete(null);

        assertThat(write).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(observedOnCompletion.join()).doesNotContainKey("k");
    }

    @Test
    public void testDelayedSuccessReplyConcurrentWithRefreshKeepsTheNewestSnapshot() throws Exception {
        // The success reply's version check and its cache publication run in one critical
        // section. This drives the delayed reply against a conflict refresh whose ownership
        // check settles concurrently — once in a fixed order, once with both released together —
        // and asserts the invariant the atomic adoption keeps: the cached properties match the
        // durable record once everything settles.
        for (int round = 0; round < 2; round++) {
            String ledgerName = "delayed-reply-concurrent-refresh-ledger-" + round;
            String cursorName = "c1";
            String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
            AtomicBoolean delayNextPut = new AtomicBoolean();
            CompletableFuture<Void> releaseFirstReply = new CompletableFuture<>();
            CompletableFuture<Boolean> ownershipCheck = new CompletableFuture<>();
            AtomicReference<CompletableFuture<Boolean>> firstOwnershipCheck = new AtomicReference<>();
            FaultInjectionMetadataStore spyStore = spy(metadataStore);
            @Cleanup("shutdown")
            ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
            ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                    () -> {
                        CompletableFuture<Boolean> first = firstOwnershipCheck.getAndSet(null);
                        return first != null ? first : CompletableFuture.completedFuture(true);
                    });
            ManagedCursor isolatedCursor = isolatedLedger.openCursor(cursorName);
            firstOwnershipCheck.set(ownershipCheck);
            doAnswer(invocation -> {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                if (delayNextPut.compareAndSet(true, false)) {
                    return real.thenCompose(stat -> releaseFirstReply.thenApply(__ -> stat));
                }
                return real;
            }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());

            // The first write commits, but its reply is held; the conflicting update's refresh
            // waits on the ownership check.
            delayNextPut.set(true);
            CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "first");
            CompletableFuture<Void> conflictingWrite = isolatedCursor.putCursorProperty("k", "second");
            // The refresh's re-read ran and reached for the ownership check.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> firstOwnershipCheck.get() == null);

            if (round == 0) {
                // The refresh settles first and adopts {k=first}; a later write moves the cache
                // past it before the delayed reply is released.
                ownershipCheck.complete(true);
                assertThat(conflictingWrite).failsWithin(5, TimeUnit.SECONDS);
                assertThat(isolatedCursor.putCursorProperty("k", "third")).succeedsWithin(5, TimeUnit.SECONDS);
                releaseFirstReply.complete(null);
            } else {
                // The reply, the ownership check and a later write are released together:
                // whichever order the continuations run in, the cache must not end up behind
                // the durable record. The tasks run on a dedicated executor: a timed
                // CyclicBarrier await is not a ManagedBlocker, so the ForkJoin common pool
                // could leave the third task unstarted on a small or busy machine.
                @Cleanup("shutdownNow")
                ExecutorService executor = Executors.newFixedThreadPool(3);
                CyclicBarrier barrier = new CyclicBarrier(3);
                CompletableFuture<Void> laterWrite = CompletableFuture.supplyAsync(() -> {
                    await(barrier);
                    return null;
                }, executor).thenCompose(__ -> isolatedCursor.putCursorProperty("k", "third"));
                CompletableFuture<Void> releaseReply = CompletableFuture.runAsync(() -> {
                    await(barrier);
                    releaseFirstReply.complete(null);
                }, executor);
                CompletableFuture<Void> releaseOwnership = CompletableFuture.runAsync(() -> {
                    await(barrier);
                    ownershipCheck.complete(true);
                }, executor);
                // The later write either commits (its base had already moved) or conflicts
                // and fails after its own refresh: both interleavings are legal, the invariant
                // below is what must hold.
                assertThat(laterWrite.handle((__, ex) -> ex)).succeedsWithin(10, TimeUnit.SECONDS);
                assertThat(releaseReply).succeedsWithin(10, TimeUnit.SECONDS);
                assertThat(releaseOwnership).succeedsWithin(10, TimeUnit.SECONDS);
                assertThat(conflictingWrite).failsWithin(5, TimeUnit.SECONDS);
            }

            assertThat(firstWrite).succeedsWithin(5, TimeUnit.SECONDS);
            CompletableFuture<Map<String, String>> durableRead =
                    isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
            assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(isolatedCursor.getCursorProperties())
                    .as("the cache matches the durable record (round " + round + ")")
                    .isEqualTo(durableRead.join());
        }
    }

    @Test
    public void testDelayedPublicationReplyKeepsNewerProperties() throws Exception {
        checkDelayedPositionWriteReplyKeepsNewerProperties("delayed-publication-reply-ledger",
                (openCursor, position) -> createCursorMetadataLedger(openCursor));
    }

    @Test
    public void testDelayedMetadataStoreFallbackReplyKeepsNewerProperties() throws Exception {
        checkDelayedPositionWriteReplyKeepsNewerProperties("delayed-fallback-reply-ledger",
                this::markDeleteWithMetadataStoreFallback);
    }

    private void checkDelayedPositionWriteReplyKeepsNewerProperties(String ledgerName,
            BiFunction<ManagedCursorImpl, Position, CompletableFuture<Void>> positionWrite) throws Exception {
        // A write of the cursor position commits but its success reply is delayed. A conflicting property
        // update refreshes the cache to the committed version, and its retry moves the cache past it.
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean delayNextPut = new AtomicBoolean();
        CompletableFuture<Void> committed = new CompletableFuture<>();
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
            if (delayNextPut.compareAndSet(true, false)) {
                return real.thenCompose(stat -> {
                    committed.complete(null);
                    return releaseReply.thenApply(__ -> stat);
                });
            }
            return real;
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        Position position = openCursorLedger(isolatedLedger, isolatedCursor);

        delayNextPut.set(true);
        CompletableFuture<Void> write = positionWrite.apply(isolatedCursor, position);
        assertThat(committed).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.putCursorProperty("k", "v")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.putCursorProperty("k", "v")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(write).isNotDone();

        releaseReply.complete(null);
        assertThat(write).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties())
                .as("the delayed reply must not roll back the newer properties")
                .containsExactly(Map.entry("k", "v"));
        // The closing write uses the cached version, so it fails if the reply has rolled the version back.
        isolatedCursor.close();
        CompletableFuture<Map<String, String>> durableRead =
                isolatedFactory.getCursorPropertiesAsync(ledgerName, cursorName);
        assertThat(durableRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(durableRead.join()).containsExactly(Map.entry("k", "v"));
    }

    @Test
    public void testDelayedRefreshOfMetadataStoreFallbackKeepsNewerProperties() throws Exception {
        // The metadata store fallback of a mark-delete conflicts with another writer, and the re-read that
        // refreshes the version is delayed until a later refresh has moved the cache past it.
        String ledgerName = "delayed-fallback-refresh-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean delayNextRead = new AtomicBoolean();
        CompletableFuture<Void> delayedRead = new CompletableFuture<>();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (delayNextRead.compareAndSet(true, false)) {
                return real.thenCompose(value -> {
                    delayedRead.complete(null);
                    return releaseRead.thenApply(__ -> value);
                });
            }
            return real;
        }).when(spyStore).get(eq(path), any());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        Position position = openCursorLedger(isolatedLedger, isolatedCursor);
        @Cleanup("shutdown")
        ManagedLedgerFactory externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor externalCursor = externalFactory.open(ledgerName).openCursor(cursorName);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);

        delayNextRead.set(true);
        CompletableFuture<Void> markDelete = markDeleteWithMetadataStoreFallback(isolatedCursor, position);
        assertThat(delayedRead).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(externalCursor.putCursorProperty("k", "external2")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.putCursorProperty("k", "local")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external2");

        releaseRead.complete(null);
        assertThat(markDelete).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(isolatedCursor.getCursorProperties())
                .as("the delayed refresh must not roll back the newer properties")
                .containsEntry("k", "external2");
        assertThat(isolatedCursor.putCursorProperty("k", "local")).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testPublicationReplyIsAdoptedAfterStoreMigration() throws Exception {
        // A property update is rejected while the metadata is copied, and the source store serves its re-read.
        // After the cutover, a publication that started from the same cached record commits on the target store,
        // which assigns its own creation timestamp. The re-read returns the record that is already cached, so
        // the cache has not moved and the cursor must adopt the reply of the publication.
        String ledgerName = "migration-publication-reply-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean rejectNextPut = new AtomicBoolean();
        AtomicBoolean delayNextRead = new AtomicBoolean();
        AtomicBoolean onTargetStore = new AtomicBoolean();
        CompletableFuture<Void> sourceRead = new CompletableFuture<>();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        CompletableFuture<Void> committed = new CompletableFuture<>();
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (rejectNextPut.compareAndSet(true, false)) {
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("store is read-only"));
            }
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
            if (!onTargetStore.get()) {
                return real;
            }
            return real.thenCompose(stat -> {
                committed.complete(null);
                return releaseReply.thenApply(__ -> new Stat(path, stat.getVersion(),
                        stat.getCreationTimestamp() + TimeUnit.HOURS.toMillis(1), stat.getModificationTimestamp(),
                        stat.isEphemeral(), stat.isCreatedBySelf()));
            });
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (delayNextRead.compareAndSet(true, false)) {
                return real.thenCompose(value -> {
                    sourceRead.complete(null);
                    return releaseRead.thenApply(__ -> value);
                });
            }
            return real;
        }).when(spyStore).get(eq(path), any());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        openCursorLedger(isolatedLedger, isolatedCursor);

        rejectNextPut.set(true);
        delayNextRead.set(true);
        CompletableFuture<Void> propertyUpdate = isolatedCursor.putCursorProperty("k", "v");
        assertThat(sourceRead).succeedsWithin(5, TimeUnit.SECONDS);
        onTargetStore.set(true);
        CompletableFuture<Void> publication = createCursorMetadataLedger(isolatedCursor);
        assertThat(committed).succeedsWithin(5, TimeUnit.SECONDS);

        releaseRead.complete(null);
        assertThat(propertyUpdate).failsWithin(5, TimeUnit.SECONDS);
        releaseReply.complete(null);
        assertThat(publication).succeedsWithin(5, TimeUnit.SECONDS);
        // The closing write uses the cached version, so it fails if the reply was not adopted.
        isolatedCursor.close();
    }

    /**
     * Opens a cursor ledger for writing.
     *
     * @return a position that the cursor has not acknowledged yet
     */
    private static Position openCursorLedger(ManagedLedger ledger, ManagedCursorImpl cursor) throws Exception {
        Position first = ledger.addEntry("entry-1".getBytes(StandardCharsets.UTF_8));
        Position second = ledger.addEntry("entry-2".getBytes(StandardCharsets.UTF_8));
        cursor.markDelete(first);
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> cursor.getState().equals(ManagedCursorImpl.State.Open.toString()));
        return second;
    }

    private CompletableFuture<Void> markDeleteWithMetadataStoreFallback(ManagedCursorImpl cursor, Position position) {
        // The cursor ledger rejects the position, so the cursor writes it to the metadata store instead.
        bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
        CompletableFuture<Void> result = new CompletableFuture<>();
        cursor.asyncMarkDelete(position, new AsyncCallbacks.MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new CompletionException(e);
        }
    }

    @Test
    public void testRefreshAdoptionReclaimsRetainedCursorLedgers() throws Exception {
        // A cursor-ledger publication times out and its candidate is retained. A property write
        // commits without referencing that ledger but its reply is delayed; a conflict refresh
        // adopting the record another writer committed proves the retained ledger unreferenced
        // and must reclaim it — the broker may restart before any other update runs.
        String ledgerName = "refresh-adoption-reclaims-retained-ledger";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean timeOutNextPut = new AtomicBoolean();
        AtomicBoolean delayNextPut = new AtomicBoolean();
        CompletableFuture<Void> releaseFirstReply = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (timeOutNextPut.compareAndSet(true, false)) {
                // The server never applies the write, but the cursor cannot tell this from a lost response.
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write request timed out"));
            }
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
            if (delayNextPut.compareAndSet(true, false)) {
                return real.thenCompose(stat -> releaseFirstReply.thenApply(__ -> stat));
            }
            return real;
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedger isolatedLedger = openLedgerWithOwnershipChecker(isolatedFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursorImpl isolatedCursor = (ManagedCursorImpl) isolatedLedger.openCursor(cursorName);
        // Open the external cursor before the baseline: its first open rolls the data ledger over,
        // and that new data ledger must not be mistaken for the retained publication candidate.
        // It carries an ownership checker so its first conflicting write refreshes its base.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl externalFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger externalLedger = openLedgerWithOwnershipChecker(externalFactory, ledgerName,
                () -> CompletableFuture.completedFuture(true));
        ManagedCursor externalCursor = externalLedger.openCursor(cursorName);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        // The publication times out; its candidate ledger is retained.
        timeOutNextPut.set(true);
        assertThat(publicationFailure(createCursorMetadataLedger(isolatedCursor)))
                .hasMessageContaining("write request timed out");
        Set<Long> created = ledgersCreatedSince(ledgersBefore);
        assertThat(created).as("a candidate whose CAS may still commit is retained").hasSize(1);
        long retainedLedger = created.iterator().next();

        // A property write commits without referencing the retained ledger; its reply is delayed.
        delayNextPut.set(true);
        CompletableFuture<Void> firstWrite = isolatedCursor.putCursorProperty("k", "first");
        // Another writer advances the record: its first write conflicts with the delayed one and
        // refreshes its base to the committed {k=first}, the second commits past it.
        assertThat(externalCursor.putCursorProperty("k", "warmup")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(externalCursor.putCursorProperty("k", "external")).succeedsWithin(5, TimeUnit.SECONDS);
        // The cursor's next property write conflicts, and the refresh adopts that newer record:
        // the adopted record proves the retained ledger unreferenced, so it is reclaimed.
        assertThat(isolatedCursor.putCursorProperty("k", "second")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(isolatedCursor.getCursorProperties()).containsEntry("k", "external");
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(ledgersCreatedSince(ledgersBefore))
                        .as("the refresh adoption reclaims the retained ledger").isEmpty());

        releaseFirstReply.complete(null);
        assertThat(firstWrite).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(ledgersCreatedSince(ledgersBefore))
                .as("the delayed reply is too old to adopt and claims nothing back").isEmpty();
    }

    private CompletableFuture<Void> createCursorMetadataLedger(ManagedCursorImpl cursor) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        cursor.createNewMetadataLedger(new ManagedCursorImpl.VoidCallback() {
            @Override
            public void operationComplete() {
                result.complete(null);
            }

            @Override
            public void operationFailed(ManagedLedgerException error) {
                result.completeExceptionally(error);
            }
        });
        return result;
    }

    private static Throwable publicationFailure(CompletableFuture<Void> publication) throws Exception {
        try {
            publication.get(5, TimeUnit.SECONDS);
            return null;
        } catch (ExecutionException e) {
            return FutureUtil.unwrapCompletionException(e);
        }
    }

    private Set<Long> ledgersCreatedSince(Set<Long> before) {
        Set<Long> created = new HashSet<>(bkc.getLedgerMap().keySet());
        created.removeAll(before);
        return created;
    }

    private CompletableFuture<Void> flattened(
            Supplier<CompletableFuture<Void>> operation) {
        // An operation can block, for example in its properties function, so it doesn't run on the common pool
        return CompletableFuture.supplyAsync(operation, cachedExecutor).thenCompose(future -> future);
    }
}
