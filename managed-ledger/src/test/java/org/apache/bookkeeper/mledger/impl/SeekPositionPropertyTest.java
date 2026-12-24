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
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException.Stage;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.RangeChangedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.IndexedOffloader;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SeekPositionPropertyTest extends MockedBookKeeperTestCase {
    private static final int ENTRY_COUNT = 61;

    private record Sample(Position position, int value) {}

    @DataProvider
    public Object[][] searchLayouts() {
        return new Object[][] {{509L, 128, false}, {27988L, 3, false}, {28451L, 17, true}};
    }

    @Test(dataProvider = "searchLayouts", timeOut = 60000)
    public void searchAndRetryAgreeWithLinearScan(long seed, int entriesPerLedger, boolean offload) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(-1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        @Cleanup
        IndexedOffloader offloader = new IndexedOffloader(5);
        if (offload) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadedReadPriority(
                    OffloadedReadPriority.TIERED_STORAGE_FIRST);
            config.setLedgerOffloader(offloader);
        }
        @Cleanup
        ManagedLedger ledger = factory.open("seek-model-" + seed, config);
        // Allocate a BookKeeper ledger elsewhere so a rollover has to cross a gap in ledger IDs.
        if (entriesPerLedger < ENTRY_COUNT) {
            factory.open("other-ledger-" + seed, initManagedLedgerConfig(defaultConfig())).close();
        }

        // Include duplicates and gaps. Leave the final ledger partially filled in every layout.
        List<Sample> entries = new ArrayList<>();
        int value = 0;
        for (int i = 0; i < ENTRY_COUNT; i++) {
            value += random.nextInt(3);
            entries.add(new Sample(ledger.addEntry(new byte[]{(byte) value}), value));
        }
        if (entriesPerLedger < ENTRY_COUNT) {
            assertThat(entries.get(entriesPerLedger).position().getLedgerId())
                    .isGreaterThan(entries.getFirst().position().getLedgerId() + 1);
        }
        if (offload) {
            ledger.offloadPrefix(entries.getLast().position());
        }

        for (int trial = 0; trial < 160; trial++) {
            Range<Position> range = randomRange(random, entries);
            int target = random.nextInt(value + 3);
            // Probe numbers start at one. Zero or a number beyond the search length lets it finish.
            int failOn = random.nextInt(8);
            String context = "seed=" + seed + ", trial=" + trial + ", range=" + range
                    + ", target=" + target + ", failOn=" + failOn;
            checkSearch(ledger, entries, range, target, failOn, context);
        }
        if (offload) {
            assertThat(offloader.indexLookups.get()).as("indexed probes for seed %d", seed).isPositive();
        }
    }

    @DataProvider
    public Object[][] recoveryLayouts() {
        return new Object[][] {{509L, 5}, {27988L, 9}, {28451L, 17}};
    }

    @Test(dataProvider = "recoveryLayouts", timeOut = 60000)
    public void retryAndContinueWithinTheOriginalBounds(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(0);
        @Cleanup
        ManagedLedger ledger = factory.open("seek-recovery-" + seed, recoveryConfig(capacity));
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("follower");
        List<Sample> entries = new ArrayList<>();
        for (int trial = 0; trial < 12; trial++) {
            // Leave the writer open so the model knows the unwritten successor before the next append.
            int count = random.nextInt(4, 8);
            if ((entries.size() + count) % capacity == 0) {
                count++;
            }
            appendSamples(ledger, entries, count);
            Sample tail = entries.getLast();
            int target = tail.value() + random.nextInt(1, 3);
            Position lower = entries.get(random.nextInt(entries.size() - 2)).position();
            Position upper = PositionFactory.create(tail.position().getLedgerId(),
                    tail.position().getEntryId() + random.nextInt(2, 6));
            Range<Position> request = switch (trial % 3) {
                case 0 -> Range.atLeast(lower);
                case 1 -> Range.closedOpen(lower, upper);
                default -> Range.openClosed(lower, upper);
            };
            String context = "seed=" + seed + ", trial=" + trial + ", request=" + request + ", target=" + target;
            Position before = cursor.getReadPosition();
            // Exercise every pair, including repeated failures without progress.
            Stage first = trial % 2 == 0 ? Stage.READ : Stage.EVALUATE;
            Stage second = trial % 4 < 2 ? Stage.READ : Stage.EVALUATE;
            Range<Position> retry = failProbe(ledger, entries, request, target, first, random, context);
            retry = failProbe(ledger, entries, retry, target, second, random, context);
            SeekResult miss = search(ledger, entries, retry, target, context);
            assertThat(miss).as(context).isInstanceOf(SeekResult.Exhausted.class);
            assertThat(cursor.getReadPosition()).as(context).isEqualTo(before);

            // The retry is bounded by the old tail. Continue within the caller's original request.
            Position resume = miss.seekPosition().orElseThrow();
            assertThat(retry.contains(resume)).as(context).isFalse();
            assertThat(request.contains(resume)).as(context).isTrue();
            cursor.seek(resume);
            Range<Position> suffix = request.intersection(Range.atLeast(resume));
            SeekResult empty = search(ledger, entries, suffix, target, context);
            assertThat(empty).as(context).isInstanceOf(SeekResult.Empty.class);
            empty.seekPosition().ifPresent(cursor::seek);
            assertThat(cursor.getReadPosition()).as(context).isEqualTo(resume);

            // Four more entries cover both possible targets, including ties and ledger boundaries.
            int next = entries.size();
            appendSamples(ledger, entries, 4);
            Stage stage = random.nextBoolean() ? Stage.READ : Stage.EVALUATE;
            Range<Position> remaining = failProbe(ledger, entries, suffix, target, stage, random, context);
            SeekResult recovered = search(ledger, entries, remaining, target, context);
            List<Sample> original = entries.stream().filter(s -> request.contains(s.position())).toList();
            SeekResult expected = linearScan(entries, original, target);
            assertThat(recovered.seekPosition()).as(context).isEqualTo(expected.seekPosition());
            Optional<Sample> firstMatch = original.stream().filter(s -> s.value() >= target).findFirst();
            if (stage == Stage.EVALUATE) {
                // An alternate decoder can also scan the remaining entries in order.
                assertThat(scan(ledger, remaining, target, context)).as(context).isEqualTo(firstMatch);
            }
            assertThat(readOne(cursor, PositionFactory.LATEST)).as(context).containsExactly(entries.get(next));
            if (recovered instanceof SeekResult.Matched match) {
                cursor.seek(match.position());
                assertThat(readOne(cursor, PositionFactory.LATEST)).as(context)
                        .containsExactly(firstMatch.orElseThrow());
            } else {
                assertThat(recovered).as(context).isInstanceOf(SeekResult.Exhausted.class);
                assertThat(request.contains(recovered.seekPosition().orElseThrow())).as(context).isFalse();
            }
        }
    }

    private ManagedLedgerConfig recoveryConfig(int capacity) {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(capacity)
                .setRetentionTime(-1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setAutoSkipNonRecoverableData(true);
        config.setReadAheadEnabled(false);
        return config;
    }

    private static void appendSamples(ManagedLedger ledger, List<Sample> entries, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            int value = entries.size() / 2;
            entries.add(new Sample(ledger.addEntry(new byte[]{(byte) value}), value));
        }
    }

    private Range<Position> failProbe(ManagedLedger ledger, List<Sample> entries, Range<Position> range,
                                      int target, Stage stage, Random random, String context) throws Exception {
        List<Sample> candidates = entries.stream().filter(s -> range.contains(s.position())).toList();
        // A false first and a true last leave at least one interior probe with three or more candidates.
        int available = 1;
        if (candidates.size() > 1 && candidates.getFirst().value() < target) {
            available = candidates.size() > 2 && candidates.getLast().value() >= target ? 3 : 2;
        }
        int failOn = random.nextInt(1, available + 1);
        String step = context + ", range=" + range + ", stage=" + stage + ", failOn=" + failOn;
        var readError = new NonRecoverableLedgerException("injected storage failure");
        var evaluationError = new IllegalStateException("injected evaluation failure");
        List<Position> reads = new ArrayList<>();
        List<Sample> classified = new ArrayList<>();
        bkc.setReadHandleInterceptor((id, first, last, data) -> {
            reads.add(PositionFactory.create(id, first));
            if (stage == Stage.READ && reads.size() == failOn) {
                data.close();
                return CompletableFuture.failedFuture(readError);
            }
            return CompletableFuture.completedFuture(data);
        });
        FindPositionException failure;
        try {
            var attempt = ledger.asyncFindSeekPosition(range, entry -> {
                if (stage == Stage.EVALUATE && classified.size() + 1 == failOn) {
                    throw evaluationError;
                }
                Sample probe = sample(entry);
                classified.add(probe);
                return probe.value() >= target;
            });
            failure = failureOf(attempt, FindPositionException.class, step);
        } finally {
            bkc.setReadHandleInterceptor(null);
        }
        assertThat(reads).as(step).hasSize(failOn).doesNotHaveDuplicates().allMatch(range::contains);
        assertThat(classified).as(step).hasSize(failOn - 1).allMatch(candidates::contains);
        assertThat(classified).as(step).extracting(Sample::position).containsExactlyElementsOf(
                reads.subList(0, failOn - 1));
        assertFailure(failure, stage, stage == Stage.READ ? readError : evaluationError, reads.getLast(),
                remainingCandidates(candidates, classified, target), step);
        return failure.getRemaining();
    }

    private static void assertFailure(Throwable error, Stage stage, Throwable cause, Position failedAt,
                                      List<Sample> remaining, String context) {
        assertThat(error).as(context).isInstanceOfSatisfying(FindPositionException.class, failure -> {
            assertThat(failure.getStage()).as(context).isEqualTo(stage);
            assertThat(failure.getCause()).as(context).isSameAs(cause);
            assertThat(failure.getFailedAt()).as(context).isEqualTo(failedAt);
            assertThat(failure.getRemaining()).as(context)
                    .isEqualTo(Range.closed(remaining.getFirst().position(), remaining.getLast().position()));
        });
    }

    private static <T extends Throwable> T failureOf(CompletableFuture<?> attempt, Class<T> type, String context)
            throws Exception {
        Throwable error = attempt.handle((result, failure) -> failure).get(5, TimeUnit.SECONDS);
        assertThat(error).as(context).isNotNull();
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        assertThat(cause).as(context).isInstanceOf(type);
        return type.cast(cause);
    }

    private static SeekResult search(ManagedLedger ledger, List<Sample> entries, Range<Position> range,
                                     int target, String context) throws Exception {
        List<Sample> candidates = entries.stream().filter(s -> range.contains(s.position())).toList();
        SeekResult result = ledger.asyncFindSeekPosition(range, entry -> entry.getData()[0] >= target)
                .get(5, TimeUnit.SECONDS);
        assertThat(result).as(context + ", range=" + range).isEqualTo(linearScan(entries, candidates, target));
        return result;
    }

    private static Optional<Sample> scan(ManagedLedger ledger, Range<Position> remaining, int target,
                                         String context) throws Exception {
        @Cleanup
        ManagedCursor cursor = ledger.newNonDurableCursor(ledger.getPreviousPosition(remaining.lowerEndpoint()));
        Position previous = null;
        while (true) {
            List<Sample> read = readOne(cursor, remaining.upperEndpoint());
            if (read.isEmpty()) {
                return Optional.empty();
            }
            assertThat(read).as(context).hasSize(1);
            Sample sample = read.getFirst();
            assertThat(remaining.contains(sample.position())).as(context).isTrue();
            if (previous != null) {
                assertThat(sample.position()).as(context).isGreaterThan(previous);
            }
            if (sample.value() >= target) {
                return Optional.of(sample);
            }
            previous = sample.position();
        }
    }

    private static List<Sample> readOne(ManagedCursor cursor, Position upper) throws Exception {
        List<Entry> entries = ManagedLedgerUtils.readEntries(cursor, 1, upper).get(5, TimeUnit.SECONDS);
        try {
            return entries.stream().map(SeekPositionPropertyTest::sample).toList();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    private static Sample sample(Entry entry) {
        return new Sample(PositionFactory.create(entry.getPosition()), entry.getData()[0]);
    }

    private enum Interruption { TRUNCATE, TRUNCATE_AND_FAIL, CANCEL, TIMEOUT, CANCEL_DEPENDENT }

    @Test(dataProvider = "recoveryLayouts", timeOut = 60000)
    public void restartAfterInterruptedSearch(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(0);
        config.setManagedLedgerMaxReadsInFlightSize(10_000);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl storage = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        var limiter = ((RangeEntryCacheManagerImpl) storage.getEntryCacheManager()).getInflightReadsLimiter();
        long permits = limiter.getRemainingBytes();
        for (Interruption action : Interruption.values()) {
            @Cleanup
            ManagedLedger ledger = storage.open("seek-" + seed + "-" + action, recoveryConfig(capacity));
            List<Sample> entries = new ArrayList<>();
            appendSamples(ledger, entries, capacity + random.nextInt(1, capacity - 2));
            Position lower = entries.get(random.nextInt(capacity - 2)).position();
            Position tail = entries.getLast().position();
            Range<Position> request = random.nextBoolean() ? Range.greaterThan(lower) : Range.openClosed(lower, tail);
            int target = entries.getLast().value() + 1;
            String context = "seed=" + seed + ", action=" + action + ", request=" + request;
            List<Sample> candidates = entries.stream().filter(s -> request.contains(s.position())).toList();
            SeekResult expected = linearScan(entries, candidates, target);

            // Pause a read on the retained ledger after classifying an entry in the removable prefix.
            var pending = new CompletableFuture<Position>();
            var release = new CompletableFuture<Void>();
            var error = new NonRecoverableLedgerException("read interrupted by trim");
            bkc.setReadHandleInterceptor((id, first, last, data) -> {
                if (id != tail.getLedgerId() || !pending.complete(PositionFactory.create(id, first))) {
                    return CompletableFuture.completedFuture(data);
                }
                if (action == Interruption.TRUNCATE_AND_FAIL) {
                    data.close();
                    return release.thenCompose(ignored -> CompletableFuture.failedFuture(error));
                }
                return release.thenApply(ignored -> data);
            });
            List<Sample> classified = new CopyOnWriteArrayList<>();
            Range<Position> restart = request;
            try {
                var search = ledger.asyncFindSeekPosition(request, entry -> {
                    Sample current = sample(entry);
                    classified.add(current);
                    return current.value() >= target;
                });
                Position probe = pending.get(5, TimeUnit.SECONDS);
                assertThat(limiter.getRemainingBytes()).as(context).isLessThan(permits);
                assertThat(classified).as(context).isNotEmpty();
                int evaluations = classified.size();
                switch (action) {
                    case TRUNCATE, TRUNCATE_AND_FAIL -> ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
                    case CANCEL -> assertThat(search.cancel(false)).as(context).isTrue();
                    case TIMEOUT -> failureOf(search.orTimeout(0, TimeUnit.SECONDS), TimeoutException.class, context);
                    case CANCEL_DEPENDENT -> assertThat(search.thenApply(SeekResult::seekPosition).cancel(false))
                            .as(context).isTrue();
                }
                // The old snapshot cannot include this match. Only a fresh, unbounded request can see it.
                appendSamples(ledger, entries, 2);
                release.complete(null);
                if (action == Interruption.CANCEL_DEPENDENT) {
                    assertThat(search.get(5, TimeUnit.SECONDS)).as(context).isEqualTo(expected);
                } else if (action == Interruption.TRUNCATE || action == Interruption.TRUNCATE_AND_FAIL) {
                    // Preserve absolute sample indexes through the append before removing the trimmed prefix.
                    entries.subList(0, capacity).clear();
                    var changed = failureOf(search, RangeChangedException.class, context);
                    restart = changed.getRange();
                    assertThat(restart).as(context).isEqualTo(request);
                    if (action == Interruption.TRUNCATE_AND_FAIL) {
                        List<Sample> remaining = remainingCandidates(candidates, classified, target);
                        assertFailure(changed.getCause(), Stage.READ, error, probe, remaining, context);
                    } else {
                        assertThat(changed.getCause()).as(context).isNull();
                    }
                }
                Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                        assertThat(limiter.getRemainingBytes()).as(context).isEqualTo(permits));
                if (action != Interruption.CANCEL_DEPENDENT) {
                    assertThat(classified).as(context).hasSize(evaluations);
                }
            } finally {
                bkc.setReadHandleInterceptor(null);
                release.complete(null);
            }
            SeekResult fresh = search(ledger, entries, restart, target, context);
            assertThat(fresh).as(context).isInstanceOf(request.hasUpperBound()
                    ? SeekResult.Exhausted.class : SeekResult.Matched.class);
        }
    }

    private static Range<Position> randomRange(Random random, List<Sample> entries) {
        Position a = endpoint(random, entries);
        Position b = endpoint(random, entries);
        Position lower = a.compareTo(b) <= 0 ? a : b;
        Position upper = a.compareTo(b) <= 0 ? b : a;
        return switch (random.nextInt(10)) {
            case 0 -> Range.all();
            case 1 -> Range.atLeast(a);
            case 2 -> Range.lessThan(a);
            case 3 -> Range.singleton(a);
            case 4 -> Range.closedOpen(a, a);
            case 5 -> Range.closed(lower, upper);
            case 6 -> Range.openClosed(lower, upper);
            case 7 -> lower.equals(upper) ? Range.greaterThan(a) : Range.open(lower, upper);
            default -> Range.closedOpen(lower, upper);
        };
    }

    private static Position endpoint(Random random, List<Sample> entries) {
        Position p = entries.get(random.nextInt(entries.size())).position();
        return switch (random.nextInt(8)) {
            case 0 -> PositionFactory.create(p.getLedgerId(), -1);
            case 1 -> PositionFactory.create(p.getLedgerId(), Long.MAX_VALUE);
            case 2 -> PositionFactory.create(entries.getFirst().position().getLedgerId() + 1, 0);
            default -> p;
        };
    }

    private static void checkSearch(ManagedLedger ledger, List<Sample> entries, Range<Position> range,
                                    int target, int failOn, String context) throws Exception {
        List<Sample> candidates = entries.stream().filter(s -> range.contains(s.position())).toList();
        SeekResult expected = linearScan(entries, candidates, target);
        List<Sample> probes = new ArrayList<>();
        var error = new IllegalArgumentException("Injected predicate failure");
        try {
            SeekResult result = ledger.asyncFindSeekPosition(range, entry -> {
                int value = entry.getData()[0];
                probes.add(new Sample(PositionFactory.create(entry.getPosition()), value));
                if (probes.size() == failOn) {
                    throw error;
                }
                return value >= target;
            }).get(5, TimeUnit.SECONDS);
            if (failOn > 0) {
                assertThat(probes.size()).as(context).isLessThan(failOn);
            }
            assertThat(result).as(context).isEqualTo(expected);
        } catch (ExecutionException e) {
            assertThat(e.getCause()).as(context).isInstanceOf(FindPositionException.class);
            var failure = (FindPositionException) e.getCause();
            assertThat(failure.getCause()).as(context).isSameAs(error);
            assertThat(failure.getStage()).as(context).isEqualTo(FindPositionException.Stage.EVALUATE);
            assertThat(probes).as(context).hasSize(failOn);
            assertThat(failure.getFailedAt()).as(context).isEqualTo(probes.getLast().position());

            List<Sample> remaining = remainingCandidates(candidates, probes.subList(0, probes.size() - 1), target);
            assertThat(failure.getRemaining()).as(context)
                    .isEqualTo(Range.closed(remaining.getFirst().position(), remaining.getLast().position()));
            SeekResult retry = ledger.asyncFindSeekPosition(failure.getRemaining(),
                            entry -> entry.getData()[0] >= target)
                    .get(5, TimeUnit.SECONDS);
            assertThat(retry).as(context).isEqualTo(linearScan(entries, remaining, target));
            assertThat(retry.seekPosition()).as(context).isEqualTo(expected.seekPosition());
        }
        assertThat(probes).as(context).doesNotHaveDuplicates().allMatch(candidates::contains);
    }

    // Only successful classifications can eliminate candidates. A true probe may itself be the answer.
    private static List<Sample> remainingCandidates(List<Sample> candidates, List<Sample> classified, int target) {
        int first = 0;
        int last = candidates.size() - 1;
        for (Sample probe : classified) {
            int index = candidates.indexOf(probe);
            if (probe.value() < target) {
                first = Math.max(first, index + 1);
            } else {
                last = Math.min(last, index);
            }
        }
        return candidates.subList(first, last + 1);
    }

    private static SeekResult linearScan(List<Sample> entries, List<Sample> candidates, int target) {
        if (candidates.isEmpty()) {
            return new SeekResult.Empty();
        }
        Position last = candidates.getLast().position();
        Range<Position> effective = Range.closed(candidates.getFirst().position(), last);
        for (Sample entry : candidates) {
            if (entry.value() >= target) {
                return new SeekResult.Matched(entry.position(), effective);
            }
        }
        int next = entries.indexOf(candidates.getLast()) + 1;
        Position resume = next == entries.size() ? last.getNext() : entries.get(next).position();
        return new SeekResult.Exhausted(resume, effective);
    }
}
