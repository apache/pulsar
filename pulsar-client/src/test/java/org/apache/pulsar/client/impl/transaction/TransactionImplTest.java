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
package org.apache.pulsar.client.impl.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.Transaction.State;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.InvalidTxnStatusException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TransactionImplTest {

    @DataProvider
    public Object[][] terminalCoordinatorFailures() {
        return new Object[][] {
                {true, new InvalidTxnStatusException("Controlled terminal commit failure")},
                {true, new TransactionNotFoundException("Controlled missing transaction during commit")},
                {false, new InvalidTxnStatusException("Controlled terminal abort failure")},
                {false, new TransactionNotFoundException("Controlled missing transaction during abort")}
        };
    }

    @DataProvider
    public Object[][] duplicateCommitFailureOrders() {
        return new Object[][] {
                {new TransactionNotFoundException("Controlled duplicate commit failure"), true},
                {new TransactionNotFoundException("Controlled duplicate commit failure"), false},
                {new InvalidTxnStatusException("Controlled duplicate commit failure"), true},
                {new InvalidTxnStatusException("Controlled duplicate commit failure"), false}
        };
    }

    @DataProvider
    public Object[][] callerCompletionModes() {
        return new Object[][] {{"cancel"}, {"timeout"}, {"complete"}, {"completeExceptionally"}};
    }

    @DataProvider
    public Object[][] terminationOperations() {
        return new Object[][] {{true}, {false}};
    }

    @DataProvider
    public Object[][] synchronousCoordinatorFailures() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(timeOut = 30000)
    public void testCommitActionsWaitForSuccessAndCompleteBeforeCommitFuture() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(() -> {
            assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
            actions.incrementAndGet();
        });
        CompletableFuture<Void> commit = fixture.transaction.commit();
        AtomicInteger actionsObservedAtCommitCompletion = new AtomicInteger(-1);
        commit.thenRun(() -> actionsObservedAtCommitCompletion.set(actions.get()));

        assertThat(commit).isNotDone();
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTING);
        assertThat(actions).hasValue(0);
        fixture.commitResponse.complete(null);

        commit.get(1, TimeUnit.SECONDS);
        assertThat(actions).hasValue(1);
        assertThat(actionsObservedAtCommitCompletion).hasValue(1);
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        assertThat(actions).as("late actions observe the already committed transaction").hasValue(2);
    }

    @Test(timeOut = 30000)
    public void testWrappedAckInstallsCommitActionBeforeCommitRequest() throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> ackReceipt = new CompletableFuture<>();
        AtomicInteger actions = new AtomicInteger();
        CompletableFuture<Void> ack = ackReceipt.thenRun(() ->
                fixture.transaction.registerCommitAction(actions::incrementAndGet));
        fixture.transaction.registerAckOp(ack);

        CompletableFuture<Void> commit = fixture.transaction.commit();
        CompletableFuture<Void> anotherCommit = fixture.transaction.commit();
        verify(fixture.coordinator, never()).commitAsync(any());
        assertThat(commit).isNotDone();
        assertThat(anotherCommit).isNotDone();
        ackReceipt.complete(null);
        verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
        assertThat(actions).hasValue(0);

        fixture.commitResponse.complete(null);
        commit.get(1, TimeUnit.SECONDS);
        anotherCommit.get(1, TimeUnit.SECONDS);
        verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
        assertThat(actions).as("commit cannot overtake ACK completion callback registration").hasValue(1);
    }

    @Test(dataProvider = "duplicateCommitFailureOrders", timeOut = 30000)
    public void testOverlappingCommitsCannotDiscardCleanupWithADuplicateResponse(
            TransactionCoordinatorClientException failure, boolean failureBeforeSuccess) throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> duplicateResponse = new CompletableFuture<>();
        when(fixture.coordinator.commitAsync(fixture.transaction.getTxnID()))
                .thenReturn(fixture.commitResponse, duplicateResponse);
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);

        CompletableFuture<Void> firstCommit = fixture.transaction.commit();
        CompletableFuture<Void> secondCommit = fixture.transaction.commit();
        if (failureBeforeSuccess) {
            duplicateResponse.completeExceptionally(failure);
            assertThat(secondCommit).as("both callers await the same outstanding request").isNotDone();
            fixture.commitResponse.complete(null);
        } else {
            fixture.commitResponse.complete(null);
            duplicateResponse.completeExceptionally(failure);
        }

        firstCommit.get(1, TimeUnit.SECONDS);
        secondCommit.get(1, TimeUnit.SECONDS);
        verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
        assertThat(actions).as("an overlapping caller cannot discard successful commit cleanup").hasValue(1);
    }

    @Test(dataProvider = "callerCompletionModes", timeOut = 30000)
    public void testCompletingOneCallerDoesNotCompleteTheSharedCommit(String completionMode) throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> firstCommit = fixture.transaction.commit();
        CompletableFuture<Void> secondCommit = fixture.transaction.commit();
        assertThat(firstCommit).isNotSameAs(secondCommit);

        switch (completionMode) {
            case "cancel" -> assertThat(firstCommit.cancel(false)).isTrue();
            case "timeout" -> {
                firstCommit.orTimeout(0, TimeUnit.MILLISECONDS);
                assertThatThrownBy(() -> firstCommit.get(1, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TimeoutException.class);
            }
            case "complete" -> assertThat(firstCommit.complete(null)).isTrue();
            case "completeExceptionally" -> assertThat(firstCommit.completeExceptionally(
                    new IllegalStateException("Controlled caller completion"))).isTrue();
            default -> throw new AssertionError("Unknown completion mode: " + completionMode);
        }

        CompletableFuture<Void> thirdCommit = fixture.transaction.commit();
        assertThat(secondCommit).isNotDone();
        assertThat(thirdCommit).isNotDone();
        verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
        assertThat(actions).hasValue(0);
        fixture.commitResponse.complete(null);

        secondCommit.get(1, TimeUnit.SECONDS);
        thirdCommit.get(1, TimeUnit.SECONDS);
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
        assertThat(actions).hasValue(1);
    }

    @Test(timeOut = 30000)
    public void testRetryableCommitFailurePreservesActionsUntilSuccessfulRetry() throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> retryResponse = new CompletableFuture<>();
        when(fixture.coordinator.commitAsync(fixture.transaction.getTxnID()))
                .thenReturn(fixture.commitResponse, retryResponse);
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> firstCommit = fixture.transaction.commit();
        IllegalStateException failure = new IllegalStateException("Controlled unknown commit outcome");
        fixture.commitResponse.completeExceptionally(failure);

        assertThatThrownBy(() -> firstCommit.get(1, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTING);
        assertThat(actions).hasValue(0);
        CompletableFuture<Void> retry = fixture.transaction.commit();
        assertThat(retry).isNotDone();
        assertThat(actions).hasValue(0);
        retryResponse.complete(null);

        retry.get(1, TimeUnit.SECONDS);
        assertThat(actions).hasValue(1);
        assertThatThrownBy(() -> fixture.transaction.commit().get(1, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidTxnStatusException.class);
        assertThat(actions).as("retrying an already committed transaction cannot repeat cleanup").hasValue(1);
        verify(fixture.coordinator, times(2)).commitAsync(fixture.transaction.getTxnID());
    }

    @Test(timeOut = 30000)
    public void testRetryFromFailedCommitCompletionStartsANewAttempt() throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> retryResponse = new CompletableFuture<>();
        when(fixture.coordinator.commitAsync(fixture.transaction.getTxnID()))
                .thenReturn(fixture.commitResponse, retryResponse);
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        IllegalStateException failure = new IllegalStateException("Controlled retryable commit failure");
        CompletableFuture<Void> firstCommit = fixture.transaction.commit();
        CompletableFuture<Void> retry = firstCommit.handle((ignored, error) -> {
            assertThat(error).isNotNull();
            return fixture.transaction.commit();
        }).thenCompose(future -> future);

        fixture.commitResponse.completeExceptionally(failure);
        assertThatThrownBy(() -> firstCommit.get(1, TimeUnit.SECONDS)).hasCause(failure);
        verify(fixture.coordinator, times(2)).commitAsync(fixture.transaction.getTxnID());
        assertThat(retry).isNotDone();
        retryResponse.complete(null);

        retry.get(1, TimeUnit.SECONDS);
        assertThat(actions).hasValue(1);
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
    }

    @Test(dataProvider = "synchronousCoordinatorFailures", timeOut = 30000)
    public void testSynchronousCoordinatorFailureCompletesAttemptAndAllowsRetry(
            boolean commit, boolean waitingForAck) throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        if (waitingForAck) {
            fixture.transaction.registerAckOp(ack);
        }
        IllegalStateException failure = new IllegalStateException("Controlled synchronous coordinator failure");
        if (commit) {
            when(fixture.coordinator.commitAsync(fixture.transaction.getTxnID()))
                    .thenThrow(failure).thenReturn(fixture.commitResponse);
        } else {
            when(fixture.coordinator.abortAsync(fixture.transaction.getTxnID()))
                    .thenThrow(failure).thenReturn(fixture.abortResponse);
        }
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> operation = commit ? fixture.transaction.commit() : fixture.transaction.abort();
        ack.complete(null);

        assertThatThrownBy(() -> operation.get(1, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(fixture.transaction.getState()).isEqualTo(commit ? State.COMMITTING : State.ABORTING);
        CompletableFuture<Void> retry = commit ? fixture.transaction.commit() : fixture.transaction.abort();
        (commit ? fixture.commitResponse : fixture.abortResponse).complete(null);

        retry.get(1, TimeUnit.SECONDS);
        assertThat(actions).hasValue(commit ? 1 : 0);
        assertThat(fixture.transaction.getState()).isEqualTo(commit ? State.COMMITTED : State.ABORTED);
    }

    @Test(dataProvider = "terminationOperations", timeOut = 30000)
    public void testAdmittedTerminationRejectsOppositeOperationAndTimeout(boolean commit) throws Exception {
        Fixture fixture = new Fixture();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        fixture.transaction.registerAckOp(ack);
        CompletableFuture<Void> operation = commit ? fixture.transaction.commit() : fixture.transaction.abort();
        CompletableFuture<Void> opposite = commit ? fixture.transaction.abort() : fixture.transaction.commit();
        fixture.transaction.run(fixture.timeout);

        assertThatThrownBy(() -> opposite.get(1, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidTxnStatusException.class);
        assertThat(fixture.transaction.getState()).isEqualTo(commit ? State.COMMITTING : State.ABORTING);
        ack.complete(null);
        if (commit) {
            verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
            verify(fixture.coordinator, never()).abortAsync(any());
            fixture.commitResponse.complete(null);
        } else {
            verify(fixture.coordinator).abortAsync(fixture.transaction.getTxnID());
            verify(fixture.coordinator, never()).commitAsync(any());
            fixture.abortResponse.complete(null);
        }
        operation.get(1, TimeUnit.SECONDS);
    }

    @Test(timeOut = 30000)
    public void testAbortDiscardsCommitActions() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> abort = fixture.transaction.abort();
        assertThat(actions).hasValue(0);
        assertThat(abort).isNotDone();
        fixture.abortResponse.complete(null);

        abort.get(1, TimeUnit.SECONDS);
        assertThat(fixture.transaction.getState()).isEqualTo(State.ABORTED);
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        assertThat(actions).as("neither existing nor late actions run after abort").hasValue(0);
        verify(fixture.coordinator, never()).commitAsync(any());
    }

    @Test(timeOut = 30000)
    public void testFailedAckAbortsWithoutRunningCommitActions() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> receipt = new CompletableFuture<>();
        fixture.transaction.registerAckOp(receipt.thenRun(() ->
                fixture.transaction.registerCommitAction(actions::incrementAndGet)));
        CompletableFuture<Void> commit = fixture.transaction.commit();
        CompletableFuture<Void> anotherCommit = fixture.transaction.commit();
        receipt.completeExceptionally(new IllegalStateException("Controlled ACK receipt failure"));

        verify(fixture.coordinator, never()).commitAsync(any());
        verify(fixture.coordinator).abortAsync(fixture.transaction.getTxnID());
        assertThat(commit).isNotDone();
        assertThat(anotherCommit).isNotDone();
        fixture.abortResponse.complete(null);

        assertThatThrownBy(() -> commit.get(1, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);
        assertThatThrownBy(() -> anotherCommit.get(1, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);
        assertThat(fixture.transaction.getState()).isEqualTo(State.ABORTED);
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        assertThat(actions).hasValue(0);
    }

    @Test(dataProvider = "terminalCoordinatorFailures", timeOut = 30000)
    public void testTerminalFailureDiscardsCommitActions(boolean commit,
                                                        TransactionCoordinatorClientException failure) {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> operation = commit ? fixture.transaction.commit() : fixture.transaction.abort();
        CompletableFuture<Void> response = commit ? fixture.commitResponse : fixture.abortResponse;
        response.completeExceptionally(failure);

        assertThatThrownBy(() -> operation.get(1, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(fixture.transaction.getState()).isEqualTo(State.ERROR);
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        assertThat(actions).as("terminal failures never imply a confirmed commit").hasValue(0);
    }

    @Test(timeOut = 30000)
    public void testTimeoutDiscardsExistingAndLateCommitActions() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        fixture.transaction.run(fixture.timeout);

        assertThat(fixture.transaction.getState()).isEqualTo(State.TIME_OUT);
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        assertThatThrownBy(() -> fixture.transaction.commit().get(1, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidTxnStatusException.class);
        assertThat(actions).hasValue(0);
        verify(fixture.coordinator, never()).commitAsync(any());
    }

    @Test(timeOut = 30000)
    public void testLateTimeoutDoesNotDiscardActionsWhileCommitting() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> commit = fixture.transaction.commit();
        fixture.transaction.run(fixture.timeout);

        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTING);
        assertThat(actions).hasValue(0);
        fixture.commitResponse.complete(null);
        commit.get(1, TimeUnit.SECONDS);
        assertThat(actions).hasValue(1);
    }

    @Test(timeOut = 30000)
    public void testCommitActionFailureDoesNotChangeCommitResultOrSkipOtherActions() throws Exception {
        Fixture fixture = new Fixture();
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        fixture.transaction.registerCommitAction(() -> {
            throw new IllegalStateException("Controlled cleanup failure");
        });
        fixture.transaction.registerCommitAction(actions::incrementAndGet);
        CompletableFuture<Void> commit = fixture.transaction.commit();
        fixture.commitResponse.complete(null);

        commit.get(1, TimeUnit.SECONDS);
        assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
        assertThat(actions).as("one failing cleanup must not prevent other consumers from being cleaned up")
                .hasValue(2);
        assertThatCode(() -> fixture.transaction.registerCommitAction(() -> {
            throw new IllegalStateException("Controlled late cleanup failure");
        })).doesNotThrowAnyException();
    }

    @Test(timeOut = 30000)
    public void testConcurrentSuccessfulCommitsWaitForTheSameCleanup() throws Exception {
        Fixture fixture = new Fixture();
        CountDownLatch actionStarted = new CountDownLatch(1);
        CountDownLatch releaseAction = new CountDownLatch(1);
        AtomicInteger actions = new AtomicInteger();
        fixture.transaction.registerCommitAction(() -> {
            actionStarted.countDown();
            try {
                assertThat(releaseAction.await(5, TimeUnit.SECONDS)).as("cleanup is released by the test").isTrue();
                actions.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        });
        CompletableFuture<Void> firstCommit = fixture.transaction.commit();
        CompletableFuture<Void> secondCommit = fixture.transaction.commit();
        ExecutorService executor =
                Executors.newSingleThreadExecutor(new DefaultThreadFactory("txn-commit-cleanup-test"));
        try {
            CompletableFuture<Void> firstResponseCompletion =
                    CompletableFuture.runAsync(() -> fixture.commitResponse.complete(null), executor);
            CompletableFuture<Void> thirdCommit;
            try {
                assertThat(actionStarted.await(5, TimeUnit.SECONDS)).as("the first response starts cleanup").isTrue();
                assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
                thirdCommit = fixture.transaction.commit();
                assertThat(thirdCommit).as("a caller arriving during cleanup also waits").isNotDone();
                verify(fixture.coordinator).commitAsync(fixture.transaction.getTxnID());
                assertThat(firstCommit).as("the first commit waits for its running cleanup").isNotDone();
                assertThat(secondCommit).as("another successful commit must wait for the same running cleanup")
                        .isNotDone();
                assertThat(actions).hasValue(0);
            } finally {
                releaseAction.countDown();
            }

            firstResponseCompletion.get(5, TimeUnit.SECONDS);
            firstCommit.get(1, TimeUnit.SECONDS);
            secondCommit.get(1, TimeUnit.SECONDS);
            thirdCommit.get(1, TimeUnit.SECONDS);
            assertThat(actions).as("concurrent callers cannot repeat the cleanup").hasValue(1);
            assertThat(fixture.transaction.getState()).isEqualTo(State.COMMITTED);
        } finally {
            releaseAction.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test(timeOut = 30000)
    public void testAbortActionRunsOnlyOnNonCommitTermination() throws Exception {
        // Committed transaction must discard abort cleanup.
        Fixture commitFixture = new Fixture();
        AtomicInteger commitAbortActions = new AtomicInteger();
        commitFixture.transaction.registerAbortAction(commitAbortActions::incrementAndGet);
        CompletableFuture<Void> commit = commitFixture.transaction.commit();
        commitFixture.commitResponse.complete(null);
        commit.get(1, TimeUnit.SECONDS);
        assertThat(commitAbortActions).as("commit must not run abort cleanup").hasValue(0);

        // Aborted transaction runs abort cleanup before abort future completes; late registration runs immediately.
        Fixture abortFixture = new Fixture();
        AtomicInteger abortActions = new AtomicInteger();
        abortFixture.transaction.registerAbortAction(() -> {
            assertThat(abortFixture.transaction.getState()).isEqualTo(State.ABORTED);
            abortActions.incrementAndGet();
        });
        CompletableFuture<Void> abort = abortFixture.transaction.abort();
        AtomicInteger actionsObservedAtAbort = new AtomicInteger(-1);
        abort.thenRun(() -> actionsObservedAtAbort.set(abortActions.get()));
        assertThat(abortActions).hasValue(0);
        abortFixture.abortResponse.complete(null);
        abort.get(1, TimeUnit.SECONDS);
        assertThat(abortActions).as("abort runs abort cleanup").hasValue(1);
        assertThat(actionsObservedAtAbort).as("abort cleanup completes before abort future").hasValue(1);
        abortFixture.transaction.registerAbortAction(abortActions::incrementAndGet);
        assertThat(abortActions).as("late abort action observes already aborted state").hasValue(2);

        // Timed-out transaction runs abort cleanup.
        Fixture timeoutFixture = new Fixture();
        AtomicInteger timeoutActions = new AtomicInteger();
        timeoutFixture.transaction.registerAbortAction(timeoutActions::incrementAndGet);
        timeoutFixture.transaction.run(timeoutFixture.timeout);
        assertThat(timeoutActions).as("timeout runs abort cleanup").hasValue(1);
    }

    @Test(dataProvider = "terminalCoordinatorFailures", timeOut = 30000)
    public void testAbortActionRunsOnTerminalCoordinatorFailure(
            boolean commitOperation, TransactionCoordinatorClientException failure) {
        Fixture fixture = new Fixture();
        AtomicInteger abortActions = new AtomicInteger();
        fixture.transaction.registerAbortAction(abortActions::incrementAndGet);
        CompletableFuture<Void> op = commitOperation ? fixture.transaction.commit() : fixture.transaction.abort();
        if (commitOperation) {
            fixture.commitResponse.completeExceptionally(failure);
        } else {
            fixture.abortResponse.completeExceptionally(failure);
        }
        assertThatThrownBy(() -> op.get(1, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(fixture.transaction.getState()).isEqualTo(State.ERROR);
        assertThat(abortActions).as("terminal coordinator failure runs abort cleanup").hasValue(1);
    }

    @DataProvider
    public Object[][] pendingOperations() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean commit : new boolean[] {true, false}) {
            for (boolean sendEndsFirst : new boolean[] {true, false}) {
                cases.add(new Object[] {commit, sendEndsFirst, "success", "success"});
                for (String outcome : new String[] {"failure", "cancellation"}) {
                    cases.add(new Object[] {commit, sendEndsFirst, outcome, "success"});
                    cases.add(new Object[] {commit, sendEndsFirst, "success", outcome});
                }
            }
        }
        return cases.toArray(new Object[0][]);
    }

    @Test(timeOut = 30000, dataProvider = "pendingOperations")
    public void testTerminationWaitsForAllPendingOperations(boolean commit, boolean sendEndsFirst,
                                                            String firstOutcome, String lastOutcome) {
        Fixture fixture = new Fixture();
        fixture.commitResponse.complete(null);
        fixture.abortResponse.complete(null);
        CompletableFuture<MessageId> send = new CompletableFuture<>();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        fixture.transaction.registerSendOp(send);
        fixture.transaction.registerAckOp(ack);
        CompletableFuture<Void> termination = commit ? fixture.transaction.commit() : fixture.transaction.abort();

        end(sendEndsFirst ? send : ack, firstOutcome);
        verify(fixture.coordinator, never()).commitAsync(any());
        verify(fixture.coordinator, never()).abortAsync(any());
        assertThat(termination).isNotDone();

        end(sendEndsFirst ? ack : send, lastOutcome);
        boolean allSucceeded = firstOutcome.equals("success") && lastOutcome.equals("success");
        boolean committed = commit && allSucceeded;
        verify(fixture.coordinator, times(committed ? 1 : 0)).commitAsync(any());
        verify(fixture.coordinator, times(committed ? 0 : 1)).abortAsync(any());
        assertThat(fixture.transaction.getState()).isEqualTo(committed ? State.COMMITTED : State.ABORTED);
        if (commit && !allSucceeded) {
            assertThat(termination).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                    .havingCause().isInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);
        } else {
            assertThat(termination).isCompleted();
        }
    }

    private static void end(CompletableFuture<?> operation, String outcome) {
        switch (outcome) {
            case "failure" -> operation.completeExceptionally(new IllegalStateException("Controlled failure"));
            case "cancellation" -> operation.cancel(false);
            default -> operation.complete(null);
        }
    }

    /**
     * Two threads use the transaction at the same time, in each round with one operation that ends at once. Whether
     * their operations overlap is up to chance, so many rounds are needed to notice a future that is never completed.
     */
    @Test(timeOut = 60000)
    public void testAbortAfterConcurrentOperationsHaveEnded() throws Exception {
        int rounds = 1_000_000;
        Fixture fixture = new Fixture();
        fixture.abortResponse.complete(null);
        // The threads spin, so that their operations overlap often enough.
        AtomicInteger startedRound = new AtomicInteger();
        AtomicInteger ackedRound = new AtomicInteger();
        int unfinishedRounds = 0;
        ExecutorService executor = Executors.newSingleThreadExecutor(
                new DefaultThreadFactory("transaction-ack"));
        try {
            Future<?> acks = executor.submit(() -> {
                for (int round = 1; round <= rounds; round++) {
                    spinUntil(startedRound, round, null);
                    fixture.transaction.registerAckOp(CompletableFuture.completedFuture(null));
                    ackedRound.set(round);
                }
                return null;
            });
            for (int round = 1; round <= rounds; round++) {
                startedRound.set(round);
                fixture.transaction.registerSendOp(CompletableFuture.completedFuture(MessageId.earliest));
                spinUntil(ackedRound, round, acks);
                // A commit or an abort would now wait for this future.
                if (!fixture.transaction.getOpFuture().isDone()) {
                    unfinishedRounds++;
                }
            }
            acks.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(unfinishedRounds).isZero();
        assertThat(fixture.transaction.abort()).succeedsWithin(1, TimeUnit.SECONDS);
    }

    /** Fails if the other thread has failed, on interruption, and after 10 seconds. */
    private static void spinUntil(AtomicInteger currentRound, int round, Future<?> otherThread) throws Exception {
        long start = System.nanoTime();
        while (currentRound.get() < round) {
            if (otherThread != null && otherThread.isDone()) {
                otherThread.get();
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(10)) {
                throw new TimeoutException("Round " + round + " of the other thread");
            }
            Thread.onSpinWait();
        }
    }

    private static final class Fixture {
        private final TransactionCoordinatorClient coordinator = mock(TransactionCoordinatorClient.class);
        private final Timeout timeout = mock(Timeout.class);
        private final CompletableFuture<Void> commitResponse = new CompletableFuture<>();
        private final CompletableFuture<Void> abortResponse = new CompletableFuture<>();
        private final TransactionImpl transaction;

        private Fixture() {
            PulsarClientImpl client = mock(PulsarClientImpl.class);
            Timer timer = mock(Timer.class);
            when(client.getTimer()).thenReturn(timer);
            when(client.getTransactionCoordinatorClient()).thenReturn(coordinator);
            when(timer.newTimeout(any(), anyLong(), any())).thenReturn(timeout);
            transaction = new TransactionImpl(client, 30000, 1, 2);
            when(coordinator.commitAsync(transaction.getTxnID())).thenReturn(commitResponse);
            when(coordinator.abortAsync(transaction.getTxnID())).thenReturn(abortResponse);
        }
    }
}
