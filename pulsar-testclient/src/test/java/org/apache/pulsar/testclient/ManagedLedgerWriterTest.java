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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.withSettings;
import io.netty.buffer.ByteBuf;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.mockito.MockedConstruction;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * How the writer threads of {@code managed-ledger} share the message limit and the rate, and when they end
 * the run, against a mocked managed ledger whose writes complete at once.
 */
public class ManagedLedgerWriterTest {

    private final AtomicInteger writes = new AtomicInteger();
    private final AtomicLong openNanos = new AtomicLong();
    private final AtomicLong lastWriteNanos = new AtomicLong();

    @DataProvider
    public Object[][] messageLimits() {
        // Below the number of threads, and not a multiple of it.
        return new Object[][] {{5, 10}, {25, 10}};
    }

    @Test(dataProvider = "messageLimits", timeOut = 60000)
    public void writesTheConfiguredNumberOfMessages(int numMessages, int numThreads) throws Exception {
        runUntilExit(numMessages, numThreads, 10_000);

        assertThat(writes).as("messages written").hasValue(numMessages);
    }

    @Test(timeOut = 60000)
    public void keepsToARateBelowTheNumberOfThreads() throws Exception {
        runUntilExit(20, 10, 9);

        assertThat(writes).as("messages written").hasValue(20);
        // 20 messages take 2.2 s at 9 msg/s.
        assertThat(TimeUnit.NANOSECONDS.toMillis(lastWriteNanos.get() - openNanos.get()))
                .as("time from the open to the last write in ms").isGreaterThanOrEqualTo(2000);
    }

    @DataProvider
    public Object[][] runLimits() {
        // The threads, the message limit, the test duration in seconds, the expected messages and the longest
        // run time in ms, which includes the 5 to 10 s that the command leaves for writes in flight.
        return new Object[][] {{6, 6, 0, 6, 14_000}, {10, 0, 1, 0, 9_000}};
    }

    /**
     * At 1 msg/s in total, each thread writes one message every {@code numThreads} seconds. The run ends
     * while the threads wait for their next message, without another message.
     */
    @Test(dataProvider = "runLimits", timeOut = 60000)
    public void endsWhileTheThreadsWaitForTheirNextMessage(int numThreads, int numMessages, int testTime,
                                                           int expectedMessages, long maxMillis) throws Exception {
        long start = System.nanoTime();
        runUntilExit(numMessages, numThreads, 1, testTime);

        assertThat(writes).as("messages written").hasValue(expectedMessages);
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                .as("run time in ms").isLessThan(maxMillis);
    }

    private void runUntilExit(int numMessages, int numThreads, int msgRate) throws Exception {
        runUntilExit(numMessages, numThreads, msgRate, 0);
    }

    /** Runs the command until it exits, or for 20 s if it does not. */
    private void runUntilExit(int numMessages, int numThreads, int msgRate, int testTime) throws Exception {
        writes.set(0);
        ManagedLedger ledger = mock(ManagedLedger.class, withSettings().stubOnly());
        doAnswer(invocation -> {
            lastWriteNanos.set(System.nanoTime());
            writes.incrementAndGet();
            AddEntryCallback callback = invocation.getArgument(1);
            callback.addComplete(null, null, invocation.getArgument(2));
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());

        ManagedLedgerWriter writer = new ManagedLedgerWriter();
        writer.parse(new String[] {"--metadata-store", "memory:local"});
        writer.numMessages = numMessages;
        writer.numThreads = numThreads;
        writer.msgRate = msgRate;
        writer.testTime = testTime;

        FutureTask<Void> run = new FutureTask<>(() -> {
            // A construction mock only applies to the thread that creates it.
            try (MockedConstruction<ManagedLedgerFactoryImpl> factories = mockConstruction(
                    ManagedLedgerFactoryImpl.class, (factory, context) -> doAnswer(invocation -> {
                        openNanos.set(System.nanoTime());
                        OpenLedgerCallback callback = invocation.getArgument(2);
                        callback.openLedgerComplete(ledger, null);
                        return null;
                    }).when(factory).asyncOpen(any(), any(), any(), any(), any()))) {
                writer.run();
            } catch (InterruptedException e) {
                // Every writer thread that exits interrupts the run, which may already be shutting down.
            }
            return null;
        });
        Thread runThread = new Thread(run, "managed-ledger-writer-run");
        PerfClientUtils.setExitProcedure(code -> {
            runThread.interrupt();
            // The exit of the JVM would not return to the writer thread either.
            throw new IllegalStateException("Exited with code " + code);
        });
        runThread.start();
        runThread.join(TimeUnit.SECONDS.toMillis(20));
        runThread.interrupt();
        run.get();
    }
}
