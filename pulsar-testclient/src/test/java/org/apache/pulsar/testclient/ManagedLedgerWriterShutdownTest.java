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
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import io.netty.buffer.ByteBuf;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerWriterShutdownTest {
    @DataProvider
    public Object[][] limits() {
        return new Object[][]{{"-m", "2", false}, {"-time", "1", false}, {"-m", "2", true}};
    }

    @Test(timeOut = 90000)
    public void writePermitWaitTimesOut() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doAnswer(invocation -> null).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());

        try (var factories = mockConstruction(ManagedLedgerFactoryImpl.class, (factory, context) -> {
            doAnswer(invocation -> {
                invocation.<OpenLedgerCallback>getArgument(2).openLedgerComplete(ledger, null);
                return null;
            }).when(factory).asyncOpen(any(), any(), any(), any(), any());
        }); TestLogAppender appender = TestLogAppender.create(ManagedLedgerWriter.class)) {
            ManagedLedgerWriter writer = new ManagedLedgerWriter();
            writer.parse(new String[]{"-md", "memory:local", "--threads", "2", "-r", "20",
                    "-m", "4", "-o", "1"});
            Throwable thrown = expectThrows(IllegalStateException.class, writer::run);
            assertTrue(thrown.getCause() instanceof TimeoutException);
            verify(factories.constructed().get(0)).shutdown();

            // No write completes before the timeout. Both interval and final reports must print the zero values.
            var messages = appender.getEvents().stream()
                    .filter(event -> event.getLoggerName().equals(ManagedLedgerWriter.class.getName()))
                    .map(event -> event.getMessage().getFormattedMessage().replaceAll("\\s+", " "))
                    .toList();
            String latency = ("Latency: mean: %1$.3f ms - med: %1$.3f - 95pct: %1$.3f - 99pct: %1$.3f"
                    + " - 99.9pct: %1$.3f - 99.99pct: %1$.3f").formatted(0.0);
            assertThat(messages).contains(
                    "Throughput produced: %d msg --- %.1f msg/s --- %.1f Mbit/s --- ".formatted(0, 0.0, 0.0)
                            + latency + " - Max: %.3f".formatted(0.0),
                    "Aggregated throughput stats --- %d records sent --- %.3f msg/s --- %.3f Mbit/s"
                            .formatted(0, 0.0, 0.0),
                    "Aggregated latency stats --- " + latency + " - 99.999pct: %.3f - Max: %.3f".formatted(0.0, 0.0));
        }
    }

    @Test(dataProvider = "limits", timeOut = 15000)
    public void waitForBothWriters(String limit, String value, boolean fail) throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        ManagedLedgerException error = new ManagedLedgerException("Write failed");
        CompletableFuture<Void> secondWrite = new CompletableFuture<>();
        AtomicInteger submitted = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        doAnswer(invocation -> {
            AddEntryCallback callback = invocation.getArgument(1);
            Object ctx = invocation.getArgument(2);
            if (submitted.incrementAndGet() == 1) {
                // Keep one writer's last entry outstanding after the other writer finishes.
                secondWrite.thenRunAsync(() -> {
                    completed.incrementAndGet();
                    if (fail) {
                        callback.addFailed(error, ctx);
                    } else {
                        callback.addComplete(null, null, ctx);
                    }
                }, CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));
            } else {
                completed.incrementAndGet();
                callback.addComplete(null, null, ctx);
                secondWrite.complete(null);
            }
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());

        try (var factories = mockConstruction(ManagedLedgerFactoryImpl.class, (factory, context) -> {
            doAnswer(invocation -> {
                invocation.<OpenLedgerCallback>getArgument(2).openLedgerComplete(ledger, null);
                return null;
            }).when(factory).asyncOpen(any(), any(), any(), any(), any());
            doAnswer(invocation -> {
                assertTrue(submitted.get() >= 2);
                assertEquals(completed.get(), submitted.get());
                return null;
            }).when(factory).shutdown();
        })) {
            ManagedLedgerWriter writer = new ManagedLedgerWriter();
            writer.parse(new String[]{"-md", "memory:local", "--threads", "2", "-r", "2", limit, value});
            if (fail) {
                assertSame(expectThrows(IllegalStateException.class, writer::run).getCause(), error);
            } else {
                writer.run();
            }
            verify(factories.constructed().get(0)).shutdown();
        }
    }
}
