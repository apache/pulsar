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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixTest.ErroringMockLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixTest.MockLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixTest.OffloadCallbackPromise;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies that the log lines of a failed offload name the UUID of the offload attempt, which is the prefix
 * of the keys of the objects that the attempt leaves in the tiered storage.
 */
public class OffloadFailureLogTest extends MockedBookKeeperTestCase {

    private static final Pattern[] SLF4J_MESSAGES = {
            Pattern.compile("\\[(.*)\\] Preparing metadata to offload ledger (\\d+)(?: with uuid (\\S+))?"),
            Pattern.compile("\\[(.*)\\] Exception occurred for ledgerId (\\d+)(?: uuid (\\S+))? timestamp \\d+"
                    + " during offload", Pattern.DOTALL),
            Pattern.compile("\\[(.*)\\] Failed to update offloaded metadata for the ledgerId (\\d+)"
                    + "(?: uuid ([^,\\s]+))?, the offloaded data will not be cleaned up", Pattern.DOTALL),
            Pattern.compile("\\[(.*)\\] Failed to offload data for the ledgerId (\\d+)(?: uuid ([^,\\s]+))?,"
                    + " clean up the offloaded data", Pattern.DOTALL),
    };
    private static final String[] STRUCTURED_MESSAGES = {
            "Preparing metadata to offload ledger",
            "Exception occurred during offload",
            "Failed to update offloaded metadata, the offloaded data will not be cleaned up",
            "Failed to offload data, clean up the offloaded data",
    };

    private static class CapturingAppender extends AbstractAppender {
        private final List<Map<String, String>> contextData = new ArrayList<>();
        private final List<String> messages = new ArrayList<>();

        CapturingAppender() {
            super("offload-failure-log-capture", null, null, false, Property.EMPTY_ARRAY);
        }

        @Override
        public synchronized void append(LogEvent event) {
            // The event is a reusable mutable instance: snapshot the data
            Map<String, String> attrs = new HashMap<>();
            event.getContextData().forEach((k, v) -> attrs.put(k, String.valueOf(v)));
            contextData.add(attrs);
            messages.add(toStructured(event.getMessage().getFormattedMessage(), attrs));
        }

        // This branch logs these lines with positional slf4j messages instead of structured attributes:
        // read the attributes from the message and record it under the message master logs
        private static String toStructured(String formatted, Map<String, String> attrs) {
            for (int i = 0; i < SLF4J_MESSAGES.length; i++) {
                Matcher matcher = SLF4J_MESSAGES[i].matcher(formatted);
                if (matcher.matches()) {
                    attrs.put("name", matcher.group(1));
                    attrs.put("ledgerId", matcher.group(2));
                    if (matcher.group(3) != null) {
                        attrs.put("uuid", matcher.group(3));
                    }
                    return STRUCTURED_MESSAGES[i];
                }
            }
            return formatted;
        }

        synchronized Map<String, String> attrsForMessage(String message) {
            int i = messages.indexOf(message);
            return i < 0 ? null : contextData.get(i);
        }

        // The "Preparing metadata to offload ledger" attributes of the attempt that logged the given event
        synchronized Map<String, String> attemptStartOf(Map<String, String> event) {
            for (int i = 0; i < messages.size(); i++) {
                if (messages.get(i).equals("Preparing metadata to offload ledger")
                        && contextData.get(i).get("ledgerId").equals(event.get("ledgerId"))) {
                    return contextData.get(i);
                }
            }
            return null;
        }
    }

    private LoggerContext loggerContext;
    private CapturingAppender appender;

    @BeforeMethod
    public void startCapture() {
        loggerContext = (LoggerContext) LogManager.getContext(false);
        appender = new CapturingAppender();
        appender.start();
        loggerContext.getConfiguration().getRootLogger().addAppender(appender, Level.INFO, null);
        loggerContext.updateLoggers();
    }

    @AfterMethod(alwaysRun = true)
    public void stopCapture() {
        loggerContext.getConfiguration().getRootLogger().removeAppender(appender.getName());
        loggerContext.updateLoggers();
        appender.stop();
    }

    private void assertNamesTheAttemptUuid(String message) {
        Map<String, String> failed = appender.attrsForMessage(message);
        assertNotNull(failed, "Expected the line to be logged: " + message);
        Map<String, String> started = appender.attemptStartOf(failed);
        assertNotNull(started, "Expected the start of the offload to be logged");
        assertNotNull(started.get("uuid"));
        assertEquals(failed.get("uuid"), started.get("uuid"),
                "The line must name the UUID of the attempt that left objects in the storage: " + message);
    }

    private ManagedLedgerConfig offloadConfig(MockLedgerOffloader offloader, int retentionMinutes) {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(retentionMinutes, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        return config;
    }

    @Test
    public void testOffloadFailureLogCarriesTheOffloadUuid() throws Exception {
        CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_failure_log",
                offloadConfig(new ErroringMockLedgerOffloader(errorLedgers), 10));
        for (int i = 0; i < 15; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        LedgerInfo first = ledger.getLedgersInfoAsList().get(0);
        errorLedgers.complete(Set.of(first.getLedgerId()));

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException expected) {
            // the offload of the first ledger fails on purpose
        }

        assertNamesTheAttemptUuid("Exception occurred during offload");
    }

    @Test
    public void testMetadataUpdateFailureLogCarriesTheOffloadUuid() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_failure_log_zk",
                offloadConfig(offloader, 10));
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        // A failure of the offload completion is retried with a backoff of up to an hour, except for a BadVersion,
        // which is final. Fail the PUT that completes the offload with one, so that the failure is logged at once.
        offloader.inject = () -> metadataStore.failConditional(
                new MetadataStoreException.BadVersionException("mock completion error"),
                (op, path) -> op == FaultInjectionMetadataStore.OperationType.PUT);

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException expected) {
            // the completion of the offload fails on purpose
        }

        assertNamesTheAttemptUuid("Failed to update offloaded metadata, the offloaded data will not be cleaned up");
    }

    @Test
    public void testOffloadConflictLogCarriesTheOffloadUuid() throws Exception {
        CountDownLatch offloadStarted = new CountDownLatch(1);
        CompletableFuture<Void> blocker = new CompletableFuture<>();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
            @Override
            public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
                offloadStarted.countDown();
                return blocker.thenCompose(f -> super.offload(ledger, uuid, extraMetadata));
            }
        };
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_failure_log_conflict",
                offloadConfig(offloader, 0));
        ManagedCursor cursor = ledger.openCursor("foobar");
        for (int i = 0; i < 21; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        Position startOfSecondLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(1).getLedgerId(), 0);
        Position startOfThirdLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(2).getLedgerId(), 0);

        OffloadCallbackPromise cbPromise = new OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(startOfThirdLedger, cbPromise, null);
        offloadStarted.await();
        // trim the first ledger while its offload is blocked, so completing the offload metadata conflicts
        cursor.markDelete(startOfSecondLedger, new HashMap<>());
        Awaitility.await().until(() -> ledger.getLedgersInfoAsList().size() == 2);
        blocker.complete(null);
        cbPromise.get();

        assertNamesTheAttemptUuid("Failed to offload data, clean up the offloaded data");
    }
}
