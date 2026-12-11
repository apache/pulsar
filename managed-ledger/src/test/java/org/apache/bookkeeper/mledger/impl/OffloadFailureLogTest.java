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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixTest.ErroringMockLedgerOffloader;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.testng.annotations.Test;

/**
 * Verifies that the log lines of a failed offload name the UUID of the offload attempt, which is the prefix
 * of the keys of the objects that the attempt leaves in the tiered storage.
 */
public class OffloadFailureLogTest extends MockedBookKeeperTestCase {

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
            messages.add(event.getMessage().getFormattedMessage());
        }

        synchronized Map<String, String> attrsForMessage(String message) {
            int i = messages.indexOf(message);
            return i < 0 ? null : contextData.get(i);
        }
    }

    @Test
    public void testOffloadFailureLogCarriesTheOffloadUuid() throws Exception {
        LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
        CapturingAppender appender = new CapturingAppender();
        appender.start();
        loggerContext.getConfiguration().getRootLogger().addAppender(appender, Level.INFO, null);
        loggerContext.updateLoggers();

        try {
            CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();
            ManagedLedgerConfig config = defaultConfig();
            config.setMaxEntriesPerLedger(10);
            config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
            config.setRetentionTime(10, TimeUnit.MINUTES);
            config.setRetentionSizeInMB(10);
            config.setLedgerOffloader(new ErroringMockLedgerOffloader(errorLedgers));
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_failure_log", config);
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

            Map<String, String> started = appender.attrsForMessage("Preparing metadata to offload ledger");
            assertNotNull(started, "Expected the start of the offload to be logged");
            Map<String, String> failed = appender.attrsForMessage("Exception occurred during offload");
            assertNotNull(failed, "Expected the offload failure to be logged");
            assertNotNull(started.get("uuid"));
            assertEquals(failed.get("uuid"), started.get("uuid"),
                    "The failure must name the UUID of the attempt that left objects in the storage");
        } finally {
            loggerContext.getConfiguration().getRootLogger().removeAppender(appender.getName());
            loggerContext.updateLoggers();
            appender.stop();
        }
    }
}
