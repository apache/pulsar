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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.testng.annotations.Test;

public class OffloadRetryCleanupLogTest extends MockedBookKeeperTestCase {

    private static final String FOUND_PREVIOUS_ATTEMPT = "Found previous offload attempt, cleaning up";

    private static class CapturingAppender extends AbstractAppender {
        private final List<Map<String, String>> foundPreviousAttemptAttrs = new ArrayList<>();

        CapturingAppender() {
            super("offload-retry-cleanup-log-capture", null, null, false, Property.EMPTY_ARRAY);
        }

        @Override
        public synchronized void append(LogEvent event) {
            if (!FOUND_PREVIOUS_ATTEMPT.equals(event.getMessage().getFormattedMessage())) {
                return;
            }
            // The event is a reusable mutable instance: snapshot the data
            Map<String, String> attrs = new HashMap<>();
            event.getContextData().forEach((k, v) -> attrs.put(k, String.valueOf(v)));
            foundPreviousAttemptAttrs.add(attrs);
        }

        synchronized List<Map<String, String>> foundPreviousAttemptAttrs() {
            return new ArrayList<>(foundPreviousAttemptAttrs);
        }
    }

    private static UUID uuidOf(OffloadContext offloadContext) {
        return new UUID(offloadContext.getUidMsb(), offloadContext.getUidLsb());
    }

    @Test
    public void testRetryLogsUuidOfPreviousAttempt() throws Exception {
        LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
        CapturingAppender appender = new CapturingAppender();
        appender.start();
        loggerContext.getConfiguration().getRootLogger().addAppender(appender, Level.INFO, null);
        loggerContext.updateLoggers();

        try {
            CompletableFuture<Set<Long>> failingLedgers = new CompletableFuture<>();
            OffloadPrefixTest.MockLedgerOffloader offloader =
                    new OffloadPrefixTest.ErroringMockLedgerOffloader(failingLedgers);
            ManagedLedgerConfig config = defaultConfig();
            config.setMaxEntriesPerLedger(10);
            config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
            config.setRetentionTime(10, TimeUnit.MINUTES);
            config.setRetentionSizeInMB(10);
            config.setLedgerOffloader(offloader);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_retry_cleanup_log", config);
            for (int i = 0; i < 15; i++) {
                ledger.addEntry(("entry-" + i).getBytes());
            }
            long ledgerId = ledger.getLedgersInfoAsList().get(0).getLedgerId();
            failingLedgers.complete(Set.of(ledgerId));

            assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                    .as("first offload attempt")
                    .isInstanceOf(ManagedLedgerException.class);
            UUID firstAttemptUuid = uuidOf(ledger.getLedgersInfoAsList().get(0).getOffloadContext());

            assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                    .as("second offload attempt")
                    .isInstanceOf(ManagedLedgerException.class);
            UUID secondAttemptUuid = uuidOf(ledger.getLedgersInfoAsList().get(0).getOffloadContext());

            assertThat(secondAttemptUuid).as("UUID of the second attempt").isNotEqualTo(firstAttemptUuid);
            assertThat(appender.foundPreviousAttemptAttrs())
                    .as("attributes of the \"%s\" log events", FOUND_PREVIOUS_ATTEMPT)
                    .singleElement()
                    .satisfies(attrs -> {
                        assertThat(attrs.get("ledgerId")).as("ledgerId").isEqualTo(String.valueOf(ledgerId));
                        assertThat(attrs.get("oldUuid")).as("oldUuid").isEqualTo(firstAttemptUuid.toString());
                        assertThat(attrs.get("uuid")).as("uuid").isEqualTo(secondAttemptUuid.toString());
                    });
        } finally {
            loggerContext.getConfiguration().getRootLogger().removeAppender(appender.getName());
            loggerContext.updateLoggers();
            appender.stop();
        }
    }
}
