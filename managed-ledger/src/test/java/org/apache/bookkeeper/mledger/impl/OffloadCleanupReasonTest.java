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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * Verifies that the cleanup of offloaded data after a failed completion of the offloaded metadata reports the
 * actual failure. Since the early return for {@code MetaStoreException} in {@code offloadNextLedger()}, that
 * cleanup only runs for other failures, in practice an {@code OffloadConflict} (for example because the ledger
 * was trimmed from the managed ledger while the offload was in flight), so the cleanup reason must not claim a
 * metadata store failure.
 */
public class OffloadCleanupReasonTest extends MockedBookKeeperTestCase {

    private static final Pattern CLEANUP_MESSAGE = Pattern.compile(
            "\\[(.*)\\] Cleanup offload for ledgerId (\\d+) uuid (\\S+) because of the reason (.*)\\.",
            Pattern.DOTALL);

    private static class CapturingAppender extends AbstractAppender {
        private final List<Map<String, String>> contextData = new ArrayList<>();
        private final List<String> messages = new ArrayList<>();

        CapturingAppender() {
            super("offload-cleanup-reason-capture", null, null, false, Property.EMPTY_ARRAY);
        }

        @Override
        public synchronized void append(LogEvent event) {
            // The event is a reusable mutable instance: snapshot the data
            Map<String, String> attrs = new HashMap<>();
            event.getContextData().forEach((k, v) -> attrs.put(k, String.valueOf(v)));
            String formatted = event.getMessage().getFormattedMessage();
            // This branch logs the cleanup with a positional slf4j message instead of structured attributes:
            // "[name] Cleanup offload for ledgerId X uuid U because of the reason R."
            Matcher matcher = CLEANUP_MESSAGE.matcher(formatted);
            if (matcher.matches()) {
                attrs.put("name", matcher.group(1));
                attrs.put("ledgerId", matcher.group(2));
                attrs.put("uuid", matcher.group(3));
                attrs.put("cleanupReason", matcher.group(4));
                formatted = "Cleanup offload";
            }
            contextData.add(attrs);
            messages.add(formatted);
        }

        synchronized Map<String, String> attrsForLedgerCleanup(String message, long ledgerId) {
            for (int i = 0; i < messages.size(); i++) {
                if (messages.get(i).equals(message)
                        && String.valueOf(ledgerId).equals(contextData.get(i).get("ledgerId"))) {
                    return contextData.get(i);
                }
            }
            return null;
        }
    }

    @Test(timeOut = 60000)
    public void testOffloadConflictCleanupReasonIsNotMetastoreFailure() throws Exception {
        LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
        CapturingAppender appender = new CapturingAppender();
        appender.start();
        loggerContext.getConfiguration().getRootLogger().addAppender(appender, Level.INFO, null);
        loggerContext.updateLoggers();

        AtomicReference<ManagedLedgerImpl> ledgerRef = new AtomicReference<>();
        // Remove the ledger from the managed ledger's in-memory ledger list while its offload is in flight, so
        // completing the offloaded metadata fails with an OffloadConflict ("Ledger ... no longer exists in
        // ManagedLedger, likely trimmed") instead of a MetaStoreException.
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader() {
            @Override
            public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
                CompletableFuture<Void> future = super.offload(ledger, uuid, extraMetadata);
                ManagedLedgerImpl managedLedger = ledgerRef.get();
                if (managedLedger != null) {
                    managedLedger.ledgers.remove(ledger.getId());
                }
                return future;
            }
        };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("offload_cleanup_reason_ledger", config);
        ledgerRef.set(ledger);
        try {
            for (int i = 0; i < 3; i++) {
                ledger.addEntry(new byte[] { 1 });
            }

            // The sealed ledger is offloaded; completing its metadata fails with the OffloadConflict described
            // above, so the offloaded data must be cleaned up with a reason describing that failure.
            long offloadedLedgerId = ledger.getLedgersInfoAsList().get(0).getLedgerId();
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(appender.attrsForLedgerCleanup("Cleanup offload", offloadedLedgerId)).isNotNull());

            Map<String, String> attrs = appender.attrsForLedgerCleanup("Cleanup offload", offloadedLedgerId);
            assertThat(attrs).isNotNull();
            assertThat(attrs.get("cleanupReason"))
                    .as("the cleanup of the offloaded data after a failed metadata completion must report the"
                            + " actual failure (an offload conflict), not a metadata store failure")
                    .contains("OffloadConflict")
                    .isNotEqualTo("Metastore failure");
        } finally {
            loggerContext.getConfiguration().getRootLogger().removeAppender(appender.getName());
            loggerContext.updateLoggers();
            appender.stop();
            ledger.close();
        }
    }
}
