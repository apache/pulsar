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
package org.apache.bookkeeper.mledger.offload;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.proto.MLDataFormats;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class OffloadUtilsTest {

    private OrderedScheduler scheduler;

    @AfterMethod
    void tearDown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    @Test
    void testOffloadMetadataShouldClearBeforeSet() {
        MLDataFormats.ManagedLedgerInfo.LedgerInfo.Builder builder =
                MLDataFormats.ManagedLedgerInfo.LedgerInfo.newBuilder();
        builder.setLedgerId(1L);

        Map<String, String> map = new HashMap<>();
        map.put("key1", "value1");
        map.put("key2", "value2");

        //only one copy of the offload metadata information is stored in metadata store,
        // and the original properties need to be cleared during offload
        OffloadUtils.setOffloadDriverMetadata(builder, "offload", map);

        OffloadUtils.setOffloadDriverMetadata(builder, "offload", map);

        MLDataFormats.OffloadDriverMetadata offloadDriverMetadata =
                builder.build().getOffloadContext().getDriverMetadata();
        Assert.assertEquals(offloadDriverMetadata.getPropertiesList().size(), 2);

        Assert.assertEquals(offloadDriverMetadata.getProperties(0).getKey(), "key1");
        Assert.assertEquals(offloadDriverMetadata.getProperties(1).getKey(), "key2");
        Assert.assertEquals(offloadDriverMetadata.getProperties(0).getValue(), "value1");
        Assert.assertEquals(offloadDriverMetadata.getProperties(1).getValue(), "value2");
    }

    /**
     * The jcloud and file-system offloaders return {@code promise.whenComplete(...)} from
     * {@code deleteOffloaded()} to record their stats, so a failed deletion reaches the retry
     * predicate as a {@code CompletionException} wrapping the cause. The retry wrapper of
     * {@code OffloadUtils.cleanupOffloaded()} must still retry the deletion.
     */
    @Test
    void testCleanupOffloadedRetriesWhenDeleteOffloadedFailsWithCompletionException() {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), anyMap())).thenAnswer(invocation ->
                CompletableFuture.<Void>failedFuture(new IOException("delete failed"))
                        .whenComplete((v, t) -> { }));

        ManagedLedgerConfig mlConfig = new ManagedLedgerConfig();
        mlConfig.setLedgerOffloader(offloader);
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("cleanup-retry").build();

        OffloadUtils.cleanupOffloaded(3L, uuid, mlConfig, new HashMap<>(), "Deletion",
                "my_test_ledger", scheduler);

        // the first attempt fails with a CompletionException wrapping an IOException;
        // the deletion must be retried at least once more within the backoff window
        verify(offloader, timeout(5_000).atLeast(2))
                .deleteOffloaded(eq(3L), eq(uuid), anyMap());
    }

    /**
     * Control for {@link #testCleanupOffloadedRetriesWhenDeleteOffloadedFailsWithCompletionException()}:
     * when the deletion fails with an unwrapped {@code IOException}, the retry wrapper of
     * {@code OffloadUtils.cleanupOffloaded()} retries it.
     */
    @Test
    void testCleanupOffloadedRetriesWhenDeleteOffloadedFailsWithIOException() {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), anyMap())).thenAnswer(invocation ->
                CompletableFuture.<Void>failedFuture(new IOException("delete failed")));

        ManagedLedgerConfig mlConfig = new ManagedLedgerConfig();
        mlConfig.setLedgerOffloader(offloader);
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("cleanup-retry").build();

        OffloadUtils.cleanupOffloaded(3L, uuid, mlConfig, new HashMap<>(), "Deletion",
                "my_test_ledger", scheduler);

        verify(offloader, timeout(5_000).atLeast(2))
                .deleteOffloaded(eq(3L), eq(uuid), anyMap());
    }

    /**
     * The jcloud offloader reports a failed deletion of the blob store as a {@code RuntimeException}
     * (for example jclouds' {@code HttpResponseException}), wrapped in a {@code CompletionException} by its
     * {@code whenComplete} stage. The retry wrapper of {@code OffloadUtils.cleanupOffloaded()} must retry it.
     */
    @Test
    void testCleanupOffloadedRetriesWhenDeleteOffloadedFailsWithRuntimeException() {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), anyMap())).thenAnswer(invocation ->
                CompletableFuture.<Void>failedFuture(new RuntimeException("delete failed"))
                        .whenComplete((v, t) -> { }));

        ManagedLedgerConfig mlConfig = new ManagedLedgerConfig();
        mlConfig.setLedgerOffloader(offloader);
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("cleanup-retry").build();

        OffloadUtils.cleanupOffloaded(3L, uuid, mlConfig, new HashMap<>(), "Deletion",
                "my_test_ledger", scheduler);

        verify(offloader, timeout(5_000).atLeast(2))
                .deleteOffloaded(eq(3L), eq(uuid), anyMap());
    }

    /**
     * An offloader that does not support deletion fails with an {@code UnsupportedOperationException},
     * which a retry cannot fix, so {@code OffloadUtils.cleanupOffloaded()} fails after the first attempt.
     */
    @Test
    void testCleanupOffloadedDoesNotRetryUnsupportedOperation() throws Exception {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), anyMap())).thenAnswer(invocation ->
                CompletableFuture.<Void>failedFuture(new UnsupportedOperationException())
                        .whenComplete((v, t) -> { }));

        ManagedLedgerConfig mlConfig = new ManagedLedgerConfig();
        mlConfig.setLedgerOffloader(offloader);
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("cleanup-retry").build();

        CompletableFuture<Void> future = OffloadUtils.cleanupOffloaded(3L, uuid, mlConfig, new HashMap<>(),
                "Deletion", "my_test_ledger", scheduler);

        Throwable failure = future.handle((v, t) -> t).get(5, TimeUnit.SECONDS);
        Assert.assertTrue(FutureUtil.unwrapCompletionException(failure) instanceof UnsupportedOperationException,
                "unexpected failure " + failure);
        verify(offloader, times(1)).deleteOffloaded(eq(3L), eq(uuid), anyMap());
    }

    /**
     * {@code NullLedgerOffloader} returns a failed future with an {@code UnsupportedOperationException} without
     * a {@code whenComplete} stage, so the retry predicate sees the exception unwrapped. It must not be retried
     * either.
     */
    @Test
    void testCleanupOffloadedDoesNotRetryUnwrappedUnsupportedOperation() throws Exception {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), anyMap())).thenAnswer(invocation ->
                FutureUtil.failedFuture(new UnsupportedOperationException()));

        ManagedLedgerConfig mlConfig = new ManagedLedgerConfig();
        mlConfig.setLedgerOffloader(offloader);
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("cleanup-retry").build();

        CompletableFuture<Void> future = OffloadUtils.cleanupOffloaded(3L, uuid, mlConfig, new HashMap<>(),
                "Deletion", "my_test_ledger", scheduler);

        Throwable failure = future.handle((v, t) -> t).get(5, TimeUnit.SECONDS);
        Assert.assertTrue(FutureUtil.unwrapCompletionException(failure) instanceof UnsupportedOperationException,
                "unexpected failure " + failure);
        verify(offloader, times(1)).deleteOffloaded(eq(3L), eq(uuid), anyMap());
    }

    /**
     * The cleanup deletes the objects one offload attempt stored under its UUID. When the deletion
     * still fails, the warning that reports the objects left behind must name that UUID, as the
     * "Cleanup offload" line before it does, so that an operator can find the leftovers.
     */
    @Test
    public void testCleanupFailureWarningCarriesTheOffloadUuid() throws Exception {
        UUID uuid = UUID.randomUUID();
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        // An offloader that does not support deletion is not retried, so the cleanup fails right away
        when(offloader.deleteOffloaded(anyLong(), any(UUID.class), any()))
                .thenReturn(CompletableFuture.failedFuture(
                        new UnsupportedOperationException("the storage is unavailable")));

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setLedgerOffloader(offloader);

        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        CleanupLogCapture capture = new CleanupLogCapture();
        capture.start();
        context.getConfiguration().getRootLogger().addAppender(capture, Level.INFO, null);
        context.updateLoggers();

        OrderedScheduler scheduler = OrderedScheduler.newSchedulerBuilder()
                .numThreads(1).name("offload-cleanup-log").build();
        try {
            CompletableFuture<Void> cleanup = OffloadUtils.cleanupOffloaded(
                    42L, uuid, config, Map.of("bucket", "test-bucket"), "Metastore failure",
                    "test-managed-ledger", scheduler);
            // The returned future fails with the deletion failure, but it completes only after
            // the failure has been logged
            cleanup.exceptionally(throwable -> null).get(10, TimeUnit.SECONDS);

            Map<String, String> infoAttrs = capture.attrsForMessage("Cleanup offload");
            Assert.assertNotNull(infoAttrs, "The cleanup must log the 'Cleanup offload' line");
            Assert.assertEquals(infoAttrs.get("uuid"), uuid.toString(),
                    "The 'Cleanup offload' line already names the offload UUID");

            Map<String, String> warnAttrs = capture.attrsForMessage("Error cleaning up offload");
            Assert.assertNotNull(warnAttrs, "The failed cleanup must log the 'Error cleaning up offload' warning");
            Assert.assertEquals(warnAttrs.get("uuid"), uuid.toString(),
                    "The warning must name the UUID of the objects that remain in the storage");
        } finally {
            context.getConfiguration().getRootLogger().removeAppender(capture.getName());
            context.updateLoggers();
            capture.stop();
            scheduler.shutdownNow();
        }
    }

    /**
     * Captures the log events of the OffloadUtils logger. A log event is a reusable mutable
     * instance, so append() snapshots its data.
     */
    private static class CleanupLogCapture extends AbstractAppender {
        private static final Pattern CLEANUP_MESSAGE = Pattern.compile(
                "\\[(.*)\\] Cleanup offload for ledgerId (\\d+) uuid (\\S+) because of the reason .*",
                Pattern.DOTALL);
        private static final Pattern CLEANUP_ERROR_MESSAGE = Pattern.compile(
                "\\[(.*)\\] Error cleaning up offload for (\\d+)(?: uuid ([^,\\s]+))?, \\(cleanup reason: .*\\)",
                Pattern.DOTALL);
        private final List<Map<String, String>> contextData = new ArrayList<>();
        private final List<String> messages = new ArrayList<>();

        CleanupLogCapture() {
            super("offload-cleanup-log-capture", null, null, false, Property.EMPTY_ARRAY);
        }

        @Override
        public synchronized void append(LogEvent event) {
            if (!OffloadUtils.class.getName().equals(event.getLoggerName())) {
                return;
            }
            Map<String, String> attrs = new HashMap<>();
            event.getContextData().forEach((k, v) -> attrs.put(k, String.valueOf(v)));
            contextData.add(attrs);
            messages.add(toStructured(event.getMessage().getFormattedMessage(), attrs));
        }

        // This branch logs these lines with positional slf4j messages instead of structured attributes:
        // read the attributes from the message and record it under the message master logs
        private static String toStructured(String formatted, Map<String, String> attrs) {
            Matcher info = CLEANUP_MESSAGE.matcher(formatted);
            if (info.matches()) {
                attrs.put("ledgerId", info.group(2));
                attrs.put("uuid", info.group(3));
                return "Cleanup offload";
            }
            Matcher warn = CLEANUP_ERROR_MESSAGE.matcher(formatted);
            if (warn.matches()) {
                attrs.put("ledgerId", warn.group(2));
                if (warn.group(3) != null) {
                    attrs.put("uuid", warn.group(3));
                }
                return "Error cleaning up offload";
            }
            return formatted;
        }

        synchronized Map<String, String> attrsForMessage(String message) {
            for (int i = 0; i < messages.size(); i++) {
                if (messages.get(i).equals(message)) {
                    return contextData.get(i);
                }
            }
            return null;
        }
    }

}
