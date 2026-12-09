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
package org.apache.pulsar.broker.admin.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import jakarta.ws.rs.container.AsyncResponse;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.TenantResources.TenantHasActiveNamespacesException;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

/**
 * Covers how {@code deleteTenant} logs and reports a failed deletion. A tenant that still has namespaces is a client
 * error, while a metadata write rejected during a migration surfaces as a bare {@link IllegalStateException} even for
 * an empty tenant. Both map to HTTP 409, so only the log level and the stack trace can tell them apart.
 */
@Test(groups = "broker-admin")
public class TenantsDeleteLogTest {
    private static final String TENANT = "tenant-under-test";
    private static final String LOG_MESSAGE = "Failed to delete tenant";

    @Test
    public void testActiveNamespaceConflictLogsWarningWithoutStack() throws Exception {
        Throwable failure = new TenantHasActiveNamespacesException("The tenant still has active namespaces");

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new TenantsUnderTest(failure).deleteTenant(asyncResponse, TENANT, false);

        List<LogEvent> events = deletionEvents(appender);
        assertEquals(events.size(), 1, "the failure must be logged exactly once");
        assertEquals(events.get(0).getLevel(), Level.WARN);
        assertNull(events.get(0).getThrown(), "an expected conflict must not log a stack trace");
        assertSame(resumedFailure(asyncResponse), failure);
    }

    @Test
    public void testMetadataWriteRejectionLogsErrorWithStack() throws Exception {
        // The metadata store refuses writes with an IllegalStateException during a migration, even when the
        // tenant has no namespaces. Reporting it as a namespace conflict would point operators at the wrong cause.
        Throwable failure = new IllegalStateException("Write operations not allowed during migrations");

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new TenantsUnderTest(failure).deleteTenant(asyncResponse, TENANT, false);

        List<LogEvent> events = deletionEvents(appender);
        assertEquals(events.size(), 1, "the failure must be logged exactly once");
        assertEquals(events.get(0).getLevel(), Level.ERROR);
        assertSame(events.get(0).getThrown(), failure, "an unexpected failure must keep its stack trace");
        assertTrue(events.get(0).getMessage().getFormattedMessage().contains(LOG_MESSAGE));
        assertSame(resumedFailure(asyncResponse), failure);
    }

    private static List<LogEvent> deletionEvents(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getMessage().getFormattedMessage().contains(LOG_MESSAGE))
                .toList();
    }

    private static Throwable resumedFailure(AsyncResponse asyncResponse) {
        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        RestException restException = (RestException) captor.getValue();
        assertEquals(restException.getResponse().getStatus(), 409);
        return restException.getCause();
    }

    /**
     * Runs the real {@code deleteTenant} handler but fails the deletion itself, which is the only step this test
     * cares about. Authorization is disabled, so the validations in front of it short-circuit.
     */
    private static class TenantsUnderTest extends TenantsBase {
        private final Throwable failure;
        private final PulsarService pulsar;

        private TenantsUnderTest(Throwable failure) {
            this.failure = failure;
            this.pulsar = mock(PulsarService.class);
            when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        }

        @Override
        protected PulsarService pulsar() {
            return pulsar;
        }

        @Override
        public String clientAppId() {
            return "tenant-delete-log-test";
        }

        @Override
        protected CompletableFuture<Void> internalDeleteTenant(String tenant, boolean force) {
            return FutureUtil.failedFuture(failure);
        }

        @Override
        public CompletableFuture<Void> validatePoliciesReadOnlyAccessAsync() {
            return CompletableFuture.completedFuture(null);
        }
    }
}
