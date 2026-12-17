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
package org.apache.pulsar.broker.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.core.Response;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.Test;

/**
 * An invalid bundle range supplied by the client is answered with 412 Precondition Failed, so it must not be
 * logged at ERROR. A failure of the broker itself is still logged at ERROR.
 */
@Test(groups = "broker")
public class PulsarWebResourceInvalidBundleRangeTest {
    private static final String INVALID_RANGE_LOG = "Invalid bundle range";
    private static final String VALIDATE_FAILED_LOG = "Failed to validate namespace bundle";
    private static final NamespaceName NAMESPACE = NamespaceName.get("public/default");

    private static PulsarWebResource newResource(PulsarService pulsar) {
        PulsarWebResource resource = new PulsarWebResource() {
            @Override
            protected PulsarService pulsar() {
                return pulsar;
            }
        };
        resource.httpRequest = mock(HttpServletRequest.class);
        return resource;
    }

    private static List<LogEvent> errorEvents(TestLogAppender appender, String message) {
        return appender.getEvents().stream()
                .filter(e -> e.getLevel() == Level.ERROR && e.getMessage().getFormattedMessage().contains(message))
                .toList();
    }

    private static void assertPreconditionFailed(CompletableFuture<?> future) throws Exception {
        try {
            future.get();
            throw new AssertionError("The bundle range must be rejected");
        } catch (ExecutionException e) {
            assertThat(e.getCause()).isInstanceOf(RestException.class);
            assertThat(((RestException) e.getCause()).getResponse().getStatus())
                    .isEqualTo(Response.Status.PRECONDITION_FAILED.getStatusCode());
        }
    }

    private static PulsarService pulsarWithBundleFactory(NamespaceBundleFactory factory) {
        PulsarService pulsar = mock(PulsarService.class);
        NamespaceService namespaceService = mock(NamespaceService.class);
        when(pulsar.getNamespaceService()).thenReturn(namespaceService);
        when(namespaceService.getNamespaceBundleFactory()).thenReturn(factory);
        return pulsar;
    }

    @Test
    public void testMalformedBundleRangeIsNotLoggedAtError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        // "abc" has no "_", so it is rejected before the broker is touched.
        assertPreconditionFailed(newResource(null).validateNamespaceBundleRangeAsync(NAMESPACE, "abc"));
        assertThat(errorEvents(appender, INVALID_RANGE_LOG)).isEmpty();
    }

    @Test
    public void testBundleRangeNotInNamespaceIsNotLoggedAtError() throws Exception {
        NamespaceBundleFactory factory = mock(NamespaceBundleFactory.class);
        NamespaceBundle bundle = mock(NamespaceBundle.class);
        NamespaceBundles bundles = mock(NamespaceBundles.class);
        when(factory.getBundle(any(NamespaceName.class), any())).thenReturn(bundle);
        when(factory.getBundlesAsync(NAMESPACE)).thenReturn(CompletableFuture.completedFuture(bundles));
        doThrow(new IllegalArgumentException("Cannot find bundle")).when(bundles).validateBundle(bundle);

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        assertPreconditionFailed(newResource(pulsarWithBundleFactory(factory))
                .validateNamespaceBundleRangeAsync(NAMESPACE, "0x00000000_0x80000000"));
        assertThat(errorEvents(appender, INVALID_RANGE_LOG)).isEmpty();
    }

    @Test
    public void testBrokerFailureIsStillLoggedAtError() throws Exception {
        NamespaceBundleFactory factory = mock(NamespaceBundleFactory.class);
        NamespaceBundle bundle = mock(NamespaceBundle.class);
        NamespaceBundles bundles = mock(NamespaceBundles.class);
        when(factory.getBundle(any(NamespaceName.class), any())).thenReturn(bundle);
        when(factory.getBundlesAsync(NAMESPACE)).thenReturn(CompletableFuture.completedFuture(bundles));
        doThrow(new IllegalStateException("Unexpected failure")).when(bundles).validateBundle(bundle);

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        CompletableFuture<?> future = newResource(pulsarWithBundleFactory(factory))
                .validateNamespaceBundleRangeAsync(NAMESPACE, "0x00000000_0x80000000");
        try {
            future.get();
            throw new AssertionError("The validation failure must be propagated");
        } catch (ExecutionException expected) {
            // the broker failure is propagated to the caller
        }
        assertThat(errorEvents(appender, VALIDATE_FAILED_LOG)).hasSize(1);
    }
}
