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
package org.apache.pulsar.broker.admin.v2;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.SubscriptionType;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

/**
 * Covers how the admin handlers report a 307 redirect. When this broker does not own the bundle or segment, or is
 * not the controller leader of a scalable topic, the request fails with a 307 Temporary Redirect to the owner; the
 * admin client follows it and the request succeeds there. That redirect is normal routing, not a failure, so it
 * must not be logged at ERROR on the broker that sent it, while real failures still are.
 */
@Test(groups = "broker-admin")
public class AdminRedirectLogTest {

    private static final String TENANT = "redirect-test";
    private static final String NAMESPACE = "test-namespace";
    private static final String BUNDLE = "0x00000000_0xffffffff";
    private static final String BUNDLE_LOG_MESSAGE = "Failed to clear backlog on namespace bundle";
    private static final String SEGMENT_LOG_MESSAGE = "Failed to delete segment topic";
    private static final String SCALABLE_LOG_MESSAGE = "Failed to create subscription";

    private static WebApplicationException redirect() {
        return new WebApplicationException(
                Response.temporaryRedirect(URI.create("http://owner.example:8080/admin/v2")).build());
    }

    private static RestException realFailure() {
        return new RestException(Response.Status.INTERNAL_SERVER_ERROR, "failed");
    }

    /**
     * The 307 to the bundle owner is a normal redirect and must not be logged at ERROR. The response must
     * still carry the redirect so the client can follow it to the owning broker.
     */
    @Test
    public void testRedirectToBundleOwnerIsNotLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new NamespacesUnderTest(redirect()).clearNamespaceBundleBacklog(
                asyncResponse, TENANT, NAMESPACE, BUNDLE, false);

        assertRedirectForwarded(asyncResponse);
        assertTrue(errorsFor(appender, BUNDLE_LOG_MESSAGE).isEmpty(),
                "A 307 redirect to the bundle owner must not be logged at ERROR, got: "
                        + describe(errorsFor(appender, BUNDLE_LOG_MESSAGE)));
    }

    /**
     * A genuine (non-redirect) failure must still be logged at ERROR, so skipping the redirect does not
     * silence real errors. It also proves the log appender captures this handler's ERROR output, which is
     * what makes the redirect test above meaningful.
     */
    @Test
    public void testRealBundleFailureIsStillLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new NamespacesUnderTest(realFailure()).clearNamespaceBundleBacklog(
                asyncResponse, TENANT, NAMESPACE, BUNDLE, false);

        verify(asyncResponse, timeout(5000)).resume(any(Throwable.class));
        assertEquals(errorsFor(appender, BUNDLE_LOG_MESSAGE).size(), 1);
    }

    @Test
    public void testRedirectOnSegmentIsNotLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new SegmentsUnderTest(redirect()).deleteSegment(
                asyncResponse, TENANT, NAMESPACE, "topic", "0000-ffff-1", false, false);

        assertRedirectForwarded(asyncResponse);
        assertTrue(errorsFor(appender, SEGMENT_LOG_MESSAGE).isEmpty(),
                "A 307 redirect on a segment must not be logged at ERROR, got: "
                        + describe(errorsFor(appender, SEGMENT_LOG_MESSAGE)));
    }

    @Test
    public void testRealSegmentFailureIsStillLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new SegmentsUnderTest(realFailure()).deleteSegment(
                asyncResponse, TENANT, NAMESPACE, "topic", "0000-ffff-1", false, false);

        verify(asyncResponse, timeout(5000)).resume(any(Throwable.class));
        assertEquals(errorsFor(appender, SEGMENT_LOG_MESSAGE).size(), 1);
    }

    @Test
    public void testRedirectToControllerLeaderIsNotLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new ScalableTopicsUnderTest(redirect()).createSubscription(
                asyncResponse, TENANT, NAMESPACE, "topic", "sub", SubscriptionType.STREAM);

        assertRedirectForwarded(asyncResponse);
        assertTrue(errorsFor(appender, SCALABLE_LOG_MESSAGE).isEmpty(),
                "A 307 redirect to the controller leader must not be logged at ERROR, got: "
                        + describe(errorsFor(appender, SCALABLE_LOG_MESSAGE)));
    }

    @Test
    public void testRealScalableTopicFailureIsStillLoggedAsError() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        new ScalableTopicsUnderTest(realFailure()).createSubscription(
                asyncResponse, TENANT, NAMESPACE, "topic", "sub", SubscriptionType.STREAM);

        verify(asyncResponse, timeout(5000)).resume(any(Throwable.class));
        assertEquals(errorsFor(appender, SCALABLE_LOG_MESSAGE).size(), 1);
    }

    private static void assertRedirectForwarded(AsyncResponse asyncResponse) {
        ArgumentCaptor<Throwable> resumed = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse, timeout(5000)).resume(resumed.capture());
        assertTrue(resumed.getValue() instanceof WebApplicationException,
                "the redirect must be forwarded to the client, got: " + resumed.getValue());
        assertEquals(((WebApplicationException) resumed.getValue()).getResponse().getStatus(),
                Response.Status.TEMPORARY_REDIRECT.getStatusCode());
    }

    private static List<LogEvent> errorsFor(TestLogAppender appender, String message) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getMessage().getFormattedMessage().contains(message))
                .toList();
    }

    private static String describe(List<LogEvent> events) {
        return events.stream()
                .map(event -> event.getMessage().getFormattedMessage() + " thrown=" + event.getThrown())
                .collect(Collectors.joining("; "));
    }

    private static PulsarService mockPulsar() {
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        return pulsar;
    }

    /**
     * Runs the real {@code clearNamespaceBundleBacklog} handler but fails the bundle backlog clearing with a
     * fixed throwable. In production that throwable comes from the ownership validation inside
     * {@code internalClearNamespaceBundleBacklogAsync}: on a broker that does not own the bundle it raises
     * exactly a 307.
     */
    private static class NamespacesUnderTest extends Namespaces {
        private final Throwable failure;
        private final PulsarService pulsar = mockPulsar();

        NamespacesUnderTest(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected PulsarService pulsar() {
            return pulsar;
        }

        @Override
        public String clientAppId() {
            return "redirect-log-test";
        }

        @Override
        protected CompletableFuture<Void> internalClearNamespaceBundleBacklogAsync(String bundleRange,
                                                                                    boolean authoritative) {
            return FutureUtil.failedFuture(failure);
        }
    }

    /** Fails the first step of {@code deleteSegment}; in production it is the topic ownership check. */
    private static class SegmentsUnderTest extends Segments {
        private final Throwable failure;
        private final PulsarService pulsar = mockPulsar();

        SegmentsUnderTest(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected PulsarService pulsar() {
            return pulsar;
        }

        @Override
        public String clientAppId() {
            return "redirect-log-test";
        }

        @Override
        public CompletableFuture<Void> validateSuperUserAccessAsync() {
            return FutureUtil.failedFuture(failure);
        }
    }

    /** Fails the first step of {@code createSubscription}; in production it is the controller leader check. */
    private static class ScalableTopicsUnderTest extends ScalableTopics {
        private final Throwable failure;
        private final PulsarService pulsar = mockPulsar();

        ScalableTopicsUnderTest(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected PulsarService pulsar() {
            return pulsar;
        }

        @Override
        public String clientAppId() {
            return "redirect-log-test";
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation,
                                                                   String subscription) {
            return FutureUtil.failedFuture(failure);
        }
    }
}
