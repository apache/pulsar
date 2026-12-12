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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Covers how {@code internalGetBacklogSizeByMessageId} decides which failures to report at ERROR level. A 307
 * redirect (this broker does not own the topic) and the 4xx answers (e.g. 401 not authorized, 404 topic not found)
 * are the caller's routing, lookup and request outcomes, not broker failures, and must stay out of the ERROR log.
 * Every other failure, e.g. a 500 from the broker itself, is a real error and must be reported at ERROR level with
 * its stack trace.
 */
@Test(groups = "broker-admin")
public class GetBacklogSizeByMessageIdLogTest {
    private static final String LOG_MESSAGE = "Failed to get backlog size for topic";

    @Test
    public void testRedirectAnswerIsNotLoggedAsError() throws Exception {
        // A 307 means this broker does not own the topic and the caller is being sent to the one that does. That is
        // normal routing rather than a failure, so it must not be reported at ERROR level: the admin client follows
        // the redirect and the request succeeds on the owning broker.
        WebApplicationException redirect = new WebApplicationException(
                Response.temporaryRedirect(URI.create("http://other-broker:8080/admin/v2/persistent/t/n/topic"
                        + "/backlogSize")).build());

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new BacklogSizeUnderTest(redirect).run(asyncResponse);

        List<LogEvent> events = errorEvents(appender);
        assertEquals(events.size(), 0, "A 307 redirect must not be logged at ERROR level");

        // The caller still receives the redirect itself; only the logging is under test.
        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        assertEquals(((WebApplicationException) captor.getValue()).getResponse().getStatus(),
                Response.Status.TEMPORARY_REDIRECT.getStatusCode());
    }

    @DataProvider(name = "clientErrorStatuses")
    public Object[][] clientErrorStatuses() {
        return new Object[][]{
                {Response.Status.UNAUTHORIZED},
                {Response.Status.NOT_FOUND},
                {Response.Status.PRECONDITION_FAILED},
        };
    }

    @Test(dataProvider = "clientErrorStatuses")
    public void testClientErrorAnswerIsNotLoggedAsError(Response.Status status) throws Exception {
        // A 4xx answer (not authorized, topic not found, precondition failed) is the outcome of the caller's request,
        // not a broker failure, so it must not write an ERROR with a stack trace on every such request.
        RestException clientError = new RestException(status, "simulated client error");

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new BacklogSizeUnderTest(clientError).run(asyncResponse);

        assertEquals(errorEvents(appender).size(), 0, status + " must not be logged at ERROR level");

        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        assertEquals(((RestException) captor.getValue()).getResponse().getStatus(), status.getStatusCode());
    }

    @Test
    public void testRealFailureIsLoggedAsError() throws Exception {
        // A failure that is neither a redirect nor a missing topic, e.g. a 500 raised while resolving the backlog
        // size, says something is wrong with the broker. It must be reported at ERROR level with its stack trace,
        // so operators can see real failures instead of only routine redirects.
        RestException failure = new RestException(Response.Status.INTERNAL_SERVER_ERROR,
                "simulated broker failure");

        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new BacklogSizeUnderTest(failure).run(asyncResponse);

        List<LogEvent> events = errorEvents(appender);
        assertEquals(events.size(), 1, "the real failure must be logged exactly once");
        assertEquals(events.get(0).getLevel(), Level.ERROR);
        assertNotNull(events.get(0).getThrown(), "the real failure must keep its stack trace");

        // The caller still receives the failure itself; only the logging is under test.
        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        assertEquals(((RestException) captor.getValue()).getResponse().getStatus(),
                Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
    }

    private static List<LogEvent> errorEvents(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getMessage().getFormattedMessage().contains(LOG_MESSAGE))
                .toList();
    }

    /**
     * Runs the real {@code internalGetBacklogSizeByMessageId} handler but fails the topic ownership validation,
     * which is the only step this test cares about. Authorization is disabled, so the validations in front of it
     * short-circuit, and the topic is a non-partitioned one with zero partitions, so the chain reaches the
     * ownership validation directly.
     */
    private static class BacklogSizeUnderTest extends PersistentTopicsBase {
        private final Throwable failure;

        private BacklogSizeUnderTest(Throwable failure) {
            this.failure = failure;
            this.namespaceName = NamespaceName.get("test-tenant", "test-namespace");
            this.topicName = TopicName.get("persistent", this.namespaceName, "test-topic");
        }

        @Override
        public String clientAppId() {
            return "backlog-size-log-test";
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topicName, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topicName, boolean authoritative) {
            return FutureUtil.failedFuture(failure);
        }

        private void run(AsyncResponse asyncResponse) {
            internalGetBacklogSizeByMessageId(asyncResponse, new MessageIdImpl(0L, 0L, -1), false);
        }
    }
}
