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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.service.schema.SchemaRegistry.SchemaAndMetadata;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.policies.data.SchemaMetadata;
import org.apache.pulsar.common.protocol.schema.PostSchemaPayload;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class SchemasResourceLogTest {
    private static final String GET_SCHEMA_METADATA_LOG = "Failed to get schema metadata for topic";
    private static final String GET_SCHEMA_LOG = "Failed to get schema for topic";
    private static final String POST_SCHEMA_LOG = "Failed to post schemas for topic";

    @DataProvider
    public static Object[][] clientAnswers() {
        return new Object[][]{
                {new WebApplicationException(Response.temporaryRedirect(URI.create("http://owner:8080")).build())},
                {new RestException(Status.UNAUTHORIZED, "Unauthorized to validateTopicOperation")},
                {new RestException(Status.FORBIDDEN, "Forbidden")},
                {new RestException(Status.NOT_FOUND, "Topic not found")},
                {new RestException(Status.PRECONDITION_FAILED, "Failed to find the ownership for the topic")},
        };
    }

    @DataProvider
    public static Object[][] brokerErrors() {
        return new Object[][]{
                {new RestException(Status.INTERNAL_SERVER_ERROR, "Internal error")},
                {new RestException(Status.GATEWAY_TIMEOUT, "Timeout")},
                {new IllegalStateException("Unexpected failure")},
        };
    }

    @Test(dataProvider = "clientAnswers")
    public void testGetSchemaMetadataDoesNotLogClientAnswerAtError(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new FailingSchemasResource(failure).getSchemaMetadata("tenant", "ns", "topic", false, asyncResponse);

        assertThat(errorEvents(appender, GET_SCHEMA_METADATA_LOG)).as("ERROR lines for %s", failure).isEmpty();
        verify(asyncResponse).resume(failure);
    }

    @Test(dataProvider = "brokerErrors")
    public void testGetSchemaMetadataLogsBrokerErrorWithStack(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        new FailingSchemasResource(failure)
                .getSchemaMetadata("tenant", "ns", "topic", false, mock(AsyncResponse.class));

        List<LogEvent> events = errorEvents(appender, GET_SCHEMA_METADATA_LOG);
        assertThat(events).as("ERROR lines for %s", failure).hasSize(1);
        assertThat(FutureUtil.unwrapCompletionException(events.get(0).getThrown()))
                .as("exception of the ERROR line for %s", failure).isSameAs(failure);
    }

    @Test(dataProvider = "clientAnswers")
    public void testGetSchemaDoesNotLogClientAnswerAtError(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new FailingSchemasResource(failure).getSchema("tenant", "ns", "topic", false, asyncResponse);

        assertThat(errorEvents(appender, GET_SCHEMA_LOG)).as("ERROR lines for %s", failure).isEmpty();
        verify(asyncResponse).resume(failure);
    }

    @Test(dataProvider = "brokerErrors")
    public void testGetSchemaLogsBrokerErrorWithStack(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        new FailingSchemasResource(failure).getSchema("tenant", "ns", "topic", false, mock(AsyncResponse.class));

        List<LogEvent> events = errorEvents(appender, GET_SCHEMA_LOG);
        assertThat(events).as("ERROR lines for %s", failure).hasSize(1);
        assertThat(FutureUtil.unwrapCompletionException(events.get(0).getThrown()))
                .as("exception of the ERROR line for %s", failure).isSameAs(failure);
    }

    @Test(dataProvider = "clientAnswers")
    public void testPostSchemaDoesNotLogClientAnswerAtError(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        new FailingSchemasResource(failure)
                .postSchema("tenant", "ns", "topic", new PostSchemaPayload(), false, asyncResponse);

        assertThat(errorEvents(appender, POST_SCHEMA_LOG)).as("ERROR lines for %s", failure).isEmpty();
        verify(asyncResponse).resume(failure);
    }

    @Test(dataProvider = "brokerErrors")
    public void testPostSchemaLogsBrokerError(Throwable failure) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        new FailingSchemasResource(failure)
                .postSchema("tenant", "ns", "topic", new PostSchemaPayload(), false, mock(AsyncResponse.class));

        assertThat(errorEvents(appender, POST_SCHEMA_LOG)).as("ERROR lines for %s", failure).hasSize(1);
    }

    private static List<LogEvent> errorEvents(TestLogAppender appender, String message) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getMessage().getFormattedMessage().contains(message))
                .toList();
    }

    private static class FailingSchemasResource extends SchemasResource {
        private final Throwable failure;

        private FailingSchemasResource(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected String domain() {
            return "persistent";
        }

        @Override
        public String clientAppId() {
            return "schemas-resource-log-test";
        }

        @Override
        public CompletableFuture<SchemaMetadata> getSchemaMetadataAsync(boolean authoritative) {
            return FutureUtil.failedFuture(failure);
        }

        @Override
        public CompletableFuture<SchemaAndMetadata> getSchemaAsync(boolean authoritative) {
            return FutureUtil.failedFuture(failure);
        }

        @Override
        public CompletableFuture<SchemaVersion> postSchemaAsync(PostSchemaPayload payload, boolean authoritative) {
            return FutureUtil.failedFuture(failure);
        }
    }
}
