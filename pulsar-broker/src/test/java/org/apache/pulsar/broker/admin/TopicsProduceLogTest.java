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
package org.apache.pulsar.broker.admin;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.rest.Topics;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.pulsar.websocket.data.ProducerMessages;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Covers how the legacy REST produce endpoints log a failed produce request. A produce from a role without produce
 * permission must still be answered with a 401, but that client error must not be logged as an ERROR with a full stack
 * trace: only 5xx and unexpected failures belong in the ERROR log, like the sibling admin handlers do with
 * {@code AdminResource.isNot307And4xxException()}. See apache/pulsar#28078.
 */
@Test(groups = "broker-admin")
public class TopicsProduceLogTest {
    private static final String LOG_MESSAGE = "Failed to produce on topic";
    private static final String TENANT = "public";
    private static final String NAMESPACE = "default";
    private static final String TOPIC = "my-topic";

    private enum Handler {
        PERSISTENT("persistent", (topics, response) ->
                topics.produceOnPersistentTopic(response, TENANT, NAMESPACE, TOPIC, false, new ProducerMessages())),
        PERSISTENT_PARTITION("persistent", (topics, response) ->
                topics.produceOnPersistentTopicPartition(response, TENANT, NAMESPACE, TOPIC, 0, false,
                        new ProducerMessages())),
        NON_PERSISTENT("non-persistent", (topics, response) ->
                topics.produceOnNonPersistentTopic(response, TENANT, NAMESPACE, TOPIC, false,
                        new ProducerMessages())),
        NON_PERSISTENT_PARTITION("non-persistent", (topics, response) ->
                topics.produceOnNonPersistentTopicPartition(response, TENANT, NAMESPACE, TOPIC, 0, false,
                        new ProducerMessages()));

        private final String domain;
        private final BiConsumer<Topics, AsyncResponse> call;

        Handler(String domain, BiConsumer<Topics, AsyncResponse> call) {
            this.domain = domain;
            this.call = call;
        }
    }

    @DataProvider(name = "failures")
    public static Object[][] failures() {
        // validateProducePermission() throws a 401 RestException for a caller that is not authenticated or not
        // allowed to produce to the topic.
        Exception unauthorized = new RestException(Response.Status.UNAUTHORIZED,
                "Unauthorized to produce to topic persistent://public/default/my-topic");
        Exception serverError = new RestException(Response.Status.INTERNAL_SERVER_ERROR, "internal failure");
        Exception redirect = new WebApplicationException(Response.status(Response.Status.TEMPORARY_REDIRECT).build());
        List<Object[]> cases = new ArrayList<>();
        for (Handler handler : Handler.values()) {
            cases.add(new Object[]{handler, unauthorized, 401, false});
            cases.add(new Object[]{handler, serverError, 500, true});
            cases.add(new Object[]{handler, redirect, 307, false});
        }
        return cases.toArray(new Object[0][]);
    }

    @Test(dataProvider = "failures")
    public void testProduceFailureLogging(Handler handler, Exception failure, int expectedStatus,
                                          boolean expectedErrorLog) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        handler.call.accept(new TopicsUnderTest(handler.domain, failure), asyncResponse);

        // The answer to the client is the same whether or not the failure is logged ...
        ArgumentCaptor<Throwable> resumed = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(resumed.capture());
        assertEquals(((WebApplicationException) resumed.getValue()).getResponse().getStatus(), expectedStatus);
        // ... but only 5xx and unexpected failures are logged as an ERROR with a stack trace.
        List<LogEvent> errorEvents = produceErrorEvents(appender);
        assertEquals(errorEvents.size(), expectedErrorLog ? 1 : 0,
                handler + " with status " + expectedStatus + " logged: " + errorEvents);
    }

    private static List<LogEvent> produceErrorEvents(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR
                        && event.getMessage().getFormattedMessage().contains(LOG_MESSAGE))
                .toList();
    }

    /**
     * Runs the real produce handlers but fails the produce-permission check, which is the only step this test cares
     * about. {@code validateProducePermission()} throws the given failure, exactly as it does for an unauthenticated
     * or unauthorized caller, so the handler's catch block is exercised without a broker.
     */
    private static class TopicsUnderTest extends Topics {
        private final String domain;
        private final Exception failure;

        TopicsUnderTest(String domain, Exception failure) {
            this.domain = domain;
            this.failure = failure;
        }

        @Override
        public void validateProducePermission() throws Exception {
            throw failure;
        }

        @Override
        public String clientAppId() {
            return "topics-produce-log-test";
        }

        @Override
        protected String domain() {
            return domain;
        }
    }
}
