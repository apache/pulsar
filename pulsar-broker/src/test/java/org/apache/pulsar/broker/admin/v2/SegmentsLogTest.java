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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response.Status;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Covers how the segment admin endpoints log a failed request. A non-super-user call fails with a 401
 * {@link RestException} from {@code validateSuperUserAccessAsync()}. The client must still get the 401, but the
 * denial is a client mistake and must not be logged at ERROR with a stack trace.
 */
@Test(groups = "broker-admin")
public class SegmentsLogTest {
    private static final String TENANT = "public";
    private static final String NAMESPACE = "default";
    private static final String TOPIC = "t1";
    private static final String DESCRIPTOR = "0000-7fff-1";
    private static final String SUBSCRIPTION = "sub";

    @DataProvider
    public static Object[][] endpoints() {
        return new Object[][]{
                {"createSegment", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.createSegment(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, false, null)},
                {"terminateSegment", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.terminateSegment(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, false)},
                {"createSubscription", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.createSubscription(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, SUBSCRIPTION,
                                false, false, null)},
                {"deleteSubscription", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.deleteSubscription(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, SUBSCRIPTION,
                                false)},
                {"getSubscriptionBacklog", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.getSubscriptionBacklog(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, SUBSCRIPTION,
                                false)},
                {"seekSubscription", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.seekSubscription(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, SUBSCRIPTION,
                                0L, false)},
                {"clearSubscriptionBacklog", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.clearSubscriptionBacklog(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR,
                                SUBSCRIPTION, false)},
                {"deleteSegment", (BiConsumer<Segments, AsyncResponse>) (segments, response) ->
                        segments.deleteSegment(response, TENANT, NAMESPACE, TOPIC, DESCRIPTOR, false, false)},
        };
    }

    @Test(dataProvider = "endpoints")
    public void testDeniedByAuthIsNotLoggedAsError(String endpoint, BiConsumer<Segments, AsyncResponse> call)
            throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(Segments.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        call.accept(new SegmentsUnderTest(new RestException(Status.UNAUTHORIZED,
                "This operation requires super-user access")), asyncResponse);

        // The client still gets the 401 denial.
        assertEquals(resumedFailure(asyncResponse).getResponse().getStatus(), 401, endpoint);
        // But the denial is not logged at WARN or above.
        List<LogEvent> events = warnOrAbove(appender);
        assertTrue(events.isEmpty(), endpoint + ": a 401 denial must not be logged at ERROR, but got: " + events);
    }

    @Test(dataProvider = "endpoints")
    public void testServerErrorIsStillLoggedAsError(String endpoint, BiConsumer<Segments, AsyncResponse> call)
            throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(Segments.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        call.accept(new SegmentsUnderTest(new RestException(Status.INTERNAL_SERVER_ERROR, "metadata store failure")),
                asyncResponse);

        assertEquals(resumedFailure(asyncResponse).getResponse().getStatus(), 500, endpoint);
        List<LogEvent> events = warnOrAbove(appender);
        assertEquals(events.size(), 1, endpoint + ": a server error must be logged once, but got: " + events);
        assertEquals(events.get(0).getLevel(), Level.ERROR, endpoint);
        assertNotNull(events.get(0).getThrown(), endpoint + ": a server error must keep its stack trace");
    }

    private static List<LogEvent> warnOrAbove(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
                .toList();
    }

    private static RestException resumedFailure(AsyncResponse asyncResponse) {
        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        return (RestException) captor.getValue();
    }

    /**
     * Runs the real handlers but fails the super-user check, which is the first step of every one of them, with
     * the given failure. A 401 is the exact failure a non-super-user receives from the real check.
     */
    private static class SegmentsUnderTest extends Segments {
        private final Throwable failure;

        private SegmentsUnderTest(Throwable failure) {
            this.failure = failure;
        }

        @Override
        public CompletableFuture<Void> validateSuperUserAccessAsync() {
            return FutureUtil.failedFuture(failure);
        }

        @Override
        public String clientAppId() {
            return "nobody";
        }
    }
}
