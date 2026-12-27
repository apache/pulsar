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
package org.apache.pulsar.broker.admin.v3;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response.Status;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

/**
 * Covers how {@code getPositionStatsInPendingAck} logs a failed request. A role without the GET_STATS permission
 * fails with a 401 {@link RestException} from {@code validateTopicOperationAsync()}. The client must still get the
 * 401, but the denial is a client mistake and must not be logged at WARN with a stack trace.
 */
@Test(groups = "broker-admin")
public class TransactionsLogTest {
    private static final String LOG_MESSAGE = "Failed to check position stats";

    @Test
    public void testPositionStatsDeniedByAuthIsNotLogged() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        getPositionStats(new RestException(Status.UNAUTHORIZED,
                "Unauthorized to validateTopicOperation for operation [GET_STATS] on topic"), asyncResponse);

        // The client still gets the 401 denial.
        assertEquals(resumedFailure(asyncResponse).getResponse().getStatus(), 401);
        // But the denial is not logged at WARN or above.
        List<LogEvent> events = positionStatsEvents(appender);
        assertTrue(events.isEmpty(), "a 401 denial must not be logged at WARN, but got: " + events);
    }

    @Test
    public void testPositionStatsServerErrorIsStillLogged() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);

        getPositionStats(new RestException(Status.INTERNAL_SERVER_ERROR, "metadata store failure"), asyncResponse);

        assertEquals(resumedFailure(asyncResponse).getResponse().getStatus(), 500);
        List<LogEvent> events = positionStatsEvents(appender);
        assertEquals(events.size(), 1, "a server error must be logged once, but got: " + events);
        assertEquals(events.get(0).getLevel(), Level.WARN);
        assertNotNull(events.get(0).getThrown(), "a server error must keep its stack trace");
    }

    private static void getPositionStats(Throwable failure, AsyncResponse asyncResponse) {
        new TransactionsUnderTest(failure).getPositionStatsInPendingAck(asyncResponse, false, "public", "default",
                "t1", "sub", 1L, 2L, null);
    }

    private static List<LogEvent> positionStatsEvents(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getMessage().getFormattedMessage().contains(LOG_MESSAGE))
                .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
                .toList();
    }

    private static RestException resumedFailure(AsyncResponse asyncResponse) {
        ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(asyncResponse).resume(captor.capture());
        return (RestException) captor.getValue();
    }

    /**
     * Runs the real handler but fails the topic operation check, which is the first asynchronous step of the
     * position stats lookup, with the given failure. A 401 is the exact failure a role without the GET_STATS
     * permission receives from the real check.
     */
    private static class TransactionsUnderTest extends Transactions {
        private final Throwable failure;

        private TransactionsUnderTest(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected void checkTransactionCoordinatorEnabled() {
            // The coordinator is enabled; the check needs a running broker otherwise.
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation) {
            return FutureUtil.failedFuture(failure);
        }

        @Override
        public String clientAppId() {
            return "nobody";
        }
    }
}
