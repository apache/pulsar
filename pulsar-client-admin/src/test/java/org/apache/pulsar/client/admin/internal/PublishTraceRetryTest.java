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

package org.apache.pulsar.client.admin.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class PublishTraceRetryTest {
    private static final String TOPIC = "persistent://tenant/ns/orders";
    private static final PublishTraceRequest REQUEST = new PublishTraceRequest(TOPIC, 0.2, 5, 60);
    private static final String P0 = TOPIC + "-partition-0";
    private static final String P1 = TOPIC + "-partition-1";
    private static final String P2 = TOPIC + "-partition-2";
    private final List<PublishTraceRequest> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;

    private PulsarAdmin respond(String scope, Object... replies) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/admin/v2/publish-trace/" + scope, exchange -> {
            try (exchange) {
                var mapper = ObjectMapperFactory.getMapper().getObjectMapper();
                requests.add(mapper.readValue(exchange.getRequestBody(), PublishTraceRequest.class));
                Object reply = replies[Math.min(requests.size(), replies.length) - 1];
                if (reply instanceof Integer status) {
                    exchange.sendResponseHeaders(status, -1);
                    return;
                }
                byte[] body = mapper.writeValueAsBytes(reply);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        return PulsarAdmin.builder().serviceHttpUrl("http://127.0.0.1:" + server.getAddress().getPort()).build();
    }

    @AfterMethod(alwaysRun = true)
    public void stop() {
        if (server != null) {
            server.stop(0);
        }
        requests.clear();
    }

    @Test
    public void mergeSuccessesAcrossLogicalStarts() throws Exception {
        var first = new Result(P0, "started", 0.2, 5L, "2026-12-16T01:00:00Z", null, null);
        var second = new Result(P1, "retained", 0.8, 9L, "2026-12-16T01:00:30Z", null, null);
        var third = new Result(P2, "started", 0.2, 5L, "2026-12-16T01:00:01Z", null, null);
        var roundOne = new PublishTraceResponse(List.of(first, Result.failed(P1, "Unloading", true),
                new Result(P2, "unconfirmed", null, null, null, "Lost reply", true)));
        var roundTwo = new PublishTraceResponse(List.of(third, second, Result.failed(P0, "Moved", true)));
        try (var admin = respond("topics", roundOne, roundTwo)) {
            var result = admin.topics().startPublishTraceAsync(REQUEST).get(10, TimeUnit.SECONDS);
            assertThat(result.results()).containsExactly(first, second, third);
            assertThat(requests).containsExactly(REQUEST, REQUEST);
        }
    }

    @Test
    public void retryThreeTimesAndKeepConfirmedRowsOnExhaustion() throws Exception {
        var first = new Result(P0, "started", 0.2, 5L, "2026-12-16T01:00:00Z", null, null);
        var pending = Result.failed(P1, "Loading", true);
        var last = Result.failed(P1, "Unloading", true);
        var unsupported = Result.failed(P2, "Shadow", false);
        try (var admin = respond("topics", new PublishTraceResponse(List.of(first, pending, unsupported)),
                503, new PublishTraceResponse(List.of(last)), 503)) {
            var result = admin.topics().startPublishTraceAsync(REQUEST).get(10, TimeUnit.SECONDS);
            assertThat(result.results()).containsExactly(first, last, unsupported);
            assertThat(requests).containsExactly(REQUEST, REQUEST, REQUEST, REQUEST);
        }
    }

    @Test
    public void laterRejectionDoesNotResolveLostReply() throws Exception {
        var lost = new Result(P0, "unconfirmed", null, null, null, "Lost reply", true);
        var rejected = Result.failed(P0, "HTTP 404", false);
        try (var admin = respond("topics", new PublishTraceResponse(List.of(lost)),
                new PublishTraceResponse(List.of(rejected)))) {
            var result = admin.topics().startPublishTraceAsync(REQUEST).get(10, TimeUnit.SECONDS);
            assertThat(result.results()).containsExactly(lost);
            assertThat(requests).containsExactly(REQUEST, REQUEST);
        }
    }

    @Test
    public void retryableRowExhaustsThreeRetries() throws Exception {
        var unloaded = new PublishTraceResponse(List.of(Result.failed(P0, "Unloading", true)));
        var exact = new PublishTraceRequest(P0, 0.2, 5, 60);
        try (var admin = respond("topics", unloaded)) {
            assertThat(admin.topics().startPublishTraceAsync(exact).get(10, TimeUnit.SECONDS)).isEqualTo(unloaded);
            assertThat(requests).containsExactly(exact, exact, exact, exact);
        }
    }

    @Test
    public void stopOnPermanentFailure() throws Exception {
        var failed = new PublishTraceResponse(List.of(Result.failed(P0, "Shadow", false)));
        try (var admin = respond("topics", failed)) {
            assertThat(admin.topics().startPublishTraceAsync(REQUEST).get(10, TimeUnit.SECONDS)).isEqualTo(failed);
            assertThat(requests).containsExactly(REQUEST);
        }
    }

    @Test
    public void surfaceAuthorizationFailureImmediately() throws Exception {
        try (var admin = respond("topics", 403)) {
            assertThatThrownBy(() -> admin.topics().startPublishTraceAsync(REQUEST).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarAdminException.NotAuthorizedException.class);
            assertThat(requests).containsExactly(REQUEST);
        }
    }

    @Test
    public void retryBrokerStartAfterServiceUnavailable() throws Exception {
        var request = new PublishTraceRequest("broker:8080", 1, 0, 10);
        var started = new Result(request.target(), "started", 1.0, 0L, "2026-12-16T01:00:00Z", null, null);
        try (var admin = respond("brokers", 503, new PublishTraceResponse(List.of(started)))) {
            var result = admin.brokers().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS);
            assertThat(result.results()).containsExactly(started);
            assertThat(requests).containsExactly(request, request);
        }
    }
}
