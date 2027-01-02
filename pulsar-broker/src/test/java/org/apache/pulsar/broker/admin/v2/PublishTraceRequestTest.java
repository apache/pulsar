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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import jakarta.ws.rs.ServerErrorException;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.client.Entity;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

public class PublishTraceRequestTest {
    @Test
    public void publicSchemaRejectsInternalDeadlineAndCoercion() {
        ObjectNode request = ObjectMapperFactory.getMapper().getObjectMapper().createObjectNode()
                .put("target", "persistent://t/n/example").put("sample_rate", 0).put("min_duration_ms", 0)
                .put("period_seconds", 1);
        for (String field : new String[]{"target", "sample_rate", "min_duration_ms", "period_seconds"}) {
            var missing = request.deepCopy();
            missing.remove(field);
            assertThatThrownBy(() -> PublishTrace.parse(missing, false)).isInstanceOf(RestException.class);
        }
        assertThat(PublishTrace.parse(request, false).sampleRate()).isZero();
        request.put("expires_at_epoch_ms", 0);
        assertThatThrownBy(() -> PublishTrace.parse(request, false)).isInstanceOf(RestException.class);
        assertThat(PublishTrace.parse(request, true).periodSeconds()).isOne();
        request.put("min_duration_ms", 0.5);
        assertThatThrownBy(() -> PublishTrace.parse(request, true)).isInstanceOf(RestException.class);
    }

    @Test(timeOut = 30000)
    public void scalableTraceReturns503WhenScalableTopicsAreDisabled() throws Exception {
        var publishTraceRequest = new PublishTraceRequest("topic://tenant/ns/topic", 1, 0, 60);
        try (var pulsarTestContext = PulsarTestContext.builder()
                .configCustomizer(brokerConfig -> brokerConfig.setScalableTopicsEnabled(false))
                .build();
             var httpClient = ClientBuilder.newClient();
             var httpResponse = httpClient.target(pulsarTestContext.getPulsarService().getWebServiceAddress())
                     .path("admin/v2/publish-trace/topics")
                     .request()
                     .post(Entity.json(publishTraceRequest))) {
            assertThat(httpResponse.getStatus()).isEqualTo(503);
            assertThat(httpResponse.readEntity(ErrorData.class).reason)
                    .isEqualTo("Scalable topics are unavailable");
        }
    }

    @Test(timeOut = 30000)
    public void lostReplyFromOwnerIsUnconfirmed() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var delivered = new AtomicInteger();
        server.createContext("/admin/v2/publish-trace/internal/topics", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                if (delivered.incrementAndGet() > 1) {
                    // A retry may reach a different owner during an upgrade.
                    exchange.sendResponseHeaders(404, -1);
                }
            }
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var admin = PulsarAdmin.builder().serviceHttpUrl(url).build()) {
            String target = "persistent://tenant/ns/topic-partition-0";
            var request = new PublishTraceRequest(target, 1, 0, 60);
            var topics = (TopicsImpl) admin.topics();
            long deadline = System.currentTimeMillis() + 60000;
            var row = topics.startLogicalPublishTraceAsync(request, deadline)
                    .handle((reply, error) -> PublishTrace.dispatchFailure(target, error)).get(10, TimeUnit.SECONDS);
            assertThat(row.status()).isEqualTo("unconfirmed");
            assertThat(row.retryable()).isTrue();
            assertThat(delivered.get()).isOne();

            var rejected = topics.startLogicalPublishTraceAsync(request, deadline)
                    .handle((reply, error) -> PublishTrace.dispatchFailure(target, error)).get(10, TimeUnit.SECONDS);
            assertThat(rejected.status()).isEqualTo("failed");
            assertThat(rejected.reason()).contains("HTTP 404");
            assertThat(rejected.retryable()).isFalse();
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void knownRemoteRejectionAndMissingReplyHaveDifferentOutcomes() {
        var oldBroker = new PulsarAdminException.NotFoundException(null, "Unknown endpoint", 404);
        assertThat(PublishTrace.dispatchFailure("partition", oldBroker).status()).isEqualTo("failed");
        var ownerError = new PulsarAdminException(new ServerErrorException(500), "Owner failed", 500);
        assertThat(PublishTrace.dispatchFailure("partition", ownerError).status()).isEqualTo("failed");
        assertThat(PublishTrace.dispatchFailure("partition", new PulsarAdminException(new TimeoutException())).status())
                .isEqualTo("unconfirmed");
        assertThat(PublishTrace.dispatchFailure("partition", new ConnectException()).status()).isEqualTo("failed");
        assertThat(PublishTrace.dispatchFailure("partition", new TimeoutException()).status()).isEqualTo("unconfirmed");
    }
}
