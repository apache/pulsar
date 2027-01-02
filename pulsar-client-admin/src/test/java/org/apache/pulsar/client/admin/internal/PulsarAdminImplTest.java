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

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.noContent;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.impl.ChunkMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.functions.FunctionState;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link PulsarAdminImpl}.
 */
public class PulsarAdminImplTest {

    @Test
    public void testAuthDisabledWhenAuthNotSpecifiedAnywhere() {
        assertThat(createAdminAndGetAuth(new ClientConfigurationData()))
                .isInstanceOf(AuthenticationDisabled.class);
    }

    @Test
    public void testAuthFromConfUsedWhenConfHasAuth() {
        Authentication auth = mock(Authentication.class);
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setAuthentication(auth);
        assertThat(createAdminAndGetAuth(conf)).isSameAs(auth);
    }

    @Test
    public void testAsyncRequestIsBoundedByRequestTimeout() throws Exception {
        @Cleanup("stop")
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().port(0));
        server.start();
        server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                .willReturn(okJson("[\"test-cluster\"]").withFixedDelay(5000)));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());
        conf.setReadTimeoutMs(10000);
        conf.setRequestTimeoutMs(1000);

        @Cleanup
        PulsarAdminImpl admin = new PulsarAdminImpl(conf.getServiceUrl(), conf, null);
        CompletableFuture<List<String>> clusters = admin.clusters().getClustersAsync();
        // The server answers after 5 s, within the read timeout: only the 1 s request timeout can fail the call
        // before then
        assertThatThrownBy(() -> clusters.get(4, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseInstanceOf(TimeoutException.class);
    }

    @Test
    public void testPeekMessagesWithLowercasePropertyHeader() throws Exception {
        @Cleanup("stop")
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        server.stubFor(get("/admin/v2/persistent/public/default/test/subscription/sub/position/1")
                .willReturn(ok().withHeader("x-pulsar-message-id", "1:2")
                        .withHeader("x-pulsar-property", "{\"myKey\":\"myValue\"}")
                        .withBody("payload")));

        @Cleanup
        PulsarAdminImpl admin = new PulsarAdminImpl(server.baseUrl(), new ClientConfigurationData(), null);
        assertThat(admin.topics().peekMessages("persistent://public/default/test", "sub", 1))
                .singleElement().satisfies(message -> assertThat(message.getProperties())
                        .containsEntry("myKey", "myValue"));
    }

    @Test
    public void testBacklogSizeAndOffloadUseLastChunkPosition() throws Exception {
        @Cleanup("stop")
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        String topic = "persistent://public/default/test-partition-2";
        String path = "/admin/v2/persistent/public/default/test-partition-2";
        var lastChunk = new MessageIdImpl(8, 1, 2);
        var chunked = new ChunkMessageIdImpl(new MessageIdImpl(7, 9, 2), lastChunk);
        var wrapped = TopicMessageId.create(topic, chunked);
        var position = equalToJson(ObjectMapperFactory.getMapper().writer().writeValueAsString(lastChunk));
        server.stubFor(put(path + "/backlogSize").withRequestBody(position).willReturn(okJson("42")));
        server.stubFor(put(path + "/offload").withRequestBody(position).willReturn(noContent()));

        @Cleanup
        PulsarAdminImpl admin = new PulsarAdminImpl(server.baseUrl(), new ClientConfigurationData(), null);
        assertThat(admin.topics().getBacklogSizeByMessageId(topic, chunked)).isEqualTo(42L);
        assertThat(admin.topics().getBacklogSizeByMessageIdAsync(topic, wrapped).get(10, TimeUnit.SECONDS))
                .isEqualTo(42L);
        admin.topics().triggerOffload(topic, chunked);
        admin.topics().triggerOffloadAsync(topic, wrapped).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testNamesWithDotSegmentsAreNotSentAsPathSegments() throws Exception {
        @Cleanup("stop")
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().port(0));
        server.start();
        server.stubFor(any(anyUrl()).willReturn(ok()));

        Authentication auth = mock(Authentication.class);
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());
        conf.setAuthentication(auth);

        @Cleanup
        PulsarAdminImpl admin = new PulsarAdminImpl(conf.getServiceUrl(), conf, null);
        clearInvocations(auth);
        String topic = "topic://public/default/test";

        // requests sent through the Jersey client
        // a whole name of "." or ".." is a dot segment even when encoded as a single path segment
        assertRejected(admin.scalableTopics().createSubscriptionAsync(topic, ".",
                ScalableSubscriptionType.STREAM));
        assertRejected(admin.scalableTopics().deleteSubscriptionAsync(topic, ".."));
        assertRejected(admin.transactions().getPendingAckStatsAsync("persistent://public/default/test",
                "a/..", false));

        // requests built directly with AsyncHttpClient
        assertRejected(admin.functions().putFunctionStateAsync("public", "default", "..",
                FunctionState.builder().key("key").stringValue("value").build()));
        assertRejected(admin.sinks().updateSinkAsync(SinkConfig.builder()
                .tenant("public").namespace(".").name("sink").build(), null));
        Path directory = Files.createTempDirectory("admin-download");
        try {
            Path destination = directory.resolve("function.jar");
            assertRejected(admin.functions().downloadFunctionAsync(destination.toString(), "public", "default",
                    ".."));
            assertThat(destination).doesNotExist();
        } finally {
            Files.deleteIfExists(directory.resolve("function.jar"));
            Files.delete(directory);
        }

        // the asynchronous methods of the Jersey client fail with a PulsarAdminException caused by it
        assertThatThrownBy(() -> admin.scalableTopics().deleteSubscriptionAsync(topic, "..").get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isExactlyInstanceOf(PulsarAdminException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);
        BaseResource resource = (BaseResource) admin.scalableTopics();
        assertThatThrownBy(() -> resource.requestAsync(admin.getRoot().path("a").path("..")).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);

        // the synchronous methods throw it as the cause of a PulsarAdminException
        assertThatThrownBy(() -> admin.scalableTopics().deleteSubscription(topic, ".."))
                .isExactlyInstanceOf(PulsarAdminException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);

        assertThat(server.getAllServeEvents()).as("requests received by the server").isEmpty();
        // the authentication stage does not run for a request that is not sent
        verifyNoInteractions(auth);
    }

    private static void assertRejected(CompletableFuture<?> future) {
        assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("Request path must not contain '.' or '..' segments");
    }

    @SneakyThrows
    private Authentication createAdminAndGetAuth(ClientConfigurationData conf) {
        try (PulsarAdminImpl admin = new PulsarAdminImpl("http://localhost:8080", conf, null)) {
            return admin.auth;
        }
    }
}
