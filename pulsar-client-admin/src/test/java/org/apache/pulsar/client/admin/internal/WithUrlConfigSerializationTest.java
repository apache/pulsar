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

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static org.assertj.core.api.Assertions.assertThat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.util.Map;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.io.SinkConfig;
import org.testng.annotations.Test;

public class WithUrlConfigSerializationTest {

    private static final String TOPIC_PATTERN = "persistent://public/default/input-.*";

    @Test
    public void testWithUrlRequestsWriteRegexPattern() throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        try {
            server.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(204)));
            @Cleanup
            PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(server.baseUrl()).build();

            Map<String, ConsumerConfig> inputSpecs = Map.of(TOPIC_PATTERN,
                    ConsumerConfig.builder().isRegexPattern(true).build());
            FunctionConfig functionConfig = FunctionConfig.builder()
                    .tenant("tenant").namespace("ns").name("function")
                    .inputSpecs(inputSpecs)
                    .build();
            admin.functions().createFunctionWithUrl(functionConfig, "file:///tmp/function.jar");

            SinkConfig sinkConfig = SinkConfig.builder()
                    .tenant("tenant").namespace("ns").name("sink")
                    .inputSpecs(inputSpecs)
                    .build();
            admin.sinks().createSinkWithUrl(sinkConfig, "file:///tmp/sink.nar");
            admin.sinks().updateSinkWithUrl(sinkConfig, "file:///tmp/sink.nar");

            assertThat(server.getAllServeEvents()).hasSize(3).allSatisfy(event -> {
                String body = event.getRequest().getBodyAsString();
                assertThat(body).contains("\"regexPattern\":true").doesNotContain("isRegexPattern");
            });
        } finally {
            server.stop();
        }
    }
}
