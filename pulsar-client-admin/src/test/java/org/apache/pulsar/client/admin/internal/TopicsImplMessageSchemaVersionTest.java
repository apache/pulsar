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
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static org.assertj.core.api.Assertions.assertThat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TopicsImplMessageSchemaVersionTest {
    private static final String TOPIC = "persistent://tenant/namespace/topic";

    private WireMockServer server;

    @BeforeClass(alwaysRun = true)
    void beforeClass() {
        server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
    }

    @AfterClass(alwaysRun = true)
    void afterClass() {
        if (server != null) {
            server.stop();
        }
    }

    @AfterMethod(alwaysRun = true)
    void resetAllMocks() {
        server.resetAll();
    }

    @DataProvider
    public Object[][] schemaVersionHeaders() {
        return new Object[][] {
                {"X-Pulsar-Base64-schema-version"},
                {"X-Pulsar-Base64-schema-version-b64encoded"},
        };
    }

    @Test(dataProvider = "schemaVersionHeaders")
    @SuppressWarnings("deprecation")
    public void testSchemaVersionFromAdminMessageApis(String header) throws Exception {
        byte[] payload = "value".getBytes(StandardCharsets.UTF_8);
        byte[] expectedSchemaVersion = new LongSchemaVersion(7).bytes();
        server.stubFor(get(anyUrl()).willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/octet-stream")
                .withHeader("X-Pulsar-Message-ID", "1:1")
                .withHeader(header, Base64.getEncoder().encodeToString(expectedSchemaVersion))
                .withBody(payload)));

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:" + server.port())
                .build();

        Message<byte[]> peeked = admin.topics().peekMessages(TOPIC, "sub", 1).get(0);
        assertThat(peeked.getSchemaVersion()).isEqualTo(expectedSchemaVersion);
        assertThat(peeked.getData()).isEqualTo(payload);

        Message<byte[]> byId = admin.topics().getMessageById(TOPIC, 1, 1);
        assertThat(byId.getSchemaVersion()).isEqualTo(expectedSchemaVersion);
        assertThat(byId.getData()).isEqualTo(payload);

        Message<byte[]> examined = admin.topics().examineMessage(TOPIC, "earliest", 1);
        assertThat(examined.getSchemaVersion()).isEqualTo(expectedSchemaVersion);
        assertThat(examined.getData()).isEqualTo(payload);
    }
}
