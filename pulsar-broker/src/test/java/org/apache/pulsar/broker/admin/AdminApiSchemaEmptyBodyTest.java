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

import static org.testng.Assert.assertEquals;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests for apache/pulsar#28063: the schema POST endpoints dereference the request payload without a null check.
 * A request with {@code Content-Type: application/json} and an empty body makes the Jackson provider return a null
 * payload (empty input is accepted by default), and the broker answers HTTP 500 with a NullPointerException instead
 * of a client error. These endpoints must answer 400 Bad Request for an empty body.
 */
@Slf4j
@Test(groups = "broker-admin")
public class AdminApiSchemaEmptyBodyTest extends MockedPulsarServiceBaseTest {

    // branch-4.0 has no SharedPulsarBaseTest: run on a mocked broker with the default namespace instead.
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        setupDefaultTenantAndNamespace();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private String getNamespace() {
        return "public/default";
    }

    private String getWebServiceUrl() {
        return pulsar.getWebServiceAddress();
    }

    @DataProvider(name = "schemaPostEndpoints")
    public static Object[][] schemaPostEndpoints() {
        return new Object[][] {
                { "schema" },
                { "compatibility" },
                { "version" },
        };
    }

    @Test(dataProvider = "schemaPostEndpoints")
    public void testEmptyBodyIsRejectedWithBadRequest(String endpoint) throws Exception {
        String topicLocalName = "empty-body-" + endpoint;
        admin.topics().createNonPartitionedTopic(getNamespace() + "/" + topicLocalName);

        String url = getWebServiceUrl() + "/admin/v2/schemas/" + getNamespace() + "/" + topicLocalName + "/"
                + endpoint;
        // java.net.http.HttpClient is AutoCloseable only from Java 21; this branch compiles for Java 17.
        HttpClient httpClient = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(""))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(response.statusCode(), 400, "POST /admin/v2/schemas/" + getNamespace() + "/" + topicLocalName
                + "/" + endpoint + " with an empty body must be rejected with 400, but the broker answered "
                + response.statusCode() + ": " + response.body());
    }
}
