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
package org.apache.pulsar.broker.web;

import static org.assertj.core.api.Assertions.assertThat;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PathSegmentValidationHandlerTest {

    private Server server;
    private HttpClient httpClient;
    private String baseUrl;

    @BeforeClass
    public void setup() throws Exception {
        server = new Server();
        HttpConfiguration httpConfig = new HttpConfiguration();
        httpConfig.setUriCompliance(PathSegmentValidationHandler.URI_COMPLIANCE);
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(httpConfig));
        connector.setPort(0);
        server.addConnector(connector);
        // responds with the path as received, so that the test can check what the client sent
        server.setHandler(new PathSegmentValidationHandler(new Handler.Abstract() {
            @Override
            public boolean handle(Request request, Response response, Callback callback) {
                response.write(true, StandardCharsets.UTF_8.encode(request.getHttpURI().getPath()), callback);
                return true;
            }
        }));
        server.start();
        baseUrl = "http://localhost:" + connector.getLocalPort();
        httpClient = HttpClient.newHttpClient();
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        if (httpClient != null) {
            httpClient.close();
        }
        if (server != null) {
            server.stop();
        }
    }

    @DataProvider
    public static Object[][] pathsWithDotSegments() {
        return new Object[][]{
                {"/admin/v2/a/../b"},
                {"/admin/v2/a/./b"},
                {"/admin/v2/a/.."},
                {"/admin/v2/a/."},
                {"/./admin/v2/a"},
                {"/admin/v2/a/%2e%2e/b"},
                {"/admin/v2/a/%2E%2E/b"},
                {"/admin/v2/a/.%2e/b"},
                {"/admin/v2/a/%2e./b"},
                {"/admin/v2/a/%2e/b"},
                {"/admin/v2/a/%2e%2e"},
                {"/admin/v2/a/..;x/b"},
        };
    }

    @Test(dataProvider = "pathsWithDotSegments")
    public void testRequestWithDotSegmentIsRejected(String path) throws Exception {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as(path).isEqualTo(400);
    }

    @DataProvider
    public static Object[][] pathsWithoutDotSegments() {
        return new Object[][]{
                {"/admin/v2/a/b"},
                {"/admin/v2/a.b/c"},
                {"/admin/v2/a/.b"},
                {"/admin/v2/a/b."},
                {"/admin/v2/a/..b"},
                {"/admin/v2/a/b.."},
                {"/admin/v2/a/..."},
                {"/admin/v2/a%2Fb/c"},
                {"/admin/v2/a%2e%2eb/c"},
                {"/admin/v2/a/%2e%2e%2Fb"},
                {"/admin/v2/a/"},
        };
    }

    @Test(dataProvider = "pathsWithoutDotSegments")
    public void testRequestWithoutDotSegmentIsAccepted(String path) throws Exception {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as(path).isEqualTo(200);
        assertThat(response.body()).isEqualTo(path);
    }

    @Test
    public void testContainsDotSegment() {
        assertThat(PathSegmentValidationHandler.containsDotSegment(null)).isFalse();
        assertThat(PathSegmentValidationHandler.containsDotSegment("")).isFalse();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/")).isFalse();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/b")).isFalse();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a.b/.c/d./..e/f../...")).isFalse();
        assertThat(PathSegmentValidationHandler.containsDotSegment(".")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("..")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/.")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/..")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/./b")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/../b")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/.")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/..")).isTrue();
        assertThat(PathSegmentValidationHandler.containsDotSegment("/a/../")).isTrue();
    }

    private HttpResponse<String> get(String path) throws Exception {
        // java.net.http.HttpClient sends the path as given, without removing dot segments
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(30)).GET().build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
