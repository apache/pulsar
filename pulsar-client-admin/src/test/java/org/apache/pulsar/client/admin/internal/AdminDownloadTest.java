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
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A failed function or package download must not overwrite the destination file.
 */
public class AdminDownloadTest {

    private static final String FUNCTION_PATH = "/admin/v3/functions/download";
    private static final String PACKAGE_PATH = "/admin/v3/packages/function/public/default/fn/v1";

    private WireMockServer server;
    private PulsarAdmin admin;
    private Path directory;

    @BeforeMethod
    public void setUp() throws Exception {
        server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        admin = PulsarAdmin.builder().serviceHttpUrl(server.baseUrl()).build();
        directory = Files.createTempDirectory("admin-download");
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (admin != null) {
            admin.close();
        }
        if (server != null) {
            server.stop();
        }
        deleteRecursively(directory);
    }

    @Test
    public void failedFunctionDownloadPreservesExistingDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(FUNCTION_PATH))
                .willReturn(aResponse().withStatus(404).withBody("function not found")));
        Path destination = directory.resolve("function.jar");
        Files.writeString(destination, "existing");

        assertThatThrownBy(() -> admin.functions().downloadFunction(destination.toString(), "public/default/fn"))
                .isInstanceOf(PulsarAdminException.class);

        assertThat(Files.readString(destination)).isEqualTo("existing");
        assertThat(entries(directory)).containsExactly(destination);
    }

    @Test
    public void failedPackageDownloadPreservesExistingDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(PACKAGE_PATH))
                .willReturn(aResponse().withStatus(404).withBody("package not found")));
        Path destination = directory.resolve("package.jar");
        Files.writeString(destination, "existing");

        assertThatThrownBy(() -> admin.packages().download("function://public/default/fn@v1",
                destination.toString()))
                .isInstanceOf(PulsarAdminException.class);

        assertThat(Files.readString(destination)).isEqualTo("existing");
        assertThat(entries(directory)).containsExactly(destination);
    }

    @Test
    public void failedFunctionDownloadDoesNotCreateDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(FUNCTION_PATH))
                .willReturn(aResponse().withStatus(500).withBody("server error")));
        Path destination = directory.resolve("function.jar");

        assertThatThrownBy(() -> admin.functions().downloadFunction(destination.toString(), "public/default/fn"))
                .isInstanceOf(PulsarAdminException.class);

        assertThat(destination).doesNotExist();
        assertThat(entries(directory)).isEmpty();
    }

    @Test
    public void failedPackageDownloadDoesNotCreateDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(PACKAGE_PATH))
                .willReturn(aResponse().withStatus(500).withBody("server error")));
        Path destination = directory.resolve("package.jar");

        assertThatThrownBy(() -> admin.packages().download("function://public/default/fn@v1",
                destination.toString()))
                .isInstanceOf(PulsarAdminException.class);

        assertThat(destination).doesNotExist();
        assertThat(entries(directory)).isEmpty();
    }

    @Test
    public void successfulFunctionDownloadReplacesExistingDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(FUNCTION_PATH))
                .willReturn(aResponse().withStatus(200).withBody("new content")));
        Path destination = directory.resolve("nested").resolve("function.jar");
        Files.createDirectories(destination.getParent());
        Files.writeString(destination, "old content");

        admin.functions().downloadFunction(destination.toString(), "public/default/fn");

        assertThat(Files.readString(destination)).isEqualTo("new content");
        assertThat(entries(destination.getParent())).containsExactly(destination);
    }

    @Test
    public void successfulPackageDownloadCreatesDestination() throws Exception {
        server.stubFor(get(urlPathEqualTo(PACKAGE_PATH))
                .willReturn(aResponse().withStatus(200).withBody("new content")));
        Path destination = directory.resolve("nested").resolve("package.jar");

        admin.packages().download("function://public/default/fn@v1", destination.toString());

        assertThat(Files.readString(destination)).isEqualTo("new content");
        assertThat(entries(destination.getParent())).containsExactly(destination);
    }

    private static List<Path> entries(Path dir) throws IOException {
        try (Stream<Path> paths = Files.list(dir)) {
            return paths.sorted().toList();
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        List<Path> paths;
        try (Stream<Path> walk = Files.walk(root)) {
            paths = walk.sorted(Comparator.reverseOrder()).toList();
        }
        for (Path path : paths) {
            Files.deleteIfExists(path);
        }
    }
}
