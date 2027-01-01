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
package org.apache.pulsar.functions.worker;

import static org.assertj.core.api.Assertions.assertThat;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.functions.proto.FunctionDetails.ComponentType;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PackageUrlValidatorTest {

    private Path baseDirectory;

    @BeforeMethod
    public void setup() throws IOException {
        baseDirectory = Files.createTempDirectory("package-url-validator").toRealPath();
        Files.createDirectories(baseDirectory.resolve("functions"));
        Files.createDirectories(baseDirectory.resolve("connectors"));
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws IOException {
        FileUtils.deleteDirectory(baseDirectory.toFile());
    }

    private PackageUrlValidator createValidator(String... additionalPatterns) {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setFunctionsDirectory(baseDirectory.resolve("functions").toString());
        workerConfig.setConnectorsDirectory(baseDirectory.resolve("connectors").toString());
        workerConfig.setEnableReferencingFunctionsDirectoryFiles(true);
        workerConfig.setEnableReferencingConnectorDirectoryFiles(true);
        workerConfig.setAdditionalEnabledFunctionsUrlPatterns(List.of(additionalPatterns));
        workerConfig.setAdditionalEnabledConnectorUrlPatterns(List.of(additionalPatterns));
        return new PackageUrlValidator(workerConfig);
    }

    @DataProvider
    public Object[][] componentTypes() {
        return new Object[][] {{ComponentType.FUNCTION}, {ComponentType.SOURCE}, {ComponentType.SINK}, {null}};
    }

    @DataProvider
    public Object[][] componentTypesAndDirectories() {
        return new Object[][] {
                {ComponentType.FUNCTION, "functions"},
                {ComponentType.SOURCE, "connectors"},
                {ComponentType.SINK, "connectors"},
                {null, "functions"},
                {null, "connectors"}
        };
    }

    @Test(dataProvider = "componentTypesAndDirectories")
    public void testFileInDirectory(ComponentType componentType, String directoryName) throws IOException {
        PackageUrlValidator validator = createValidator();
        Path directory = baseDirectory.resolve(directoryName);
        Path linkedDirectory = Files.createDirectories(baseDirectory.resolve("shared/packages"));
        Files.createSymbolicLink(directory.resolve("linked"), linkedDirectory);

        for (String prefix : List.of("file:", "file://")) {
            String baseUrl = prefix + baseDirectory.toUri().getRawPath();
            String directoryUrl = baseUrl + directoryName;
            assertThat(List.of("/package.jar", "/./package.jar", "//package.jar", "/my%20package.jar",
                    "/package..jar", "/..package.jar", "/v1../package.jar", "/linked/package.jar"))
                    .allMatch(path -> validator.isValidPackageUrl(componentType, directoryUrl + path));
            assertThat(List.of("/../package.jar", "/linked/../package.jar", "/linked/%2e%2e/package.jar",
                    "/linked/.%2E/package.jar", "/linked/..%2Fpackage.jar", "/linked%2fpackage.jar",
                    "/linked%5cpackage.jar", "/sub/../package.jar", "/linked/.."))
                    .noneMatch(path -> validator.isValidPackageUrl(componentType, directoryUrl + path));
            assertThat(validator.isValidPackageUrl(componentType, baseUrl + "package.jar")).isFalse();
        }
    }

    @Test(dataProvider = "componentTypes")
    public void testFileUrlPattern(ComponentType componentType) {
        PackageUrlValidator validator = createValidator("file:/+opt/packages/.*", "file:/+opt/single/[^/]+");

        assertThat(List.of("file:/opt/packages/package.jar", "file:///opt/packages/sub/package.jar",
                "file:/opt/packages/my%20package.jar", "file:/opt/packages/package..jar",
                "file:/opt/single/package.jar"))
                .allMatch(url -> validator.isValidPackageUrl(componentType, url));
        assertThat(List.of("file:/opt/other/package.jar", "file:/opt/packages/../other/package.jar",
                "file:/opt/packages/%2e%2e/other/package.jar", "file:///opt/packages/%2E./other/package.jar",
                "file:/opt/packages/..%2fother/package.jar", "file:/opt/other%2fsub/../../packages/package.jar",
                "file:/opt/packages/sub/../package.jar", "file:/opt/single/sub%2Fpackage.jar"))
                .noneMatch(url -> validator.isValidPackageUrl(componentType, url));
    }

    @Test(dataProvider = "componentTypes")
    public void testFileUrlWithOtherComponentsThanPathIsNotValid(ComponentType componentType) {
        PackageUrlValidator validator = createValidator("file:/+opt/packages/.*\\.jar");

        assertThat(validator.isValidPackageUrl(componentType, "file:///opt/packages/package.jar")).isTrue();
        assertThat(List.of("file://opt/packages/package.jar", "file:/opt/packages/package?name=.jar",
                "file:/opt/packages/package#name.jar"))
                .noneMatch(url -> validator.isValidPackageUrl(componentType, url));
    }

    @Test(dataProvider = "componentTypes")
    public void testHttpUrlPattern(ComponentType componentType) {
        PackageUrlValidator validator = createValidator("https?://localhost/releases/.*");

        assertThat(List.of("http://localhost/releases/package.jar", "https://localhost/releases/v1/package.jar",
                "http://localhost/releases/group%2Fname/package.jar",
                "http://localhost/releases/package.jar?version=../1"))
                .allMatch(url -> validator.isValidPackageUrl(componentType, url));
        assertThat(List.of("http://localhost/other/package.jar", "http://localhost/releases/../other/package.jar",
                "http://localhost/releases/%2e%2e/other/package.jar",
                "http://localhost/releases/.%2f../../other/package.jar",
                "http://localhost/releases/..%5Cother/package.jar",
                "http://localhost/releases/v2/../v1/package.jar", "http://localhost/other/../releases/package.jar"))
                .noneMatch(url -> validator.isValidPackageUrl(componentType, url));
    }

    @Test(dataProvider = "componentTypes")
    public void testUrlWithoutHierarchicalPathIsNotValid(ComponentType componentType) {
        PackageUrlValidator validator = createValidator("file:.*", "http:.*");

        assertThat(List.of("http:package.jar", "file:package.jar", "file:../package.jar"))
                .noneMatch(url -> validator.isValidPackageUrl(componentType, url));
    }
}
