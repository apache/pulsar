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

import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.packages.management.core.MockedPackagesStorageProvider;
import org.apache.pulsar.packages.management.core.common.PackageMetadata;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PackagesApiTest extends MockedPulsarServiceBaseTest {

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setEnablePackagesManagement(true);
        conf.setPackagesManagementStorageProvider(MockedPackagesStorageProvider.class.getName());
        super.internalSetup();
        setupDefaultTenantAndNamespace();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testRepeatUploadThrowConflictException() throws Exception {
        // create a temp file for testing
        File file = File.createTempFile("package-api-test", ".package");

        // testing upload api
        String packageName = "function://public/default/test@v1";
        PackageMetadata originalMetadata = PackageMetadata.builder().description("test").build();
        admin.packages().upload(originalMetadata, packageName, file.getPath());
        try {
            admin.packages().upload(originalMetadata, packageName, file.getPath());
            fail();
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 409);
        }
    }

    @DataProvider
    public static Object[][] tenantExists() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "tenantExists", timeOut = 60000)
    public void testUploadRequiresExistingNamespace(boolean tenantExists) throws Exception {
        String tenant = tenantExists ? "public" : "package-tenant";
        String namespace = tenant + "/package-namespace";
        String packageName = "function://" + namespace + "/test@v1";

        Path file = Files.createTempFile("package-api-test", ".package");
        try {
            PackageMetadata metadata = PackageMetadata.builder().description("test").build();
            Throwable uploadError = catchThrowable(
                    () -> admin.packages().upload(metadata, packageName, file.toString()));

            if (!tenantExists) {
                admin.tenants().createTenant(tenant, createDefaultTenantInfo());
            }
            admin.namespaces().createNamespace(namespace);
            List<String> packages = admin.packages().listPackages("function", namespace);
            assertSoftly(softly -> {
                softly.assertThat(uploadError).as("upload error")
                        .isInstanceOf(PulsarAdminException.NotFoundException.class);
                softly.assertThat(packages).as("packages after creating the namespace").isEmpty();
            });
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @Test(timeOut = 60000)
    public void testPackagesOperations() throws Exception {
        // create a temp file for testing

        File file = File.createTempFile("package-api-test", ".package");

        // testing upload api
        String packageName = "function://public/default/test@v1";
        PackageMetadata originalMetadata = PackageMetadata.builder().description("test").build();
        admin.packages().upload(originalMetadata, packageName, file.getPath());

        // testing download api
        String downloadPath = new File(file.getParentFile(), "package-api-test-download.package").getPath();
        admin.packages().download(packageName, downloadPath);
        File downloadFile = new File(downloadPath);
        assertTrue(downloadFile.exists());
        downloadFile.delete();

        // testing list packages api
        List<String> packages = admin.packages().listPackages("function", "public/default");
        assertEquals(packages.size(), 1);
        assertEquals(packages.get(0), "test");

        // testing list versions api
        List<String> versions = admin.packages().listPackageVersions(packageName);
        assertEquals(versions.size(), 1);
        assertEquals(versions.get(0), "v1");

        // testing get packages api
        PackageMetadata metadata = admin.packages().getMetadata(packageName);
        assertEquals(metadata.getDescription(), originalMetadata.getDescription());
        assertNull(metadata.getContact());
        assertTrue(metadata.getModificationTime() > 0);
        assertTrue(metadata.getCreateTime() > 0);
        assertNull(metadata.getProperties());

        // testing update package metadata api
        PackageMetadata updatedMetadata = originalMetadata;
        updatedMetadata.setContact("test@apache.org");
        updatedMetadata.setProperties(Collections.singletonMap("key", "value"));
        admin.packages().updateMetadata(packageName, updatedMetadata);

        PackageMetadata getUpdatedMetadata = admin.packages().getMetadata(packageName);
        assertEquals(getUpdatedMetadata.getDescription(), updatedMetadata.getDescription());
        assertEquals(getUpdatedMetadata.getContact(), updatedMetadata.getContact());
        assertEquals(getUpdatedMetadata.getProperties(), updatedMetadata.getProperties());
    }

    @Test(timeOut = 60000)
    public void testPackagesWithEscapedNames() throws Exception {
        File file = File.createTempFile("package-api-test", ".package");
        List<String> names = List.of("a b", "a%b", "a<b", "a%20b", "a+b");
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            String version = "v" + i;
            String packageName = "function://public/default/" + name + "@" + version;
            admin.packages().upload(PackageMetadata.builder().description(name).build(), packageName, file.getPath());
            assertEquals(admin.packages().getMetadata(packageName).getDescription(), name);
            assertEquals(admin.packages().listPackageVersions(packageName), List.of(version));
        }
        List<String> packages = admin.packages().listPackages("function", "public/default");
        assertEquals(packages.size(), names.size());
        assertTrue(packages.containsAll(names), "Expected unescaped package names but got " + packages);
    }

    @Test(timeOut = 60000)
    public void testPackagesOperationsFailed() throws IOException {
        String unknownPackageName = "function://public/default/unknown@v1";
        PulsarAdminException deleteError =
                expectThrows(PulsarAdminException.class, () -> admin.packages().delete(unknownPackageName));
        assertEquals(deleteError.getStatusCode(), 404);

        // download a non-existent package should return not found exception
        Path tmp = Files.createTempDirectory("package-test-tmp");
        try {
            admin.packages().download(unknownPackageName, tmp.toAbsolutePath() + "/unknown");
            fail("should throw 404 error");
        } catch (PulsarAdminException e) {
            assertEquals(404, e.getStatusCode());
        } finally {
            Files.walk(tmp).sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.delete(p);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }

        // get the metadata of a non-existent package should return not found exception
        try {
            admin.packages().getMetadata(unknownPackageName);
            fail("should throw 404 error");
        } catch (PulsarAdminException e) {
            assertEquals(404, e.getStatusCode());
        }

        // update the metadata of a non-existent package should return not found exception
        try {
            admin.packages().updateMetadata(unknownPackageName,
                PackageMetadata.builder().description("unknown").build());
            fail("should throw 404 error");
        } catch (PulsarAdminException e) {
            assertEquals(404, e.getStatusCode());
        }

        // list all the packages in a non-existent namespace should return not found exception
        try {
            List<String> packagesName = admin.packages().listPackages("function", "unknown/unknown");
            assertEquals(packagesName.size(), 0);
        } catch (PulsarAdminException e) {
            fail("should not throw any exception");
        }

        // list all the versions of a non-existent package should return not found exception
        try {
            List<String> versions = admin.packages().listPackageVersions(unknownPackageName);
            assertEquals(versions.size(), 0);
        } catch (PulsarAdminException e) {
            fail("should not throw any exception");
        }

        // list all the packages with an invalid type should return the precondition failed exception
        try {
            List<String> packagesName = admin.packages().listPackages("invalid", "unknown/unknown");
            fail("should throw precondition exception");
        } catch (PulsarAdminException e) {
            assertEquals(412, e.getStatusCode());
        }
    }

    @DataProvider(name = "invalidPackagePaths")
    public static Object[][] invalidPackagePaths() {
        return new Object[][]{
            // dot segments are rejected by the web server before the request reaches the resource
            {"GET", "function/public/default/test/%2E%2E/metadata", 400},
            {"GET", "function/public/default/test/%2E/metadata", 400},
            {"GET", "function/public/default/%2E%2E/v1/metadata", 400},
            {"GET", "function/public/default/test/v%5C1/metadata", 412},
            {"GET", "function/public/default/test/%2E%2E", 400},
            {"GET", "function/public/default/%2E%2E", 400},
            {"GET", "function/public/%2E%2E", 400},
            {"GET", "function/public/%2E", 400},
            {"GET", "function/public/n%5Cs", 412},
            {"DELETE", "function/public/default/test/%2E%2E", 400},
        };
    }

    @Test(timeOut = 60000, dataProvider = "invalidPackagePaths")
    public void testInvalidPackagePathIsRejected(String method, String path, int expectedStatus) throws Exception {
        // use a plain HTTP client so that the request is not validated on the client side
        URI uri = URI.create(brokerUrl.toString().replaceAll("/$", "") + "/admin/v3/packages/" + path);
        HttpRequest request = HttpRequest.newBuilder(uri)
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(response.statusCode(), expectedStatus,
                "Unexpected response for " + method + " " + uri + ": " + response.body());
    }
}
