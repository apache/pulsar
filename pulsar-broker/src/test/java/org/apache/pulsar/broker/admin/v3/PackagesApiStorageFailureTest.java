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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.fail;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.packages.management.core.PackagesStorage;
import org.apache.pulsar.packages.management.core.PackagesStorageConfiguration;
import org.apache.pulsar.packages.management.core.PackagesStorageProvider;
import org.apache.pulsar.packages.management.core.common.PackageMetadata;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PackagesApiStorageFailureTest extends MockedPulsarServiceBaseTest {

    public static class FailingPackagesStorageProvider implements PackagesStorageProvider {
        @Override
        public PackagesStorage getStorage(PackagesStorageConfiguration config) {
            return new FailingPackagesStorage();
        }
    }

    private static class FailingPackagesStorage implements PackagesStorage {
        private static <T> CompletableFuture<T> fail() {
            return CompletableFuture.failedFuture(new IOException("Packages storage is unavailable"));
        }

        @Override
        public void initialize() {
        }

        @Override
        public CompletableFuture<Void> writeAsync(String path, InputStream inputStream) {
            return fail();
        }

        @Override
        public CompletableFuture<Void> readAsync(String path, OutputStream outputStream) {
            return fail();
        }

        @Override
        public CompletableFuture<Void> deleteAsync(String path) {
            return fail();
        }

        @Override
        public CompletableFuture<List<String>> listAsync(String path) {
            return fail();
        }

        @Override
        public CompletableFuture<Boolean> existAsync(String path) {
            return fail();
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public String dataPath() {
            return "/data";
        }
    }

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setEnablePackagesManagement(true);
        conf.setPackagesManagementStorageProvider(FailingPackagesStorageProvider.class.getName());
        super.internalSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60000)
    public void testStorageFailureReturnsServerError() throws Exception {
        String packageName = "function://public/default/test@v1";

        try {
            admin.packages().getMetadata(packageName);
            fail("should throw server error");
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 500);
        }

        try {
            admin.packages().updateMetadata(packageName, PackageMetadata.builder().description("test").build());
            fail("should throw server error");
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 500);
        }

        Path tempDir = Files.createTempDirectory("package-storage-error-test");
        try {
            try {
                admin.packages().download(packageName, tempDir.resolve("unknown").toString());
                fail("should throw server error");
            } catch (PulsarAdminException e) {
                assertEquals(e.getStatusCode(), 500);
            }
        } finally {
            Files.deleteIfExists(tempDir.resolve("unknown"));
            Files.deleteIfExists(tempDir);
        }

        try {
            admin.packages().listPackageVersions(packageName);
            fail("should throw server error");
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 500);
        }

        try {
            admin.packages().listPackages("function", "public/default");
            fail("should throw server error");
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 500);
        }
    }
}
