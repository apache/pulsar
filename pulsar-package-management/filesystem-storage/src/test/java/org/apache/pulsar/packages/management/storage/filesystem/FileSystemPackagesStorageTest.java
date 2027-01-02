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
package org.apache.pulsar.packages.management.storage.filesystem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import lombok.CustomLog;
import org.apache.commons.lang3.RandomUtils;
import org.apache.pulsar.packages.management.core.PackagesManagement;
import org.apache.pulsar.packages.management.core.PackagesStorage;
import org.apache.pulsar.packages.management.core.PackagesStorageProvider;
import org.apache.pulsar.packages.management.core.common.PackageMetadata;
import org.apache.pulsar.packages.management.core.common.PackageName;
import org.apache.pulsar.packages.management.core.exceptions.PackagesManagementException.NotFoundException;
import org.apache.pulsar.packages.management.core.impl.DefaultPackagesStorageConfiguration;
import org.apache.pulsar.packages.management.core.impl.PackagesManagementImpl;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@CustomLog
public class FileSystemPackagesStorageTest {
    private PackagesStorage storage;
    private Path storagePath;

    @BeforeMethod()
    public void setup() throws Exception {
        this.storagePath = Files.createTempDirectory("package-storage-test");
        log.info().attr("storagePath", storagePath).log("Test using storage path");

        PackagesStorageProvider provider = PackagesStorageProvider
            .newProvider(FileSystemPackagesStorageProvider.class.getName());
        DefaultPackagesStorageConfiguration configuration = new DefaultPackagesStorageConfiguration();
        configuration.setProperty("STORAGE_PATH", storagePath.toString());
        storage = provider.getStorage(configuration);
        storage.initialize();
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        if (storage != null) {
            storage.closeAsync().get();
        }

        MoreFiles.deleteRecursively(storagePath, RecursiveDeleteOption.ALLOW_INSECURE);
    }

    @Test(timeOut = 60000)
    public void testReadWriteOperations() throws ExecutionException, InterruptedException {
        String testData = "test-data";
        ByteArrayInputStream testDataStream = new ByteArrayInputStream(testData.getBytes(StandardCharsets.UTF_8));
        String testPath = "test-read-write";

        // write some data to the package
        storage.writeAsync(testPath, testDataStream).get();

        // read the data from the package
        ByteArrayOutputStream readData = new ByteArrayOutputStream();
        storage.readAsync(testPath, readData).get();
        String readResult = new String(readData.toByteArray(), StandardCharsets.UTF_8);

        assertEquals(testData, readResult);
    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 60000)
    public void testReadWriteLargeDataOperations() throws ExecutionException, InterruptedException {
        byte[] data = RandomUtils.nextBytes(8192 * 3 + 4096);
        ByteArrayInputStream testDataStream = new ByteArrayInputStream(data);
        String testPath = "test-large-read-write";

        // write some data to the package
        storage.writeAsync(testPath, testDataStream).get();

        // read the data from the package
        ByteArrayOutputStream readData = new ByteArrayOutputStream();
        storage.readAsync(testPath, readData).get();
        byte[] readResult = readData.toByteArray();

        assertEquals(data, readResult);
    }

    @Test(timeOut = 60000)
    public void testReadNonExistentData() {
        String testPath = "non-existent-path";
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

        try {
            storage.readAsync(testPath, outputStream).join();
        } catch (CompletionException e) {
            assertEquals(e.getCause().getClass(), FileNotFoundException.class);
        }
    }

    @Test(timeOut = 60000)
    public void testListOperation() throws ExecutionException, InterruptedException {
        // write the data to different path
        String rootPath = "pulsar";
        String testData = "test-data";
        ByteArrayInputStream inputStream = new ByteArrayInputStream(testData.getBytes(StandardCharsets.UTF_8));

        List<String> writePaths = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String path = "test-" + i;
            writePaths.add(path);
            storage.writeAsync(rootPath + "/" + path, inputStream).get();
        }

        // list all path under the root path
        List<String> paths = storage.listAsync(rootPath).get();

        // verify the paths number
        assertEquals(paths.size(), writePaths.size());
        paths.forEach(p -> writePaths.remove(p));
        assertEquals(writePaths.size(), 0);

        // list non-existent path
        assertTrue(storage.listAsync("non-existent").get().isEmpty());
    }

    @Test(timeOut = 60000)
    public void testDeleteOperation() throws ExecutionException, InterruptedException {
        String testPath = "test-delete-path";
        String testData = "test-data";
        ByteArrayInputStream inputStream = new ByteArrayInputStream(testData.getBytes(StandardCharsets.UTF_8));

        // write the data to the test path
        storage.writeAsync(testPath, inputStream).get();

        // list path should have one file
        List<String> paths = storage.listAsync("").get();
        assertEquals(paths.size(), 1);
        assertEquals(paths.get(0), testPath);

        // delete the path
        storage.deleteAsync(testPath).get();

        // list again and not file under the path
        paths = storage.listAsync("").get();
        assertEquals(paths.size(), 0);


        // delete non-existent path
        try {
            storage.deleteAsync("non-existent").join();
            fail("should throw exception");
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), IOException.class);
        }
    }

    @Test(timeOut = 60000)
    public void testDeleteMissingPackage() throws Exception {
        PackagesManagementImpl management = new PackagesManagementImpl();
        management.initialize(storage);
        PackageName uploaded = PackageName.get("function://public/default/example-package@v1");
        PackageName missing = PackageName.get("function://public/default/example-package@v2");

        ExecutionException missingPackage =
                expectThrows(ExecutionException.class, () -> management.delete(uploaded).get());
        assertTrue(missingPackage.getCause() instanceof NotFoundException, missingPackage.toString());

        management.upload(uploaded, PackageMetadata.builder().build(), new ByteArrayInputStream(new byte[0])).get();
        ExecutionException missingVersion =
                expectThrows(ExecutionException.class, () -> management.delete(missing).get());
        assertTrue(missingVersion.getCause() instanceof NotFoundException, missingVersion.toString());
        management.delete(uploaded).get();
    }

    @Test(timeOut = 60000)
    public void testRetryAfterPackageDataDeletionFails() throws Exception {
        PackagesManagementImpl management = new PackagesManagementImpl();
        management.initialize(storage);
        PackageName name = PackageName.get("function://public/default/example-package@v1");
        String dataPath = name.toRestPath() + storage.dataPath();

        // A non-empty directory at the data path makes the filesystem reject its deletion.
        storage.writeAsync(dataPath + "/child", new ByteArrayInputStream(new byte[0])).get();
        storage.writeAsync(name.toRestPath() + "/meta", new ByteArrayInputStream(new byte[0])).get();
        ExecutionException error = expectThrows(ExecutionException.class, () -> management.delete(name).get());
        assertTrue(error.getCause() instanceof IOException, error.toString());
        assertFalse(storage.existAsync(name.toRestPath() + "/meta").get());

        storage.deleteAsync(dataPath + "/child").get();
        management.delete(name).get();
        assertFalse(storage.existAsync(dataPath).get());
    }

    @Test(timeOut = 60000)
    public void testDeleteMissingPackageVersionDoesNotCreateIt() throws IOException {
        PackagesManagement packages = new PackagesManagementImpl();
        packages.initialize(storage);
        PackageName missingVersion = PackageName.get("function://example-tenant/example-namespace/example-package@v2");
        PackageName uploadedVersion = PackageName.get("function://example-tenant/example-namespace/example-package@v1");
        try {
            assertThatThrownBy(() -> packages.delete(missingVersion).join())
                    .isInstanceOf(CompletionException.class).hasCauseInstanceOf(NotFoundException.class);
            assertThat(packages.list(missingVersion).join()).isEmpty();

            byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
            packages.upload(uploadedVersion, PackageMetadata.builder().build(), new ByteArrayInputStream(data)).join();
            assertThat(packages.list(uploadedVersion).join()).containsExactly("v1");
            ByteArrayOutputStream downloaded = new ByteArrayOutputStream();
            packages.download(uploadedVersion, downloaded).join();
            assertThat(downloaded.toByteArray()).isEqualTo(data);
        } finally {
            Path typeDirectory = storagePath.resolve("function");
            if (Files.exists(typeDirectory)) {
                MoreFiles.deleteRecursively(typeDirectory, RecursiveDeleteOption.ALLOW_INSECURE);
            }
        }
    }

    @Test(timeOut = 60000)
    public void testExistOperation() throws ExecutionException, InterruptedException {
        Boolean exist = storage.existAsync("test-path").get();
        assertFalse(exist);

        storage.writeAsync("test-path", new ByteArrayInputStream("test".getBytes())).get();

        exist = storage.existAsync("test-path").get();
        assertTrue(exist);
    }

    @Test(timeOut = 60000)
    public void testExistAndListPropagateStorageErrors() throws Exception {
        if (!FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            throw new SkipException("Requires POSIX file permissions");
        }
        storage.writeAsync("restricted/test", new ByteArrayInputStream("test".getBytes())).get();
        Path restrictedDir = storagePath.resolve("restricted");
        Set<PosixFilePermission> originalPermissions = Files.getPosixFilePermissions(restrictedDir);
        try {
            Files.setPosixFilePermissions(restrictedDir, PosixFilePermissions.fromString("---------"));
            if (Files.isReadable(restrictedDir)) {
                throw new SkipException("File permissions are not enforced for the current user");
            }

            try {
                storage.existAsync("restricted/test").get();
                fail("should throw exception");
            } catch (ExecutionException e) {
                assertThat(e.getCause()).isInstanceOf(AccessDeniedException.class);
            }

            try {
                storage.listAsync("restricted").get();
                fail("should throw exception");
            } catch (ExecutionException e) {
                assertThat(e.getCause()).isInstanceOf(AccessDeniedException.class);
            }
        } finally {
            Files.setPosixFilePermissions(restrictedDir, originalPermissions);
        }
    }

    @Test(timeOut = 60000)
    public void testPathOutsideStorageRootIsRejected() throws Exception {
        Path siblingPath = storagePath.resolveSibling(storagePath.getFileName() + "_sibling");
        String siblingRelativePath = "../" + siblingPath.getFileName() + "/data";
        try {
            try {
                storage.writeAsync(siblingRelativePath, new ByteArrayInputStream("test".getBytes())).join();
                fail("should throw exception");
            } catch (CompletionException e) {
                assertEquals(e.getCause().getClass(), IOException.class);
            }
            assertFalse(Files.exists(siblingPath.resolve("data")));

            try {
                storage.existAsync("../outside").join();
                fail("should throw exception");
            } catch (CompletionException e) {
                assertEquals(e.getCause().getClass(), IOException.class);
            }
        } finally {
            Files.deleteIfExists(siblingPath.resolve("data"));
            Files.deleteIfExists(siblingPath);
        }
    }

    @Test(timeOut = 60000)
    public void testNormalizedPathWithinStorageRoot() throws Exception {
        storage.writeAsync("a/b/../c", new ByteArrayInputStream("test".getBytes())).get();
        assertTrue(storage.existAsync("a/c").get());
    }

}
