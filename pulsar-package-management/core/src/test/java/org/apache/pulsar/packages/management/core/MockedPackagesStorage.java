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
package org.apache.pulsar.packages.management.core;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class MockedPackagesStorage implements PackagesStorage {
    private PackagesStorageConfiguration configuration;

    private ConcurrentHashMap<String, byte[]> storage = new ConcurrentHashMap<>();

    MockedPackagesStorage(PackagesStorageConfiguration configuration) {
        this.configuration = configuration;
    }

    @Override
    public void initialize() {

    }

    @Override
    public CompletableFuture<Void> writeAsync(String path, InputStream inputStream) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        runOnIoThread(() -> {
            try {
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                byte[] buffer = new byte[8192];
                int read;
                while ((read = inputStream.read(buffer)) != -1) {
                    baos.write(buffer, 0, read);
                }
                byte[] bytes = baos.toByteArray();
                storage.put(path, bytes);
                future.complete(null);
            } catch (IOException e) {
                future.completeExceptionally(e);
            }
        });
        return future;
    }

    @Override
    public CompletableFuture<Void> readAsync(String path, OutputStream outputStream) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        runOnIoThread(() -> {
            byte[] bytes = storage.get(path);
            if (bytes == null) {
                future.completeExceptionally(
                    new Exception(String.format("Path '%s' does not exist", path)));
                return;
            }
            try {
                outputStream.write(bytes);
                outputStream.flush();
                future.complete(null);
            } catch (IOException e) {
                future.completeExceptionally(e);
            }
        });
        return future;
    }

    /**
     * Runs a task that does blocking stream I/O on a thread of its own, and not on the common pool, where it could
     * hold the only worker.
     */
    private static void runOnIoThread(Runnable task) {
        Thread thread = new Thread(task, "mocked-packages-storage-io");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public CompletableFuture<Void> deleteAsync(String path) {
        storage.remove(path);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<List<String>> listAsync(String path) {
        return CompletableFuture.completedFuture(storage.keySet().stream()
            .filter(s -> s.startsWith(path))
            .map(s -> s.substring(path.length()))
            .map(s -> s.split("/")[1])
            .distinct()
            .collect(Collectors.toList()));
    }

    @Override
    public CompletableFuture<Boolean> existAsync(String path) {
        return CompletableFuture.completedFuture(storage.keySet().stream()
            .filter(s -> s.startsWith(path))
            .collect(Collectors.toList()))
            .thenApply(paths -> !paths.isEmpty());
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        storage.clear();
        return CompletableFuture.completedFuture(null);
    }
}
