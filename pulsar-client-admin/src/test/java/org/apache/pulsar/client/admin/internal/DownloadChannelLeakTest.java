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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.management.UnixOperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.testng.SkipException;
import org.testng.annotations.Test;

/**
 * The admin download methods open the destination {@code FileChannel} before building the request. When the
 * request setup fails synchronously (here: the authentication plugin throws), the channel must be closed
 * instead of being left for a GC cleaner to reclaim.
 */
public class DownloadChannelLeakTest {

    private static final int CALLS = 300;

    private static class FailingAuthentication implements Authentication {
        @Override
        public String getAuthMethodName() {
            return "failing";
        }

        @Override
        @Deprecated
        public AuthenticationDataProvider getAuthData() throws PulsarClientException {
            throw new PulsarClientException("auth plugin failure");
        }

        @Override
        @Deprecated
        public void configure(Map<String, String> authParams) {
        }

        @Override
        public void start() {
        }

        @Override
        public void close() {
        }
    }

    @Test
    public void functionDownloadClosesChannelWhenAuthFails() throws Exception {
        assertNoChannelLeak((admin, file) -> admin.functions()
                .downloadFunctionAsync(file.toString(), "tenant", "ns", "fn"));
    }

    @Test
    public void packageDownloadClosesChannelWhenAuthFails() throws Exception {
        assertNoChannelLeak((admin, file) -> admin.packages()
                .downloadAsync("function://tenant/ns/pkg@v1", file.toString()));
    }

    private static void assertNoChannelLeak(BiFunction<PulsarAdmin, Path, CompletableFuture<Void>> download)
            throws Exception {
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (!(os instanceof UnixOperatingSystemMXBean unixOs)) {
            throw new SkipException("open file descriptor count is not available on this platform");
        }
        Path dir = Files.createTempDirectory("admin-download-leak");
        try (PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:1")
                .authentication(new FailingAuthentication())
                .build()) {
            // Warm up once so lazily opened descriptors (class loading, pools) are not counted.
            awaitAuthFailure(download.apply(admin, dir.resolve("warmup")));

            long before = unixOs.getOpenFileDescriptorCount();
            for (int i = 0; i < CALLS; i++) {
                awaitAuthFailure(download.apply(admin, dir.resolve("file-" + i)));
            }
            long after = unixOs.getOpenFileDescriptorCount();

            assertThat(after - before)
                    .as("open file descriptors after %d failed downloads", CALLS)
                    .isLessThan(CALLS / 10);
        } finally {
            try (Stream<Path> paths = Files.walk(dir)) {
                paths.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static void awaitAuthFailure(CompletableFuture<Void> future) {
        assertThatThrownBy(() -> future.get(30, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(PulsarAdminException.GettingAuthenticationDataException.class);
    }
}
