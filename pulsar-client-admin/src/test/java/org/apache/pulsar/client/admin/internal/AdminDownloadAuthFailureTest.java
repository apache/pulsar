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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.testng.annotations.Test;

/**
 * A download whose request cannot be built, because the authentication plugin fails, must not open the destination
 * file: nothing would close it.
 */
public class AdminDownloadAuthFailureTest {

    private static class FailingAuthentication implements Authentication {

        @Override
        public String getAuthMethodName() {
            return "failing";
        }

        @Override
        @Deprecated
        public AuthenticationDataProvider getAuthData() throws PulsarClientException {
            throw new PulsarClientException("cannot read the credentials");
        }

        @Override
        @Deprecated
        public void configure(Map<String, String> authParams) {
        }

        @Override
        public void start() throws PulsarClientException {
        }

        @Override
        public void close() {
        }
    }

    private static PulsarAdmin admin() throws PulsarClientException {
        return PulsarAdmin.builder()
                .serviceHttpUrl("http://broker.example:8080")
                .authentication(new FailingAuthentication())
                .build();
    }

    @Test
    public void functionDownloadDoesNotOpenTheFileWhenAuthenticationFails() throws Exception {
        Path destination = Files.createTempDirectory("function-download").resolve("function.jar");
        try (PulsarAdmin admin = admin()) {
            assertThatThrownBy(() -> admin.functions().downloadFunction(destination.toString(), "public/default/fn"))
                    .isInstanceOf(PulsarAdminException.GettingAuthenticationDataException.class);
        }
        assertThat(destination).doesNotExist();
    }

    @Test
    public void packageDownloadDoesNotOpenTheFileWhenAuthenticationFails() throws Exception {
        Path destination = Files.createTempDirectory("package-download").resolve("package.jar");
        try (PulsarAdmin admin = admin()) {
            assertThatThrownBy(() -> admin.packages().download("function://public/default/fn@v1",
                    destination.toString()))
                    .isInstanceOf(PulsarAdminException.GettingAuthenticationDataException.class);
        }
        assertThat(destination).doesNotExist();
    }
}
