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
package org.apache.pulsar.client.impl.auth.oauth2;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.io.IOException;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenEndpointAuthMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AuthenticationFactoryOAuth2Test {

    @Test
    public void testBuilder() throws IOException {
        URL issuerUrl = new URL("http://localhost");
        URL credentialsUrl = new URL("http://localhost");
        String audience = "audience";
        String scope = "scope";
        Duration connectTimeout = Duration.parse("PT11S");
        Duration readTimeout = Duration.ofSeconds(31);
        String trustCertsFilePath = null;
        String tlsCertFile = "";
        String tlsKeyFile = "";
        String wellKnownMetadataPath = "/.well-known/custom-path";
        try (Authentication authentication =
                     AuthenticationFactoryOAuth2.clientCredentialsBuilder().issuerUrl(issuerUrl)
                             .credentialsUrl(credentialsUrl).audience(audience).scope(scope)
                             .connectTimeout(connectTimeout).readTimeout(readTimeout)
                             .trustCertsFilePath(trustCertsFilePath).tlsCertFile(tlsCertFile)
                             .tlsKeyFile(tlsKeyFile).wellKnownMetadataPath(wellKnownMetadataPath).build()) {
            assertTrue(authentication instanceof AuthenticationOAuth2);
            assertEquals(((AuthenticationOAuth2) authentication).flow.getClass(), ClientCredentialsFlow.class);
        }
    }

    @Test
    public void testBuilderWithTlsClientAuthFlow() throws Exception {
        URL issuerUrl = new URL("http://localhost");
        String clientId = "test-client";
        String tlsCertFile = "/path/to/cert.pem";
        String tlsKeyFile = "/path/to/key.pem";
        String audience = "audience";
        String scope = "scope";
        Duration autoCertRefreshDuration = Duration.ofSeconds(123);
        OAuth2MockHttpClient.withMockedSslFactory(() -> {
            try (Authentication authentication =
                         AuthenticationFactoryOAuth2.clientCredentialsBuilder().issuerUrl(issuerUrl)
                                 .tokenEndpointAuthMethod(TokenEndpointAuthMethod.TLS_CLIENT_AUTH)
                                 .clientId(clientId)
                                 .tlsCertFile(tlsCertFile)
                                 .tlsKeyFile(tlsKeyFile)
                                 .audience(audience)
                                 .scope(scope)
                                 .autoCertRefreshDuration(autoCertRefreshDuration)
                                 .build()) {
                assertTrue(authentication instanceof AuthenticationOAuth2);
                assertEquals(((AuthenticationOAuth2) authentication).flow.getClass(), TlsClientAuthFlow.class);
            }
        });
    }

    @DataProvider
    public static Object[][] autoCertRefreshDurations() {
        return new Object[][] {
                {null, 300L},
                {Duration.ZERO, 0L},
                {Duration.ofNanos(1), 1L},
                {Duration.ofMillis(500), 1L},
                {Duration.ofMillis(1500), 1L},
                {Duration.ofSeconds(123), 123L}
        };
    }

    @Test(dataProvider = "autoCertRefreshDurations")
    public void testAutoCertRefreshDurationInSeconds(Duration duration, long expectedSeconds) throws IOException {
        URL url = URI.create("http://localhost").toURL();
        try (Authentication authentication = AuthenticationFactoryOAuth2.clientCredentialsBuilder()
                .issuerUrl(url).credentialsUrl(url).autoCertRefreshDuration(duration).build()) {
            FlowBase flow = (FlowBase) ((AuthenticationOAuth2) authentication).flow;
            assertEquals(flow.getAutoCertRefreshSeconds(), expectedSeconds);
        }
    }

    @Test
    public void testBuilderWithTlsClientAuthMissingCertOrKey() throws IOException {
        URL issuerUrl = new URL("http://localhost");
        assertThrows(IllegalArgumentException.class, () ->
                AuthenticationFactoryOAuth2.clientCredentialsBuilder()
                        .issuerUrl(issuerUrl)
                        .tokenEndpointAuthMethod(TokenEndpointAuthMethod.TLS_CLIENT_AUTH)
                        .build());
    }

    @Test
    public void testStandardAuthzServerBuilder() throws IOException {
        URL issuerUrl = new URL("http://localhost");
        URL credentialsUrl = new URL("http://localhost");
        String audience = "audience";
        String scope = "scope";
        try (Authentication authentication =
                     AuthenticationFactoryOAuth2.clientCredentialsWithStandardAuthzServerBuilder().issuerUrl(issuerUrl)
                             .credentialsUrl(credentialsUrl).audience(audience).scope(scope).build()) {
            assertTrue(authentication instanceof AuthenticationOAuth2);
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testClientCredentials() throws IOException {
        URL issuerUrl = new URL("http://localhost");
        URL credentialsUrl = new URL("http://localhost");
        String audience = "audience";
        try (Authentication authentication =
                     AuthenticationFactoryOAuth2.clientCredentials(issuerUrl, credentialsUrl, audience)) {
            assertTrue(authentication instanceof AuthenticationOAuth2);
        }
    }

}