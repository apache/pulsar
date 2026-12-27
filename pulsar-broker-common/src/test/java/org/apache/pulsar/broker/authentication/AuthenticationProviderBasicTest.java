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
package org.apache.pulsar.broker.authentication;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import com.google.common.io.Resources;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import javax.naming.AuthenticationException;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.api.AuthData;
import org.testng.annotations.Test;

public class AuthenticationProviderBasicTest {
    private final String basicAuthConf = Resources.getResource("authentication/basic/.htpasswd").getPath();
    private final String basicAuthConfBase64 =
            Base64.getEncoder().encodeToString(Files.readAllBytes(Path.of(basicAuthConf)));

    public AuthenticationProviderBasicTest() throws IOException {
    }

    private void testAuthenticate(AuthenticationProviderBasic provider) throws AuthenticationException {
        AuthData authData = AuthData.of("superUser2:superpassword".getBytes(StandardCharsets.UTF_8));
        provider.newAuthState(authData, null, null);
    }

    @Test
    public void testLoadFileFromPulsarProperties() throws Exception {
        @Cleanup
        AuthenticationProviderBasic provider = new AuthenticationProviderBasic();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        Properties properties = new Properties();
        properties.setProperty("basicAuthConf", basicAuthConf);
        serviceConfiguration.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(serviceConfiguration).build());
        testAuthenticate(provider);
    }

    @Test
    public void testLoadBase64FromPulsarProperties() throws Exception {
        @Cleanup
        AuthenticationProviderBasic provider = new AuthenticationProviderBasic();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        Properties properties = new Properties();
        properties.setProperty("basicAuthConf", basicAuthConfBase64);
        serviceConfiguration.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(serviceConfiguration).build());
        testAuthenticate(provider);
    }

    @Test
    public void testLoadFileFromSystemProperties() throws Exception {
        @Cleanup
        AuthenticationProviderBasic provider = new AuthenticationProviderBasic();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        System.setProperty("pulsar.auth.basic.conf", basicAuthConf);
        provider.initialize(AuthenticationProvider.Context.builder().config(serviceConfiguration).build());
        testAuthenticate(provider);
    }

    @Test
    public void testLoadBase64FromSystemProperties() throws Exception {
        @Cleanup
        AuthenticationProviderBasic provider = new AuthenticationProviderBasic();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        System.setProperty("pulsar.auth.basic.conf", basicAuthConfBase64);
        provider.initialize(AuthenticationProvider.Context.builder().config(serviceConfiguration).build());
        testAuthenticate(provider);
    }

    @Test
    public void testReadData() throws Exception {
        byte[] data = Files.readAllBytes(Path.of(basicAuthConf));
        String base64Data = Base64.getEncoder().encodeToString(data);

        // base64 format
        assertEquals(AuthenticationProviderBasic.readData("data:;base64," + base64Data), data);
        assertEquals(AuthenticationProviderBasic.readData(base64Data), data);

        // file format
        assertEquals(AuthenticationProviderBasic.readData("file://" + basicAuthConf), data);
        assertEquals(AuthenticationProviderBasic.readData(basicAuthConf), data);
    }

    @Test
    public void testHttpHeaderPrefixMatchesRegardlessOfDefaultLocale() throws Exception {
        @Cleanup
        AuthenticationProviderBasic provider = new AuthenticationProviderBasic();
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        Properties properties = new Properties();
        properties.setProperty("basicAuthConf", basicAuthConf);
        serviceConfiguration.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(serviceConfiguration).build());
        String credentials = Base64.getEncoder()
                .encodeToString("superUser2:superpassword".getBytes(StandardCharsets.UTF_8));

        Locale defaultLocale = Locale.getDefault();
        // In Turkish, "Basic".toUpperCase() is "BASİC" (dotted capital I)
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            assertEquals(provider.authenticate(httpAuthData("Basic " + credentials)), "superUser2");
            assertEquals(provider.authenticate(httpAuthData("basic " + credentials)), "superUser2");
            assertEquals(provider.authenticate(httpAuthData("BASIC " + credentials)), "superUser2");
        } finally {
            Locale.setDefault(defaultLocale);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testHttpAuthenticationPreservesWrappedFailure() throws Exception {
        class WrappedFailureBasicProvider extends AuthenticationProviderBasic {
            private Throwable failure;

            @Override
            public CompletableFuture<String> authenticateAsync(AuthenticationDataSource authData) {
                return super.authenticateAsync(authData).exceptionallyCompose(error -> {
                    failure = error;
                    // A provider may forward the ExecutionException from a downstream Future.get().
                    return CompletableFuture.failedFuture(new ExecutionException(error));
                });
            }
        }

        try (var provider = new WrappedFailureBasicProvider()) {
            ServiceConfiguration config = new ServiceConfiguration();
            config.getProperties().setProperty("basicAuthConf", basicAuthConf);
            provider.initialize(AuthenticationProvider.Context.builder().config(config).build());
            HttpServletRequest request = mock(HttpServletRequest.class);
            when(request.getRemoteAddr()).thenReturn("127.0.0.1");
            String credentials = Base64.getEncoder()
                    .encodeToString("superUser2:wrong".getBytes(StandardCharsets.UTF_8));
            when(request.getHeader("Authorization")).thenReturn("Basic " + credentials);

            assertThatThrownBy(() -> provider.authenticateHttpRequest(request, null))
                    .as("HTTP authentication should rethrow the original AuthenticationException")
                    .isInstanceOf(AuthenticationException.class)
                    .hasMessage("Unknown user or invalid password")
                    .isSameAs(provider.failure);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testHttpAuthenticationUnwrapsDirectCompletionException() throws Exception {
        AuthenticationException failure = new AuthenticationException("Invalid credentials");
        @Cleanup
        AuthenticationProvider provider = new AuthenticationProviderBasic() {
            @Override
            public AuthenticationState newHttpAuthState(HttpServletRequest request) {
                // Simulate a provider calling join() while creating the HTTP authentication state.
                throw new CompletionException(failure);
            }
        };

        HttpServletRequest request = mock(HttpServletRequest.class);
        assertThatThrownBy(() -> provider.authenticateHttpRequest(request, null))
                .as("HTTP authentication should rethrow the original AuthenticationException")
                .isSameAs(failure);
    }

    private static AuthenticationDataSource httpAuthData(String authorizationHeader) {
        return new AuthenticationDataSource() {
            @Override
            public boolean hasDataFromHttp() {
                return true;
            }

            @Override
            public String getHttpHeader(String name) {
                return "Authorization".equals(name) ? authorizationHeader : null;
            }
        };
    }
}
