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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.fail;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.EncodedAuthenticationParameterSupport;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.testng.annotations.Test;

public class ClientBuilderImplTest {

    private static final String MOCK_AUTH_SECRET_PLUGIN_CLASS = MockAuthenticationSecret.class.getName();

    private static final String AUTH_PLUGIN_CLASS_PROP = "authPluginClassName";

    private static final String AUTH_PARAMS_PROP = "authParams";

    private static final String AUTH_PARAM_MAP_PROP = "authParamMap";

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithServiceUrlAndServiceUrlProviderNotSet() throws PulsarClientException {
        PulsarClient.builder().build();
    }

    @Test
    public void testBuildRejectsMaxLookupRequestsNotGreaterThanMaxConcurrentLookupRequests() {
        // The defaults are 50000 and 5000, so changing only one of the two settings is enough
        assertThatBuildRejectsLookupLimits(PulsarClient.builder().maxLookupRequests(1000), 1000, 5000);
        assertThatBuildRejectsLookupLimits(PulsarClient.builder().maxLookupRequests(5000), 5000, 5000);
        assertThatBuildRejectsLookupLimits(PulsarClient.builder().maxConcurrentLookupRequests(60000), 50000, 60000);
        assertThatBuildRejectsLookupLimits(PulsarClient.builder().loadConf(Map.of("maxLookupRequest", 1000)),
                1000, 5000);
    }

    @Test
    public void testLookupLimitsCanBeSetInAnyOrder() throws PulsarClientException {
        // In both cases, the pair is only valid after the second call
        @Cleanup PulsarClient lowered = PulsarClient.builder().serviceUrl("pulsar://localhost:6650")
                .maxLookupRequests(1000).maxConcurrentLookupRequests(999).build();
        @Cleanup PulsarClient raised = PulsarClient.builder().serviceUrl("pulsar://localhost:6650")
                .maxConcurrentLookupRequests(60000).maxLookupRequests(60001).build();
    }

    private static void assertThatBuildRejectsLookupLimits(ClientBuilder builder, int maxLookupRequests,
                                                           int maxConcurrentLookupRequests) {
        assertThatThrownBy(() -> {
            @Cleanup PulsarClient ignored = builder.serviceUrl("pulsar://localhost:6650").build();
        }).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxLookupRequests (" + maxLookupRequests + ")")
                .hasMessageContaining("maxConcurrentLookupRequests (" + maxConcurrentLookupRequests + ")");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithNullServiceUrl() throws PulsarClientException {
        PulsarClient.builder().serviceUrl(null).build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithNullServiceUrlProvider() throws PulsarClientException {
        PulsarClient.builder().serviceUrlProvider(null).build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithServiceUrlAndServiceUrlProvider() throws PulsarClientException {
        PulsarClient.builder().serviceUrlProvider(new ServiceUrlProvider() {
            @Override
            public void initialize(PulsarClient client) {

            }

            @Override
            public String getServiceUrl() {
                return "pulsar://localhost:6650";
            }
        }).serviceUrl("pulsar://localhost:6650").build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithBlankServiceUrlInServiceUrlProvider() throws PulsarClientException {
        PulsarClient.builder().serviceUrlProvider(new ServiceUrlProvider() {
            @Override
            public void initialize(PulsarClient client) {

            }

            @Override
            public String getServiceUrl() {
                return "";
            }
        }).build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithIllegalMinusPort() throws PulsarClientException {
        PulsarClient.builder().dnsLookupBind("localhost", -1).build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithIllegalLargePort() throws PulsarClientException {
        PulsarClient.builder().dnsLookupBind("localhost", 65536).build();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testClientBuilderWithIllegalDNSServerHostname() throws PulsarClientException {
        PulsarClient.builder().dnsServerAddresses(
                Arrays.asList(new InetSocketAddress("1.2.3.4", 53), new InetSocketAddress("localhost", 53)));
    }

    @Test()
    public void testClientBuilderWithDNSServerIP() throws PulsarClientException {
        PulsarClient.builder().dnsServerAddresses(
                Arrays.asList(new InetSocketAddress("1.2.3.4", 53)));
    }

    @Test
    public void testConnectionMaxIdleSeconds() throws Exception {
        // test config disabled.
        PulsarClient.builder().connectionMaxIdleSeconds(-1);
        // test config correct
        PulsarClient.builder().connectionMaxIdleSeconds(60);
        // test config not correct.
        try {
            PulsarClient.builder().connectionMaxIdleSeconds(14);
            fail();
        } catch (IllegalArgumentException e){
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testPositiveDurationsBelowOneUnitStayEnabled() {
        ClientBuilderImpl builder = new ClientBuilderImpl();
        ClientConfigurationData conf = builder.getClientConfigurationData();

        builder.keepAliveInterval(500, TimeUnit.MILLISECONDS)
                .statsInterval(500, TimeUnit.MILLISECONDS)
                .connectionTimeout(500, TimeUnit.MICROSECONDS)
                .serviceUrlQuarantineInitDuration(500, TimeUnit.MICROSECONDS)
                .serviceUrlQuarantineMaxDuration(500, TimeUnit.MICROSECONDS);
        assertThat(conf.getKeepAliveIntervalSeconds()).as("keep-alive interval in seconds").isEqualTo(1);
        assertThat(conf.getStatsIntervalSeconds()).as("stats interval in seconds").isEqualTo(1);
        assertThat(conf.getConnectionTimeoutMs()).as("connection timeout in ms").isEqualTo(1);
        assertThat(conf.getServiceUrlQuarantineInitDurationMs()).as("initial quarantine in ms").isEqualTo(1);
        assertThat(conf.getServiceUrlQuarantineMaxDurationMs()).as("maximum quarantine in ms").isEqualTo(1);

        builder.keepAliveInterval(0, TimeUnit.MILLISECONDS)
                .statsInterval(0, TimeUnit.MILLISECONDS)
                .connectionTimeout(0, TimeUnit.MICROSECONDS)
                .serviceUrlQuarantineInitDuration(0, TimeUnit.MICROSECONDS)
                .serviceUrlQuarantineMaxDuration(0, TimeUnit.MICROSECONDS);
        assertThat(conf.getKeepAliveIntervalSeconds()).as("explicit zero keep-alive interval").isZero();
        assertThat(conf.getStatsIntervalSeconds()).as("explicit zero stats interval").isZero();
        assertThat(conf.getConnectionTimeoutMs()).as("explicit zero connection timeout").isZero();
        assertThat(conf.getServiceUrlQuarantineInitDurationMs()).as("explicit zero initial quarantine").isZero();
        assertThat(conf.getServiceUrlQuarantineMaxDurationMs()).as("explicit zero maximum quarantine").isZero();
    }

    @Test
    public void testConnectionTimeoutRange() {
        ClientBuilderImpl builder = new ClientBuilderImpl();
        assertThatThrownBy(() -> builder.connectionTimeout(-1, TimeUnit.MICROSECONDS))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("connectionTimeout");
        // Narrowing to int would wrap 30 days to a negative value and 50 days to a positive one.
        for (int days : new int[]{30, 50}) {
            assertThatThrownBy(() -> builder.connectionTimeout(days, TimeUnit.DAYS))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("connectionTimeout");
        }
        builder.connectionTimeout(Integer.MAX_VALUE, TimeUnit.MILLISECONDS);
        assertThat(builder.getClientConfigurationData().getConnectionTimeoutMs()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void testStartingBackoffIntervalMustBePositive() {
        ClientBuilderImpl builder = new ClientBuilderImpl();
        builder.startingBackoffInterval(1, TimeUnit.MICROSECONDS);
        assertThat(builder.getClientConfigurationData().getInitialBackoffIntervalNanos())
                .isEqualTo(TimeUnit.MILLISECONDS.toNanos(1));
        builder.startingBackoffInterval(1500, TimeUnit.MICROSECONDS);
        assertThat(builder.getClientConfigurationData().getInitialBackoffIntervalNanos())
                .isEqualTo(TimeUnit.MICROSECONDS.toNanos(1500));
        for (long value : new long[]{0, -100}) {
            assertThatThrownBy(() -> PulsarClient.builder().startingBackoffInterval(value, TimeUnit.MILLISECONDS))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("startingBackoffInterval");
        }
    }

    @Test
    public void testLoadConfValidatesConnectionTimeoutAndStartingBackoff() {
        ClientBuilderImpl builder = new ClientBuilderImpl();
        builder.loadConf(Map.of("connectionTimeoutMs", 0, "initialBackoffIntervalNanos", 1L));
        assertThatThrownBy(() -> builder.loadConf(Map.of("connectionTimeoutMs", -1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("connectionTimeout");
        for (long value : new long[]{0, -1}) {
            assertThatThrownBy(() -> builder.loadConf(Map.of("initialBackoffIntervalNanos", value)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("startingBackoffInterval");
        }
        assertThat(builder.getClientConfigurationData().getConnectionTimeoutMs()).isZero();
        assertThat(builder.getClientConfigurationData().getInitialBackoffIntervalNanos())
                .isEqualTo(TimeUnit.MILLISECONDS.toNanos(1));
    }

    // Tests for loadConf and authentication

    @Test
    public void testLoadConfSetsAuthUsingAuthParamsProp() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        Authentication auth = createClientAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    @Test
    public void testLoadConfSetsAuthUsingAuthParamMapProp() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass1"));
        Authentication auth = createClientAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    @Test
    public void testLoadConfSetsAuthUsingAuthParamsPropWhenBothPropsAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass2"));
        Authentication auth = createClientAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    @Test
    public void testLoadConfAfterAuthenticationWithAuthParams() throws Exception {
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .loadConf(Collections.singletonMap("operationTimeoutMs", 5000));
        assertAuthWithSecret(buildClientAndGetAuth(builder), "pass1");
    }

    @Test
    public void testLoadConfAfterAuthenticationWithAuthParamMap() throws Exception {
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParamMap("pass1"))
                .loadConf(Collections.singletonMap("operationTimeoutMs", 5000));
        assertAuthWithSecret(buildClientAndGetAuth(builder), "pass1");
    }

    @Test
    public void testLoadConfAfterAuthenticationInstance() throws Exception {
        MockAuthenticationSecret auth = new MockAuthenticationSecret();
        auth.configure(secretAuthParams("pass1"));
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(auth)
                .loadConf(Collections.singletonMap("operationTimeoutMs", 5000));
        assertAuthWithSecret(buildClientAndGetAuth(builder), "pass1");
    }

    @Test
    public void testLoadConfKeepsAuthenticationAcrossUnrelatedProps() throws Exception {
        MockAuthenticationSecret auth = new MockAuthenticationSecret();
        auth.configure(secretAuthParams("pass2"));
        // The instance replaces the authentication created from the plugin class and params, and stays across
        // repeated loadConf calls that don't change those properties
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .authentication(auth)
                .loadConf(Collections.singletonMap("operationTimeoutMs", 5000))
                .loadConf(Collections.singletonMap("connectionTimeoutMs", 5000));
        assertThat(buildClientAndGetAuth(builder)).isSameAs(auth);
    }

    @Test
    public void testLoadConfClearsAuthenticationWhenPropsCleared() throws Exception {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, "");
        confProps.put(AUTH_PARAMS_PROP, "");
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .loadConf(confProps);
        assertThatAuthIsNotSet(buildClientAndGetAuth(builder));
    }

    @Test
    public void testLoadConfRebuildsAuthenticationWhenParamsChange() throws Exception {
        ClientBuilder builder = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .loadConf(Collections.singletonMap(AUTH_PARAMS_PROP, secretAuthParams("pass2")));
        assertAuthWithSecret(buildClientAndGetAuth(builder), "pass2");
    }

    private Authentication buildClientAndGetAuth(ClientBuilder builder) throws PulsarClientException {
        try (PulsarClient client = builder.build()) {
            return ((PulsarClientImpl) client).conf.getAuthentication();
        }
    }

    private void assertAuthWithSecret(Authentication authentication, String secret) {
        assertThat(authentication).isInstanceOfSatisfying(MockAuthenticationSecret.class,
                (auth) -> assertThat(auth.getSecret()).isEqualTo(secret));
    }

    @Test
    public void testLoadConfAuthNotSetWhenNoPropsAvailable() {
        Authentication auth = createClientAndGetAuth(Collections.emptyMap());
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenEmptyAuthParamsSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, "");
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenNullAuthParamsSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, null);
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenNullParamMapSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAM_MAP_PROP, null);
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyPluginClassNameAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyAuthParamsAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyAuthParamMapAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass2"));
        Authentication auth = createClientAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testClientDescription() throws PulsarClientException {
        @Cleanup PulsarClient ignored =
                PulsarClient.builder().serviceUrl("pulsar://localhost:6650").description("forked").build();
    }

    @Test
    public void testClientDescriptionLengthExceed64() {
        String longDescription = "a".repeat(65);
        assertThatThrownBy(() -> {
            @Cleanup PulsarClient ignored =
                    PulsarClient.builder().serviceUrl("pulsar://localhost:6650").description(longDescription).build();
        }).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testMaxConcurrentLookupRequestsRejectsNonPositiveValue() {
        // Without a permit, every lookup would stay in the waiting queue and never complete
        for (int value : new int[]{0, -1}) {
            assertThatThrownBy(() -> PulsarClient.builder().maxConcurrentLookupRequests(value))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maxConcurrentLookupRequests");
        }
        assertThat(concurrentLookupRequest(PulsarClient.builder().maxConcurrentLookupRequests(1))).isEqualTo(1);
    }

    @Test
    public void testLoadConfRejectsNonPositiveConcurrentLookupRequest() {
        for (int value : new int[]{0, -1}) {
            assertThatThrownBy(() -> PulsarClient.builder().loadConf(Map.of("concurrentLookupRequest", value)))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasStackTraceContaining("maxConcurrentLookupRequests");
        }
        assertThat(concurrentLookupRequest(PulsarClient.builder().loadConf(Map.of("concurrentLookupRequest", 1))))
                .isEqualTo(1);
    }

    private static int concurrentLookupRequest(ClientBuilder builder) {
        return ((ClientBuilderImpl) builder).getClientConfigurationData().getConcurrentLookupRequest();
    }

    private void assertThatAuthIsNotSet(Authentication authentication) {
        // getAuthentication() returns disabled when null
        assertThat(authentication).isInstanceOf(AuthenticationDisabled.class);
    }

    @SneakyThrows
    private Authentication createClientAndGetAuth(Map<String, Object> confProps) {
        try (PulsarClient client = PulsarClient.builder().serviceUrl("http://localhost:8080")
                .loadConf(confProps).build()) {
            return ((PulsarClientImpl) client).conf.getAuthentication();
        }
    }

    private String secretAuthParams(String secret) {
        return String.format("{\"secret\":\"%s\"}", secret);
    }

    private Map<String, String> secretAuthParamMap(String secret) {
        return Collections.singletonMap("secret", secret);
    }

    public static class MockAuthenticationSecret implements Authentication, EncodedAuthenticationParameterSupport {

        private String secret;

        @Override
        public String getAuthMethodName() {
            return "mock-secret";
        }

        @SuppressWarnings("deprecation")
        @Override
        public AuthenticationDataProvider getAuthData() throws PulsarClientException {
            return null;
        }

        @SuppressWarnings("deprecation")
        @Override
        public void configure(Map<String, String> authParams) {
            configure(new Gson().toJson(authParams));
        }

        @Override
        public void configure(String encodedAuthParamString) {
            JsonObject params = new Gson().fromJson(encodedAuthParamString, JsonObject.class);
            secret = params.get("secret").getAsString();
        }

        @Override
        public void start() throws PulsarClientException {
        }

        @Override
        public void close() throws IOException {
        }

        public String getSecret() {
            return secret;
        }
    }

    @Test
    public void testNonPositiveOperationTimeoutIsRejected() {
        ClientBuilderImpl builder = new ClientBuilderImpl();

        for (int timeout : new int[] {0, -1}) {
            assertThatThrownBy(() -> builder.operationTimeout(timeout, TimeUnit.SECONDS))
                    .as("operation timeout of %s seconds", timeout)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("operationTimeout needs to be > 0");
        }
    }

    @Test
    public void testPositiveSubMillisecondOperationTimeoutIsNotStoredAsZero() {
        ClientBuilderImpl builder = new ClientBuilderImpl();

        builder.operationTimeout(500, TimeUnit.MICROSECONDS);

        assertThat(builder.getClientConfigurationData().getOperationTimeoutMs()).isEqualTo(1);
    }

    @Test
    public void testLoadConfRejectsNonPositiveOperationTimeout() {
        ClientBuilderImpl builder = new ClientBuilderImpl();
        builder.loadConf(Map.of("operationTimeoutMs", 1));

        for (int timeoutMs : new int[] {0, -1}) {
            assertThatThrownBy(() -> builder.loadConf(Map.of("operationTimeoutMs", timeoutMs)))
                    .as("operationTimeoutMs of %s", timeoutMs)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("operationTimeout needs to be > 0");
        }
        assertThat(builder.getClientConfigurationData().getOperationTimeoutMs()).isEqualTo(1);
    }
}
