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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.netty.channel.EventLoopGroup;
import io.netty.resolver.NameResolver;
import io.netty.util.Timer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.EncodedAuthenticationParameterSupport;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.asynchttpclient.proxy.ProxyServer;
import org.asynchttpclient.proxy.ProxyServerSelector;
import org.asynchttpclient.proxy.ProxyType;
import org.asynchttpclient.uri.Uri;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link PulsarAdminBuilder}.
 */
public class PulsarAdminBuilderImplTest {

    private static final String MOCK_AUTH_SECRET_PLUGIN_CLASS = MockAuthenticationSecret.class.getName();

    private static final String AUTH_PLUGIN_CLASS_PROP = "authPluginClassName";

    private static final String AUTH_PARAMS_PROP = "authParams";

    private static final String AUTH_PARAM_MAP_PROP = "authParamMap";

    @Test
    public void testBuildFailsWhenServiceUrlNotSet() {
        assertThatIllegalArgumentException().isThrownBy(() -> PulsarAdmin.builder().build())
                        .withMessageContaining("Service URL needs to be specified");
    }

    @Test
    public void testGetPropertiesFromConf() throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put("serviceUrl", "pulsar://localhost:6650");
        config.put("requestTimeoutMs", 10);
        config.put("autoCertRefreshSeconds", 20);
        config.put("connectionTimeoutMs", 30);
        config.put("readTimeoutMs", 40);
        config.put("maxConnectionsPerHost", 50);
        PulsarAdminBuilder adminBuilder = PulsarAdmin.builder().loadConf(config);
        @Cleanup
        PulsarAdminImpl admin = (PulsarAdminImpl) adminBuilder.build();
        ClientConfigurationData clientConfigData = admin.getClientConfigData();
        Assert.assertEquals(clientConfigData.getRequestTimeoutMs(), 10);
        Assert.assertEquals(clientConfigData.getAutoCertRefreshSeconds(), 20);
        Assert.assertEquals(clientConfigData.getConnectionTimeoutMs(), 30);
        Assert.assertEquals(clientConfigData.getReadTimeoutMs(), 40);
        Assert.assertEquals(clientConfigData.getConnectionsPerBroker(), 50);
    }

    @Test
    public void testPositiveSubSecondAutoCertRefreshTimeStaysEnabled() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        builder.autoCertRefreshTime(500, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getAutoCertRefreshSeconds()).isEqualTo(1);

        builder.autoCertRefreshTime(2, TimeUnit.MINUTES);
        assertThat(builder.getConf().getAutoCertRefreshSeconds()).isEqualTo(120);

        builder.autoCertRefreshTime(0, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getAutoCertRefreshSeconds()).as("explicitly disabled").isZero();
    }

    @Test
    public void testPositiveSubMillisecondConnectionTimeoutStaysEnabled() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        builder.connectionTimeout(500, TimeUnit.MICROSECONDS);
        assertThat(builder.getConf().getConnectionTimeoutMs()).isEqualTo(1);

        builder.connectionTimeout(3, TimeUnit.SECONDS);
        assertThat(builder.getConf().getConnectionTimeoutMs()).isEqualTo(3000);

        builder.connectionTimeout(0, TimeUnit.MICROSECONDS);
        assertThat(builder.getConf().getConnectionTimeoutMs()).as("explicitly disabled").isZero();
    }

    @Test
    public void testReadTimeoutRejectsNonPositiveAndTooLargeValues() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        assertThatIllegalArgumentException().isThrownBy(() -> builder.readTimeout(0, TimeUnit.MILLISECONDS))
                .withMessageContaining("readTimeout");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.readTimeout(-1, TimeUnit.MILLISECONDS))
                .withMessageContaining("readTimeout");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.readTimeout(-1, TimeUnit.MICROSECONDS))
                .withMessageContaining("readTimeout");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.readTimeout(30, TimeUnit.DAYS))
                .withMessageContaining("readTimeout");
        assertThat(builder.getConf().getReadTimeoutMs()).isEqualTo(60_000);
    }

    @Test
    public void testReadTimeoutAcceptsPositiveValuesUpToMaxIntMillis() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        builder.readTimeout(3, TimeUnit.SECONDS);
        assertThat(builder.getConf().getReadTimeoutMs()).isEqualTo(3000);

        builder.readTimeout(500, TimeUnit.MICROSECONDS);
        assertThat(builder.getConf().getReadTimeoutMs()).isEqualTo(1);

        builder.readTimeout(Integer.MAX_VALUE, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getReadTimeoutMs()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void testRequestTimeoutRejectsNegativeAndTooLargeValues() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        assertThatIllegalArgumentException().isThrownBy(() -> builder.requestTimeout(-1, TimeUnit.MILLISECONDS))
                .withMessageContaining("requestTimeout");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.requestTimeout(-1, TimeUnit.MICROSECONDS))
                .withMessageContaining("requestTimeout");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.requestTimeout(30, TimeUnit.DAYS))
                .withMessageContaining("requestTimeout");
        assertThat(builder.getConf().getRequestTimeoutMs()).isEqualTo(60_000);
    }

    @Test
    public void testRequestTimeoutAcceptsZeroAndPositiveValuesUpToMaxIntMillis() {
        PulsarAdminBuilderImpl builder = new PulsarAdminBuilderImpl();

        builder.requestTimeout(0, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getRequestTimeoutMs()).isZero();

        builder.requestTimeout(3, TimeUnit.SECONDS);
        assertThat(builder.getConf().getRequestTimeoutMs()).isEqualTo(3000);

        builder.requestTimeout(Integer.MAX_VALUE, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getRequestTimeoutMs()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void testLoadConfSetsAuthUsingAuthParamsProp() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        Authentication auth = createAdminAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    @Test
    public void testLoadConfSetsAuthUsingAuthParamMapProp() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass1"));
        Authentication auth = createAdminAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    @Test
    public void testLoadConfSetsAuthUsingAuthParamsPropWhenBothPropsAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass2"));
        Authentication auth = createAdminAndGetAuth(confProps);
        assertAuthWithSecret(auth, "pass1");
    }

    private void assertAuthWithSecret(Authentication authentication, String secret) {
        assertThat(authentication).isInstanceOfSatisfying(MockAuthenticationSecret.class,
                (auth) -> assertThat(auth.getSecret()).isEqualTo(secret));
    }

    @Test
    public void testLoadConfAuthNotSetWhenNoPropsAvailable() {
        Authentication auth = createAdminAndGetAuth(Collections.emptyMap());
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenEmptyAuthParamsSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, "");
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenNullAuthParamsSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAMS_PROP, null);
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenNullParamMapSpecified() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        confProps.put(AUTH_PARAM_MAP_PROP, null);
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyPluginClassNameAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, MOCK_AUTH_SECRET_PLUGIN_CLASS);
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyAuthParamsAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PARAMS_PROP, secretAuthParams("pass1"));
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfAuthNotSetWhenOnlyAuthParamMapAvailable() {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PARAM_MAP_PROP, secretAuthParamMap("pass2"));
        Authentication auth = createAdminAndGetAuth(confProps);
        assertThatAuthIsNotSet(auth);
    }

    @Test
    public void testLoadConfKeepsAuthenticationAcrossUnrelatedProps() throws Exception {
        PulsarAdminBuilder builder = PulsarAdmin.builder().serviceHttpUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .loadConf(Collections.singletonMap("requestTimeoutMs", 5000))
                .loadConf(Collections.singletonMap("connectionTimeoutMs", 5000));
        assertAuthWithSecret(buildAdminAndGetAuth(builder), "pass1");
    }

    @Test
    public void testLoadConfClearsAuthenticationWhenPropsCleared() throws Exception {
        Map<String, Object> confProps = new HashMap<>();
        confProps.put(AUTH_PLUGIN_CLASS_PROP, "");
        confProps.put(AUTH_PARAMS_PROP, "");
        PulsarAdminBuilder builder = PulsarAdmin.builder().serviceHttpUrl("http://localhost:8080")
                .authentication(MOCK_AUTH_SECRET_PLUGIN_CLASS, secretAuthParams("pass1"))
                .loadConf(confProps);
        assertThatAuthIsNotSet(buildAdminAndGetAuth(builder));
    }

    private Authentication buildAdminAndGetAuth(PulsarAdminBuilder builder) throws Exception {
        try (PulsarAdmin admin = builder.build()) {
            return ((PulsarAdminImpl) admin).auth;
        }
    }

    private void assertThatAuthIsNotSet(Authentication authentication) {
        // getAuthentication() returns disabled when null
        assertThat(authentication).isInstanceOf(AuthenticationDisabled.class);
    }

    @SneakyThrows
    private Authentication createAdminAndGetAuth(Map<String, Object> confProps) {
        try (PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl("http://localhost:8080")
                .loadConf(confProps).build()) {
            return ((PulsarAdminImpl) admin).auth;
        }
    }

    @Test
    public void testClientDescription() throws PulsarClientException {
        @Cleanup PulsarAdmin ignored =
                PulsarAdmin.builder().serviceHttpUrl("http://localhost:8080").description("forked").build();
    }

    @Test
    public void testClientBuildWithSharedResources() throws PulsarClientException {
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .configureEventLoop(eventLoopGroupConfig -> {
                    eventLoopGroupConfig
                            .name("testEventLoop")
                            .numberOfThreads(20);
                })
                .configureDnsResolver(dnsResolverConfig -> {
                    dnsResolverConfig.localAddress(new InetSocketAddress(0));
                })
                .configureTimer(timerConfig -> {
                    timerConfig.name("testTimer").tickDuration(100, TimeUnit.MILLISECONDS);
                })
                .build();
        // create two adminClients and check if they share the same event loop group and netty timer
        @Cleanup
        PulsarAdminImpl pulsarAdminImpl1 =
                (PulsarAdminImpl) PulsarAdmin.builder()
                        .serviceHttpUrl("http://localhost:8080")
                        .sharedResources(sharedResources)
                        .build();
        @Cleanup
        PulsarAdminImpl pulsarAdminImpl2 =
                (PulsarAdminImpl) PulsarAdmin.builder()
                        .serviceHttpUrl("http://localhost:8080")
                        .sharedResources(sharedResources)
                        .build();

        EventLoopGroup eventLoopGroup1 =
                pulsarAdminImpl1.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        EventLoopGroup eventLoopGroup2 =
                pulsarAdminImpl2.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        Timer nettyTimer1 = pulsarAdminImpl1.getAsyncHttpConnector().getHttpClient().getConfig().getNettyTimer();
        Timer nettyTimer2 = pulsarAdminImpl2.getAsyncHttpConnector().getHttpClient().getConfig().getNettyTimer();
        assertThat(eventLoopGroup1).isSameAs(eventLoopGroup2);
        assertThat(nettyTimer1).isSameAs(nettyTimer2);
        sharedResources.close();
    }

    @Test
    public void testClonedBuilderKeepsSharedResources() throws PulsarClientException {
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder().build();
        PulsarAdminBuilder builder = PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:8080")
                .sharedResources(sharedResources);
        @Cleanup
        PulsarAdminImpl pulsarAdminImpl1 = (PulsarAdminImpl) builder.build();
        @Cleanup
        PulsarAdminImpl pulsarAdminImpl2 = (PulsarAdminImpl) builder.clone().build();

        EventLoopGroup eventLoopGroup1 =
                pulsarAdminImpl1.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        EventLoopGroup eventLoopGroup2 =
                pulsarAdminImpl2.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        assertThat(eventLoopGroup2).isSameAs(eventLoopGroup1);
        sharedResources.close();
    }

    @Test
    public void testClientBuildWithSharedDnsResolverOnly() throws PulsarClientException {
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareConfigured()
                .configureDnsResolver(dnsResolverConfig -> {
                    dnsResolverConfig.localAddress(new InetSocketAddress(0));
                })
                .build();

        @Cleanup
        PulsarAdminImpl pulsarAdminImpl1 =
                (PulsarAdminImpl) PulsarAdmin.builder()
                        .serviceHttpUrl("http://localhost:8080")
                        .sharedResources(sharedResources)
                        .build();
        @Cleanup
        PulsarAdminImpl pulsarAdminImpl2 =
                (PulsarAdminImpl) PulsarAdmin.builder()
                        .serviceHttpUrl("http://localhost:8080")
                        .sharedResources(sharedResources)
                        .build();

        EventLoopGroup eventLoopGroup1 =
                pulsarAdminImpl1.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        EventLoopGroup eventLoopGroup2 =
                pulsarAdminImpl2.getAsyncHttpConnector().getHttpClient().getConfig().getEventLoopGroup();
        Timer nettyTimer1 = pulsarAdminImpl1.getAsyncHttpConnector().getHttpClient().getConfig().getNettyTimer();
        Timer nettyTimer2 = pulsarAdminImpl2.getAsyncHttpConnector().getHttpClient().getConfig().getNettyTimer();
        NameResolver<InetAddress> nameResolver1 = pulsarAdminImpl1.getAsyncHttpConnector().getNameResolver();
        NameResolver<InetAddress> nameResolver2 = pulsarAdminImpl2.getAsyncHttpConnector().getNameResolver();

        // test eventLoop will be created when dnsResolver is configured
        assertThat(eventLoopGroup1).isNotNull();
        assertThat(eventLoopGroup2).isNotNull();
        assertThat(eventLoopGroup2).isNotSameAs(eventLoopGroup1);

        // timer will not be created when timer is not configured
        assertThat(nettyTimer1).isSameAs(nettyTimer2).isNull();

        assertThat(nameResolver1).isNotNull();
        assertThat(nameResolver2).isNotNull();

        // test eventLoop will shut down when AsyncHttpConnector is closed
        pulsarAdminImpl1.getAsyncHttpConnector().close();
        assertThat(eventLoopGroup1.isShuttingDown()).isTrue();

        sharedResources.close();
    }

    @Test
    public void testClientDescriptionLengthExceed64() {
        String longDescription = "a".repeat(65);
        assertThatThrownBy(() -> {
            @Cleanup PulsarAdmin ignored =
                    PulsarAdmin.builder().serviceHttpUrl("http://localhost:8080").description(longDescription).build();
        }).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Verifies that SOCKS5 proxy settings configured via the builder chain are propagated all the
     * way down to the underlying async-http-client {@link ProxyServer}.
     */
    @Test
    public void testSocks5ProxyAddressIsConfiguredOnHttpClient() throws PulsarClientException {
        InetSocketAddress proxyAddress = InetSocketAddress.createUnresolved("127.0.0.1", 1080);

        @Cleanup
        PulsarAdminImpl admin = (PulsarAdminImpl) PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:8080")
                .socks5ProxyAddress(proxyAddress)
                .build();

        ProxyServer proxyServer = resolveProxyServer(admin);
        assertThat(proxyServer).isNotNull();
        assertThat(proxyServer.getProxyType()).isEqualTo(ProxyType.SOCKS_V5);
        assertThat(proxyServer.getHost()).isEqualTo("127.0.0.1");
        assertThat(proxyServer.getPort()).isEqualTo(1080);
        assertThat(proxyServer.getRealm()).isNull();
    }

    /**
     * Verifies that SOCKS5 proxy credentials configured via the builder chain are propagated to
     * the underlying async-http-client {@link ProxyServer} realm.
     */
    @Test
    public void testSocks5ProxyWithCredentialsIsConfiguredOnHttpClient() throws PulsarClientException {
        InetSocketAddress proxyAddress = InetSocketAddress.createUnresolved("proxy.example.com", 2080);

        @Cleanup
        PulsarAdminImpl admin = (PulsarAdminImpl) PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:8080")
                .socks5ProxyAddress(proxyAddress)
                .socks5ProxyUsername("alice")
                .socks5ProxyPassword("s3cr3t")
                .build();

        ProxyServer proxyServer = resolveProxyServer(admin);
        assertThat(proxyServer).isNotNull();
        assertThat(proxyServer.getProxyType()).isEqualTo(ProxyType.SOCKS_V5);
        assertThat(proxyServer.getHost()).isEqualTo("proxy.example.com");
        assertThat(proxyServer.getPort()).isEqualTo(2080);
        assertThat(proxyServer.getRealm()).isNotNull();
        assertThat(proxyServer.getRealm().getPrincipal()).isEqualTo("alice");
        assertThat(proxyServer.getRealm().getPassword()).isEqualTo("s3cr3t");
    }

    /**
     * Verifies that when no SOCKS5 proxy address is configured, no proxy is installed on the
     * underlying async-http-client.
     */
    @Test
    public void testNoSocks5ProxyByDefault() throws PulsarClientException {
        @Cleanup
        PulsarAdminImpl admin = (PulsarAdminImpl) PulsarAdmin.builder()
                .serviceHttpUrl("http://localhost:8080")
                .build();

        ProxyServer proxyServer = resolveProxyServer(admin);
        assertThat(proxyServer).isNull();
    }

    /**
     * Resolves the {@link ProxyServer} configured on the underlying async-http-client. The
     * async-http-client API exposes proxy configuration only through a
     * {@link ProxyServerSelector}, so we invoke the selector with an arbitrary target URI to
     * retrieve the effective {@link ProxyServer} (or {@code null} when no proxy is configured).
     */
    private static ProxyServer resolveProxyServer(PulsarAdminImpl admin) {
        ProxyServerSelector selector =
                admin.getAsyncHttpConnector().getHttpClient().getConfig().getProxyServerSelector();
        if (selector == null) {
            return null;
        }
        return selector.select(Uri.create("http://localhost:8080"));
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

}
