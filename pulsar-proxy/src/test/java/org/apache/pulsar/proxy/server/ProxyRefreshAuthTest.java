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
package org.apache.pulsar.proxy.server;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import io.jsonwebtoken.SignatureAlgorithm;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import javax.crypto.SecretKey;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.authentication.AuthenticationProviderToken;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authentication.utils.AuthTokenUtils;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class ProxyRefreshAuthTest extends ProducerConsumerBase {
    private static final String CLUSTER_NAME = "proxy-authorization";
    @SuppressWarnings("deprecation")
    private static final SecretKey SECRET_KEY = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);

    private ProxyService proxyService;
    private final ProxyConfiguration proxyConfig = new ProxyConfiguration();
    private Authentication proxyClientAuthentication;

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();

        // enable tls and auth&auth at broker
        conf.setAuthenticationEnabled(true);
        conf.setAuthorizationEnabled(false);
        conf.setTopicLevelPoliciesEnabled(false);
        conf.setProxyRoles(Collections.singleton("Proxy"));
        conf.setAdvertisedAddress(null);
        conf.setAuthenticateOriginalAuthData(true);
        conf.setBrokerServicePort(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setWebServicePort(Optional.of(0));

        Set<String> superUserRoles = new HashSet<>();
        superUserRoles.add("superUser");
        conf.setSuperUserRoles(superUserRoles);

        conf.setAuthenticationProviders(Set.of(AuthenticationProviderToken.class.getName()));
        Properties properties = new Properties();
        properties.setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(SECRET_KEY));
        // The skew should be double the proxy's refresh interval to ensure the broker accepts auth data
        // that the proxy might forward.
        properties.setProperty("tokenAllowedClockSkewSeconds", "2");
        conf.setProperties(properties);

        conf.setClusterName(CLUSTER_NAME);
        conf.setNumExecutorThreadPoolSize(5);

        conf.setAuthenticationRefreshCheckSeconds(1);
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.init();
        closeAdmin();
        admin = PulsarAdmin.builder().serviceHttpUrl(pulsar.getWebServiceAddress())
                .authentication(new AuthenticationToken(
                        () -> AuthTokenUtils.createToken(SECRET_KEY, "client", Optional.empty()))).build();
        String namespaceName = "my-tenant/my-ns";
        admin.clusters().createCluster("proxy-authorization",
                ClusterData.builder().serviceUrlTls(brokerUrlTls.toString()).build());
        admin.tenants().createTenant("my-tenant",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet("proxy-authorization")));
        admin.namespaces().createNamespace(namespaceName);

        // start proxy service
        proxyConfig.setAuthenticationEnabled(true);
        proxyConfig.setAuthorizationEnabled(false);
        proxyConfig.setForwardAuthorizationCredentials(true);
        proxyConfig.setAuthenticationRefreshCheckSeconds(1);
        proxyConfig.setBrokerServiceURL(pulsar.getBrokerServiceUrl());
        proxyConfig.setAdvertisedAddress(null);

        proxyConfig.setServicePort(Optional.of(0));
        proxyConfig.setBrokerProxyAllowedTargetPorts("*");
        proxyConfig.setWebServicePort(Optional.of(0));
        proxyConfig.setClusterName(CLUSTER_NAME);

        proxyConfig.setBrokerClientAuthenticationPlugin(AuthenticationToken.class.getName());
        proxyConfig.setBrokerClientAuthenticationParameters(
                AuthTokenUtils.createToken(SECRET_KEY, "Proxy", Optional.empty()));
        proxyConfig.setAuthenticationProviders(Set.of(AuthenticationProviderToken.class.getName()));
        Properties properties = new Properties();
        properties.setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(SECRET_KEY));
        proxyConfig.setProperties(properties);

        proxyClientAuthentication = AuthenticationFactory.create(proxyConfig.getBrokerClientAuthenticationPlugin(),
                proxyConfig.getBrokerClientAuthenticationParameters());
        proxyClientAuthentication.start();

        proxyService = Mockito.spy(new ProxyService(proxyConfig,
                new AuthenticationService(
                        PulsarConfigurationLoader.convertFrom(proxyConfig)), proxyClientAuthentication));
        proxyService.start();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        proxyService.close();
        if (proxyClientAuthentication != null) {
            proxyClientAuthentication.close();
        }
    }

    private void configureAuthDataForwarding(boolean forwardAuthData, boolean authenticateOriginalAuthData) {
        pulsar.getConfiguration().setAuthenticateOriginalAuthData(authenticateOriginalAuthData);
        proxyConfig.setForwardAuthorizationCredentials(forwardAuthData);
    }

    @DataProvider
    Object[][] forwardAuthDataProvider() {
        // forwardAuthorizationCredentials in the proxy, authenticateOriginalAuthData in the broker
        return new Object[][]{{true, true}, {true, false}, {false, false}};
    }

    @SuppressWarnings("deprecation")
    @Test(dataProvider = "forwardAuthDataProvider")
    public void testAuthDataRefresh(boolean forwardAuthData, boolean authenticateOriginalAuthData) throws Exception {
        log.info()
                .attr("methodName", methodName)
                .log("-- Starting test --");

        configureAuthDataForwarding(forwardAuthData, authenticateOriginalAuthData);

        AuthenticationToken authenticationToken = new AuthenticationToken(() -> {
            Calendar calendar = Calendar.getInstance();
            // JJWT truncates expiration to whole seconds. Leave at least one full second for the handshake.
            calendar.add(Calendar.SECOND, 2);
            return AuthTokenUtils.createToken(SECRET_KEY, "client", Optional.of(calendar.getTime()));
        });

        replacePulsarClient(PulsarClient.builder().serviceUrl(proxyService.getServiceUrl())
                .authentication(authenticationToken));

        String topic = "persistent://my-tenant/my-ns/my-topic1";

        PulsarClientImpl pulsarClientImpl = (PulsarClientImpl) pulsarClient;
        pulsarClient.getPartitionsForTopic(topic).get();

        // Verify initial connection state
        Set<CompletableFuture<ClientCnx>> connections = pulsarClientImpl.getCnxPool().getConnections();

        Awaitility.await()
                .during(5, SECONDS)
                .untilAsserted(() -> {
                    for (CompletableFuture<ClientCnx> cf : connections) {
                        try {
                            ClientCnx clientCnx = cf.get();
                            long timestamp = clientCnx.getLastDisconnectedTimestamp();
                            // If forwardAuthData is false, the broker cannot see the client's authentication data.
                            // As a result, the broker cannot perform any refresh operations on the client's auth data.
                            // Only the proxy has visibility of the client's connection state.
                            assertTrue(forwardAuthData ? timestamp == 0 : timestamp > 0);
                        } catch (Exception e) {
                            throw new AssertionError("Failed to get connection state", e);
                        }
                    }
                });
    }

    @Test(dataProvider = "forwardAuthDataProvider")
    public void testConnectionIsClosedWhenExpiredAuthDataIsNotRefreshed(boolean forwardAuthData,
                                                                        boolean authenticateOriginalAuthData)
            throws Exception {
        configureAuthDataForwarding(forwardAuthData, authenticateOriginalAuthData);

        // The expiration of a token has a precision of one second
        long expiration = SECONDS.toMillis(System.currentTimeMillis() / 1000 + 7);
        String token = AuthTokenUtils.createToken(SECRET_KEY, "client", Optional.of(new Date(expiration)));
        replacePulsarClient(PulsarClient.builder().serviceUrl(proxyService.getServiceUrl())
                .authentication(new AuthenticationToken(token)));

        @Cleanup
        Producer<byte[]> producer =
                pulsarClient.newProducer().topic("persistent://my-tenant/my-ns/my-topic2").create();
        assertTrue(producer.isConnected());

        Awaitility.await().atMost(20, SECONDS).untilAsserted(() -> assertFalse(producer.isConnected()));
        assertTrue(producer.getLastDisconnectedTimestamp() >= expiration);
    }

    @Test
    public void testProducerStaysConnectedWhenForwardedAuthDataIsRefreshed() throws Exception {
        configureAuthDataForwarding(true, false);

        replacePulsarClient(PulsarClient.builder().serviceUrl(proxyService.getServiceUrl())
                .authentication(new AuthenticationToken(() -> AuthTokenUtils.createToken(SECRET_KEY, "client",
                        Optional.of(new Date(System.currentTimeMillis() + SECONDS.toMillis(3)))))));

        @Cleanup
        Producer<byte[]> producer =
                pulsarClient.newProducer().topic("persistent://my-tenant/my-ns/my-topic3").create();

        Awaitility.await().during(8, SECONDS).atMost(12, SECONDS)
                .untilAsserted(() -> assertEquals(producer.getLastDisconnectedTimestamp(), 0));
        producer.send("message".getBytes());
    }
}
