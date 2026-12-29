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
package org.apache.pulsar.broker.admin;

import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import jakarta.ws.rs.core.Response;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-admin")
public class AdminApiDynamicConfigurationsTest extends MockedPulsarServiceBaseTest {
    @BeforeMethod
    @Override
    public void setup() throws Exception {
        super.internalSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testGetAllDynamicConfigurations() throws Exception {
        Map<String, String> configs = admin.brokers().getAllDynamicConfigurations();
        assertNotNull(configs);
    }

    @Test
    public void testDeleteDynamicConfiguration() throws Exception {
        admin.brokers().deleteDynamicConfiguration("dispatcherMinReadBatchSize");
    }

    @Test
    public void testDeleteInvalidDynamicConfiguration() {
        try {
            admin.brokers().deleteDynamicConfiguration("errorName");
            fail("exception should be thrown");
        } catch (Exception e) {
            if (e instanceof PulsarAdminException) {
                assertEquals(((PulsarAdminException) e).getStatusCode(),
                        Response.Status.PRECONDITION_FAILED.getStatusCode());
            } else {
                fail("PulsarAdminException should be thrown");
            }
        }
    }

    @Test
    public void testRegisterCustomDynamicConfiguration() throws PulsarAdminException {
        String key = "my-broker-config-key-1";
        String invalidValue = "invalid-value";

        // register
        pulsar.getBrokerService().registerCustomDynamicConfiguration(key, value -> !value.equals(invalidValue));
        assertThrows(IllegalArgumentException.class,
                () -> pulsar.getBrokerService().registerCustomDynamicConfiguration(key, null));
        Map<String, String> allDynamicConfigurations = admin.brokers().getAllDynamicConfigurations();
        assertThat(allDynamicConfigurations).doesNotContainKey(key);

        // update with listener
        AtomicReference<String> changeValue = new AtomicReference<>(null);
        pulsar.getBrokerService().registerConfigurationListener(key, changeValue::set);
        String newValue = "my-broker-config-value-1";
        admin.brokers().updateDynamicConfiguration(key, newValue);
        allDynamicConfigurations = admin.brokers().getAllDynamicConfigurations();
        assertThat(allDynamicConfigurations.get(key)).isEqualTo(newValue);

        Awaitility.await().untilAsserted(() -> {
            assertThat(changeValue.get()).isEqualTo(newValue);
        });

        // update with invalid value
        assertThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration(key, invalidValue));

        // delete
        admin.brokers().deleteDynamicConfiguration(key);
        allDynamicConfigurations = admin.brokers().getAllDynamicConfigurations();
        assertThat(allDynamicConfigurations).doesNotContainKey(key);
    }

    @Test
    public void testRejectInvalidBuiltInDynamicConfiguration() throws Exception {
        PulsarAdminException.PreconditionFailedException e = expectThrows(
                PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration("brokerShutdownTimeoutMs", "abc"));
        assertThat(e.getMessage()).contains("Failed to parse brokerShutdownTimeoutMs");
        e = expectThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration("failureDomainsEnabled", "abc"));
        assertThat(e.getMessage()).contains("failureDomainsEnabled must be 'true' or 'false'");
        e = expectThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration("subscribeRatePeriodPerConsumerInSecond", "0"));
        assertThat(e.getMessage()).contains("subscribeRatePeriodPerConsumerInSecond value 0 doesn't fit");
        assertThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration("resourceUsageTransportPublishIntervalInSecs", "0"));
        e = expectThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> admin.brokers().updateDynamicConfiguration("metadataStoreUrl", "zk:test-zk:1234"));
        assertThat(e.getMessage()).contains("Can't update non-dynamic configuration");

        assertThat(admin.brokers().getAllDynamicConfigurations())
                .doesNotContainKeys("brokerShutdownTimeoutMs", "failureDomainsEnabled",
                        "subscribeRatePeriodPerConsumerInSecond");

        admin.brokers().updateDynamicConfiguration("failureDomainsEnabled", "TRUE");
        admin.brokers().updateDynamicConfiguration("subscribeRatePeriodPerConsumerInSecond", "1");
        assertThat(admin.brokers().getAllDynamicConfigurations())
                .containsEntry("failureDomainsEnabled", "TRUE")
                .containsEntry("subscribeRatePeriodPerConsumerInSecond", "1");
    }

    @Test
    public void testInvalidStoredDynamicConfigurationKeepsStartupValue() throws Exception {
        pulsar.getPulsarResources().getDynamicConfigResources().setDynamicConfiguration(configurations -> {
            configurations.put("subscribeRatePeriodPerConsumerInSecond", "0");
            configurations.put("topicLoadTimeoutSeconds", "90");
            return configurations;
        });

        restartBroker(configuration -> {
            configuration.setSubscribeRatePeriodPerConsumerInSecond(45);
            configuration.setTopicLoadTimeoutSeconds(60);
        });

        // Wait for the valid override to show that the broker has loaded the stored configuration.
        Awaitility.await().untilAsserted(() -> {
            assertThat(pulsar.getConfig().getTopicLoadTimeoutSeconds()).isEqualTo(90);
            assertThat(pulsar.getConfig().getSubscribeRatePeriodPerConsumerInSecond()).isEqualTo(45);
        });
    }

    @Test
    public void testDeleteStringDynamicConfig() throws PulsarAdminException {
        String syncEventTopic = BrokerTestUtil.newUniqueName(SYSTEM_NAMESPACE + "/tp");
        // The default value is null;
        Awaitility.await().untilAsserted(() -> {
            assertNull(pulsar.getConfig().getConfigurationMetadataSyncEventTopic());
        });
        // Set dynamic config.
        admin.brokers().updateDynamicConfiguration("configurationMetadataSyncEventTopic", syncEventTopic);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar.getConfig().getConfigurationMetadataSyncEventTopic(), syncEventTopic);
        });
        // Remove dynamic config.
        admin.brokers().deleteDynamicConfiguration("configurationMetadataSyncEventTopic");
        Awaitility.await().untilAsserted(() -> {
            assertNull(pulsar.getConfig().getConfigurationMetadataSyncEventTopic());
        });
    }

    @Test
    public void testDeleteIntDynamicConfig() throws PulsarAdminException {
        // Record the default value;
        int defaultValue = pulsar.getConfig().getMaxConcurrentTopicLoadRequest();
        // Set dynamic config.
        int newValue = defaultValue + 1000;
        admin.brokers().updateDynamicConfiguration("maxConcurrentTopicLoadRequest", newValue + "");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar.getConfig().getMaxConcurrentTopicLoadRequest(), newValue);
        });
        // Verify: it has been reverted to the default value.
        admin.brokers().deleteDynamicConfiguration("maxConcurrentTopicLoadRequest");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar.getConfig().getMaxConcurrentTopicLoadRequest(), defaultValue);
        });
    }

    @Test
    public void testUpdateTopicLoadTimeoutSeconds() throws PulsarAdminException {
        // Record the default value;
        long defaultValue = pulsar.getConfig().getTopicLoadTimeoutSeconds();
        // Set dynamic config.
        long newValue = defaultValue + 1000;
        admin.brokers().updateDynamicConfiguration("topicLoadTimeoutSeconds", newValue + "");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar.getConfig().getTopicLoadTimeoutSeconds(), newValue);
        });
        // Verify: it has been reverted to the default value.
        admin.brokers().deleteDynamicConfiguration("topicLoadTimeoutSeconds");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar.getConfig().getTopicLoadTimeoutSeconds(), defaultValue);
        });
    }

    @Test
    public void testDeleteCustomizedDynamicConfig() throws PulsarAdminException {
        // Record the default value;
        String customizedConfigName = "a123";
        pulsar.getBrokerService().registerCustomDynamicConfiguration(customizedConfigName, v -> true);

        AtomicReference<Object> currentValue = new AtomicReference<>();
        pulsar.getBrokerService().registerConfigurationListener(customizedConfigName, v -> {
            currentValue.set(v);
        });

        // The default value is null;
        Awaitility.await().untilAsserted(() -> {
            assertNull(currentValue.get());
        });

        // Set dynamic config.
        admin.brokers().updateDynamicConfiguration(customizedConfigName, "xxx");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(currentValue.get(), "xxx");
        });

        // Remove dynamic config.
        admin.brokers().deleteDynamicConfiguration(customizedConfigName);
        Awaitility.await().untilAsserted(() -> {
            assertNull(currentValue.get());
        });
    }

    @Test
    public void testSubscriptionPatternDynamicConfigurations() throws Exception {
        assertThat(admin.brokers().getDynamicConfigurationNames()).contains(
                "enableBrokerSideSubscriptionPatternEvaluation",
                "enableBrokerTopicListWatcher",
                "subscriptionPatternMaxLength",
                "topicsPatternRegexImplementation");

        boolean defaultEvaluation = pulsar.getConfig().isEnableBrokerSideSubscriptionPatternEvaluation();
        boolean defaultWatcher = pulsar.getConfig().isEnableBrokerTopicListWatcher();
        int defaultMaxLength = pulsar.getConfig().getSubscriptionPatternMaxLength();
        TopicsPattern.RegexImplementation defaultImpl = pulsar.getConfig().getTopicsPatternRegexImplementation();

        try {
            // Invalid values are rejected
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "enableBrokerSideSubscriptionPatternEvaluation", "invalid"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "enableBrokerTopicListWatcher", "invalid"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "subscriptionPatternMaxLength", "-1"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "subscriptionPatternMaxLength", " -1 "));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "subscriptionPatternMaxLength", "abc"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration(
                            "topicsPatternRegexImplementation", "INVALID"));

            // Update and verify all 4 dynamic configs
            admin.brokers().updateDynamicConfiguration(
                    "enableBrokerSideSubscriptionPatternEvaluation", Boolean.toString(!defaultEvaluation));
            admin.brokers().updateDynamicConfiguration(
                    "enableBrokerTopicListWatcher", Boolean.toString(!defaultWatcher));
            admin.brokers().updateDynamicConfiguration("subscriptionPatternMaxLength", "0");
            admin.brokers().updateDynamicConfiguration("topicsPatternRegexImplementation", "RE2J");

            Awaitility.await().untilAsserted(() -> {
                assertThat(pulsar.getConfig().isEnableBrokerSideSubscriptionPatternEvaluation())
                        .isEqualTo(!defaultEvaluation);
                assertThat(pulsar.getConfig().isEnableBrokerTopicListWatcher())
                        .isEqualTo(!defaultWatcher);
                assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(0);
                assertThat(pulsar.getConfig().getTopicsPatternRegexImplementation())
                        .isEqualTo(TopicsPattern.RegexImplementation.RE2J);
            });

            admin.brokers().updateDynamicConfiguration("subscriptionPatternMaxLength", " 50 ");
            Awaitility.await().untilAsserted(() -> {
                assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(50);
            });

            admin.brokers().updateDynamicConfiguration("subscriptionPatternMaxLength", "128");
            admin.brokers().updateDynamicConfiguration("topicsPatternRegexImplementation", "JDK");
            Awaitility.await().untilAsserted(() -> {
                assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(128);
                assertThat(pulsar.getConfig().getTopicsPatternRegexImplementation())
                        .isEqualTo(TopicsPattern.RegexImplementation.JDK);
            });

            // Delete reverts to default values
            admin.brokers().deleteDynamicConfiguration("enableBrokerSideSubscriptionPatternEvaluation");
            admin.brokers().deleteDynamicConfiguration("enableBrokerTopicListWatcher");
            admin.brokers().deleteDynamicConfiguration("subscriptionPatternMaxLength");
            admin.brokers().deleteDynamicConfiguration("topicsPatternRegexImplementation");

            Awaitility.await().untilAsserted(() -> {
                assertThat(pulsar.getConfig().isEnableBrokerSideSubscriptionPatternEvaluation())
                        .isEqualTo(defaultEvaluation);
                assertThat(pulsar.getConfig().isEnableBrokerTopicListWatcher())
                        .isEqualTo(defaultWatcher);
                assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(defaultMaxLength);
                assertThat(pulsar.getConfig().getTopicsPatternRegexImplementation()).isEqualTo(defaultImpl);
            });
        } finally {
            admin.brokers().deleteDynamicConfiguration("enableBrokerSideSubscriptionPatternEvaluation");
            admin.brokers().deleteDynamicConfiguration("enableBrokerTopicListWatcher");
            admin.brokers().deleteDynamicConfiguration("subscriptionPatternMaxLength");
            admin.brokers().deleteDynamicConfiguration("topicsPatternRegexImplementation");
        }
    }

    @Test
    public void testSubscriptionPatternDynamicConfigurationsEndToEnd() throws Exception {
        setupDefaultTenantAndNamespace();
        NamespaceName ns = NamespaceName.get("public/default");
        String topic1 = "persistent://public/default/topic-1";
        String topic2 = "persistent://public/default/topic-2";
        String otherTopic = "persistent://public/default/other";
        admin.topics().createNonPartitionedTopic(topic1);
        admin.topics().createNonPartitionedTopic(topic2);
        admin.topics().createNonPartitionedTopic(otherTopic);

        @Cleanup
        PulsarClientImpl binaryClient = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrl())
                .build();
        ClientCnx existingCnx = binaryClient.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
        assertThat(existingCnx.isSupportsTopicWatchers()).isTrue();

        String pattern = "public/default/topic-.*";
        String jdkOnlyPattern = "public/default/topic-(?!2).*";

        try {
            // Default: broker-side evaluation enabled
            GetTopicsResult res = binaryClient.getLookup()
                    .getTopicsUnderNamespace(ns, Mode.PERSISTENT, pattern, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(res.isFiltered()).isTrue();
            assertThat(res.getTopics()).containsExactlyInAnyOrder(topic1, topic2);

            // Disable enableBrokerSideSubscriptionPatternEvaluation dynamically on existing connection
            admin.brokers().updateDynamicConfiguration("enableBrokerSideSubscriptionPatternEvaluation", "false");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().isEnableBrokerSideSubscriptionPatternEvaluation()).isFalse());
            res = binaryClient.getLookup()
                    .getTopicsUnderNamespace(ns, Mode.PERSISTENT, pattern, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(res.isFiltered()).isFalse();
            assertThat(res.getTopics()).containsExactlyInAnyOrder(topic1, topic2, otherTopic);

            // Re-enable evaluation, shrink subscriptionPatternMaxLength below pattern length
            admin.brokers().updateDynamicConfiguration("enableBrokerSideSubscriptionPatternEvaluation", "true");
            admin.brokers().updateDynamicConfiguration("subscriptionPatternMaxLength", "10");
            Awaitility.await().untilAsserted(() -> {
                assertThat(pulsar.getConfig().isEnableBrokerSideSubscriptionPatternEvaluation()).isTrue();
                assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(10);
            });
            res = binaryClient.getLookup()
                    .getTopicsUnderNamespace(ns, Mode.PERSISTENT, pattern, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(res.isFiltered()).isFalse();
            assertThat(res.getTopics()).containsExactlyInAnyOrder(topic1, topic2, otherTopic);

            // Increase subscriptionPatternMaxLength above pattern length
            admin.brokers().updateDynamicConfiguration("subscriptionPatternMaxLength", "100");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().getSubscriptionPatternMaxLength()).isEqualTo(100));
            res = binaryClient.getLookup()
                    .getTopicsUnderNamespace(ns, Mode.PERSISTENT, pattern, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(res.isFiltered()).isTrue();
            assertThat(res.getTopics()).containsExactlyInAnyOrder(topic1, topic2);

            // Switch topicsPatternRegexImplementation to RE2J -> negative lookahead fails
            admin.brokers().updateDynamicConfiguration("topicsPatternRegexImplementation", "RE2J");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().getTopicsPatternRegexImplementation())
                            .isEqualTo(TopicsPattern.RegexImplementation.RE2J));
            ExecutionException getTopicsErr = expectThrows(ExecutionException.class, () ->
                    binaryClient.newConsumer().topicsPattern("persistent://" + jdkOnlyPattern)
                            .subscriptionName("invalid-pattern").subscribeAsync().get(10, TimeUnit.SECONDS));
            assertThat(getTopicsErr.getCause())
                    .isInstanceOf(PulsarClientException.InvalidTopicNameException.class)
                    .hasMessageContaining("Invalid topics pattern");
            ExecutionException watchRegexErr = expectThrows(ExecutionException.class, () ->
                    existingCnx.newWatchTopicList(99998L, 98L, ns.toString(), jdkOnlyPattern, null)
                            .get(10, TimeUnit.SECONDS));
            assertThat(watchRegexErr.getCause())
                    .isInstanceOf(PulsarClientException.InvalidTopicNameException.class)
                    .hasMessageContaining("Invalid topics pattern");

            // Switch topicsPatternRegexImplementation to JDK -> negative lookahead succeeds on same connection
            admin.brokers().updateDynamicConfiguration("topicsPatternRegexImplementation", "JDK");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().getTopicsPatternRegexImplementation())
                            .isEqualTo(TopicsPattern.RegexImplementation.JDK));
            res = binaryClient.getLookup()
                    .getTopicsUnderNamespace(ns, Mode.PERSISTENT, jdkOnlyPattern, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(res.isFiltered()).isTrue();
            assertThat(res.getTopics()).containsExactly(topic1);

            // Disable enableBrokerTopicListWatcher dynamically -> existing connection rejects WatchTopicList
            // and new connection sees supportsTopicWatchers=false
            admin.brokers().updateDynamicConfiguration("enableBrokerTopicListWatcher", "false");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().isEnableBrokerTopicListWatcher()).isFalse());
            ExecutionException watchErr = expectThrows(ExecutionException.class, () ->
                    existingCnx.newWatchTopicList(99999L, 99L, ns.toString(), pattern, null)
                            .get(10, TimeUnit.SECONDS));
            assertThat(watchErr.getCause().getMessage()).contains("Topic list watcher is disabled");
            try (PulsarClientImpl newClient = (PulsarClientImpl) PulsarClient.builder()
                    .serviceUrl(pulsar.getBrokerServiceUrl())
                    .build()) {
                ClientCnx newCnx = newClient.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
                assertThat(newCnx.isSupportsTopicWatchers()).isFalse();
            }

            // Re-enable enableBrokerTopicListWatcher -> new connection sees supportsTopicWatchers=true
            admin.brokers().updateDynamicConfiguration("enableBrokerTopicListWatcher", "true");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfig().isEnableBrokerTopicListWatcher()).isTrue());
            try (PulsarClientImpl newClient = (PulsarClientImpl) PulsarClient.builder()
                    .serviceUrl(pulsar.getBrokerServiceUrl())
                    .build()) {
                ClientCnx newCnx = newClient.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
                assertThat(newCnx.isSupportsTopicWatchers()).isTrue();
            }
        } finally {
            admin.brokers().deleteDynamicConfiguration("enableBrokerSideSubscriptionPatternEvaluation");
            admin.brokers().deleteDynamicConfiguration("enableBrokerTopicListWatcher");
            admin.brokers().deleteDynamicConfiguration("subscriptionPatternMaxLength");
            admin.brokers().deleteDynamicConfiguration("topicsPatternRegexImplementation");
        }
    }

    @Test
    public void testSubscriptionTypesEnabledRejectsInvalidValues() throws Exception {
        try {
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "shared"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "foo"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "Shared,foo"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", " "));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "Shared,,Failover"));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", ","));
            assertThrows(PulsarAdminException.PreconditionFailedException.class,
                    () -> admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", ",,"));

            admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "Shared, Key_Shared");
            Awaitility.await().untilAsserted(() -> assertEquals(
                    admin.brokers().getAllDynamicConfigurations().get("subscriptionTypesEnabled"),
                    "Shared, Key_Shared"));
        } finally {
            admin.brokers().deleteDynamicConfiguration("subscriptionTypesEnabled");
        }
    }
}
