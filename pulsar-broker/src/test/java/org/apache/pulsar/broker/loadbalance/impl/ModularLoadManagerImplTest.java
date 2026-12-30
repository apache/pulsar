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
package org.apache.pulsar.broker.loadbalance.impl;

import static java.lang.Thread.sleep;
import static org.apache.pulsar.broker.resources.LoadBalanceResources.BROKER_TIME_AVERAGE_BASE_PATH;
import static org.apache.pulsar.broker.resources.LoadBalanceResources.BUNDLE_DATA_BASE_PATH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.BoundType;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.google.common.hash.Hashing;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.BundleSplitStrategy;
import org.apache.pulsar.broker.loadbalance.LoadBalancerTestingUtils;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.LoadSheddingStrategy;
import org.apache.pulsar.broker.loadbalance.ModularLoadManagerStrategy;
import org.apache.pulsar.broker.loadbalance.ResourceUnit;
import org.apache.pulsar.broker.loadbalance.impl.LoadManagerShared.BrokerTopicLoadingPredicate;
import org.apache.pulsar.client.admin.Namespaces;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoFailoverPolicyData;
import org.apache.pulsar.common.policies.data.AutoFailoverPolicyType;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.NamespaceIsolationData;
import org.apache.pulsar.common.policies.data.NamespaceIsolationDataImpl;
import org.apache.pulsar.common.policies.data.ResourceQuota;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.common.util.PortManager;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageMessageData;
import org.apache.pulsar.utils.ResourceUtils;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class ModularLoadManagerImplTest {

    public static final String CA_CERT_FILE_PATH =
            ResourceUtils.getAbsolutePath("certificate-authority/certs/ca.cert.pem");
    public static final String BROKER_CERT_FILE_PATH =
            ResourceUtils.getAbsolutePath("certificate-authority/server-keys/broker.cert.pem");
    public static final String BROKER_KEY_FILE_PATH =
            ResourceUtils.getAbsolutePath("certificate-authority/server-keys/broker.key-pk8.pem");

    private LocalBookkeeperEnsemble bkEnsemble;

    private URL url1;
    private PulsarService pulsar1;
    private PulsarAdmin admin1;

    private URL url2;
    private PulsarService pulsar2;
    private PulsarAdmin admin2;

    private PulsarService pulsar3;

    private String primaryBrokerId;

    private String secondaryBrokerId;

    private NamespaceBundleFactory nsFactory;

    private ModularLoadManagerImpl primaryLoadManager;
    private ModularLoadManagerImpl secondaryLoadManager;

    private ExecutorService executor;

    // These tests use the first broker only (testLoadSheddingPassesBundleNameAndCompletesAttempt starts pulsar3 as
    // the second one), so the setup doesn't start the second broker for them.
    private static final Set<String> TESTS_WITHOUT_SECONDARY_BROKER = Set.of(
            "testBrokerNotificationRefreshWaitsForReady",
            "testBundleDataAggregationDoesNotDeleteAfterLeadershipLoss",
            "testBundleDataDefaultValue",
            "testBundleDataWriteStopsWhenLeadershipChangesBeforeMetadataWrite",
            "testFirstAssignmentBeforeRegistrationNotification",
            "testLoadSheddingPassesBundleNameAndCompletesAttempt",
            "testNamespaceIsolationPoliciesForPrimaryAndSecondaryBrokers",
            "testNeedBrokerDataUpdate",
            "testOwnBrokerZnodeByMultipleBroker",
            "testSynchronousWriteRejectsUpdateWorker");

    public static class RecordingLoadSheddingStrategy implements LoadSheddingStrategy, ModularLoadManagerStrategy {
        private static final AtomicReference<RecordingLoadSheddingStrategy> INSTANCE = new AtomicReference<>();

        private volatile Multimap<String, String> bundlesToUnload = ImmutableMultimap.of();
        private volatile boolean failPlanning;
        private final AtomicReference<String> bundlePassedToSelector = new AtomicReference<>();
        private final AtomicInteger completedAttempts = new AtomicInteger();

        public RecordingLoadSheddingStrategy() {
            INSTANCE.set(this);
        }

        static void reset() {
            INSTANCE.set(null);
        }

        static RecordingLoadSheddingStrategy getInstance() {
            return INSTANCE.get();
        }

        void setBundlesToUnload(String source, String bundle) {
            bundlesToUnload = ImmutableMultimap.of(source, bundle);
        }

        String getBundlePassedToSelector() {
            return bundlePassedToSelector.get();
        }

        void failNextPlanning() {
            failPlanning = true;
        }

        int getCompletedAttempts() {
            return completedAttempts.get();
        }

        @Override
        public Multimap<String, String> findBundlesForUnloading(LoadData loadData, ServiceConfiguration conf) {
            if (failPlanning) {
                failPlanning = false;
                throw new IllegalStateException("Expected planning failure");
            }
            return bundlesToUnload;
        }

        @Override
        public Optional<String> selectBroker(Set<String> candidates, BundleData bundleToAssign, LoadData loadData,
                                             ServiceConfiguration conf) {
            throw new AssertionError("Expected selectBrokerForBundle to be used");
        }

        @Override
        public Optional<String> selectBrokerForBundle(Set<String> candidates, String bundle,
                                                       BundleData bundleToAssign, LoadData loadData,
                                                       ServiceConfiguration conf) {
            bundlePassedToSelector.set(bundle);
            return Optional.empty();
        }

        @Override
        public void onActiveBrokersChange(Set<String> activeBrokers) {}

        @Override
        public void onUnloadAttemptCompleted() {
            completedAttempts.incrementAndGet();
        }
    }

    // Invoke non-overloaded method.
    private Object invokeSimpleMethod(final Object instance, final String methodName, final Object... args)
            throws Exception {
        for (Method method : instance.getClass().getDeclaredMethods()) {
            if (method.getName().equals(methodName)) {
                method.setAccessible(true);
                return method.invoke(instance, args);
            }
        }
        throw new IllegalArgumentException("Method not found: " + methodName);
    }

    private static Object getField(final Object instance, final String fieldName) throws Exception {
        final Field field = instance.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(instance);
    }

    private static void setField(final Object instance, final String fieldName, final Object value) throws Exception {
        final Field field = instance.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(instance, value);
    }

    @BeforeMethod
    void setup(Method method) throws Exception {
        executor = new ThreadPoolExecutor(1, 20, 30, TimeUnit.SECONDS, new LinkedBlockingQueue<>());

        // Start local bookkeeper ensemble: the brokers write their ledgers to a single bookie
        bkEnsemble = new LocalBookkeeperEnsemble(1, 0);
        bkEnsemble.start();

        // Start broker 1
        ServiceConfiguration config1 = new ServiceConfiguration();
        config1.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config1.setLoadBalancerLoadSheddingStrategy("org.apache.pulsar.broker.loadbalance.impl.OverloadShedder");
        config1.setClusterName("use");
        config1.setWebServicePort(Optional.of(0));
        config1.setWebServicePortTls(Optional.of(0));
        config1.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());

        config1.setAdvertisedAddress("localhost");
        config1.setBrokerShutdownTimeoutMs(0L);
        config1.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config1.setBrokerServicePort(Optional.of(0));
        config1.setBrokerServicePortTls(Optional.of(0));
        config1.setManagedLedgerDefaultEnsembleSize(1);
        config1.setManagedLedgerDefaultWriteQuorum(1);
        config1.setManagedLedgerDefaultAckQuorum(1);
        config1.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        config1.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        config1.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        pulsar1 = new PulsarService(config1);
        pulsar1.start();

        primaryBrokerId = pulsar1.getBrokerId();
        url1 = URI.create(pulsar1.getWebServiceAddress()).toURL();
        admin1 = PulsarAdmin.builder().serviceHttpUrl(url1.toString()).build();

        // Start broker 2
        ServiceConfiguration config2 = new ServiceConfiguration();
        config2.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config2.setLoadBalancerLoadSheddingStrategy("org.apache.pulsar.broker.loadbalance.impl.OverloadShedder");
        config2.setClusterName("use");
        config2.setWebServicePort(Optional.of(0));
        config2.setWebServicePortTls(Optional.of(0));
        config2.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config2.setAdvertisedAddress("localhost");
        config2.setBrokerShutdownTimeoutMs(0L);
        config2.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config2.setBrokerServicePort(Optional.of(0));
        config2.setBrokerServicePortTls(Optional.of(0));
        config2.setManagedLedgerDefaultEnsembleSize(1);
        config2.setManagedLedgerDefaultWriteQuorum(1);
        config2.setManagedLedgerDefaultAckQuorum(1);
        config2.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        config2.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        config2.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        if (TESTS_WITHOUT_SECONDARY_BROKER.contains(method.getName())) {
            secondaryBrokerId = null;
            url2 = null;
            secondaryLoadManager = null;
        } else {
            pulsar2 = new PulsarService(config2);
            pulsar2.start();
            secondaryBrokerId = pulsar2.getBrokerId();
            url2 = URI.create(pulsar2.getWebServiceAddress()).toURL();
            admin2 = PulsarAdmin.builder().serviceHttpUrl(url2.toString()).build();
            secondaryLoadManager = (ModularLoadManagerImpl) getField(pulsar2.getLoadManager().get(), "loadManager");
        }

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setLoadBalancerLoadSheddingStrategy("org.apache.pulsar.broker.loadbalance.impl.OverloadShedder");
        config.setClusterName("use");
        config.setWebServicePort(Optional.of(0));
        config.setWebServicePortTls(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setAdvertisedAddress("localhost");
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setBrokerServicePortTls(Optional.of(0));
        config.setManagedLedgerDefaultEnsembleSize(1);
        config.setManagedLedgerDefaultWriteQuorum(1);
        config.setManagedLedgerDefaultAckQuorum(1);
        config.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        config.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        config.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        pulsar3 = new PulsarService(config);

        primaryLoadManager = (ModularLoadManagerImpl) getField(pulsar1.getLoadManager().get(), "loadManager");
        nsFactory = new NamespaceBundleFactory(pulsar1, Hashing.crc32());
        sleep(100);
    }

    @AfterMethod(alwaysRun = true)
    void shutdown() throws Exception {
        log.info("--- Shutting down ---");
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }

        if (admin1 != null) {
            admin1.close();
            admin1 = null;
        }
        if (admin2 != null) {
            admin2.close();
            admin2 = null;
        }

        if (pulsar2 != null) {
            pulsar2.close();
            pulsar2 = null;
        }
        if (pulsar1 != null) {
            pulsar1.close();
            pulsar1 = null;
        }
        if (pulsar3 != null && pulsar3.isRunning()) {
            pulsar3.close();
        }
        pulsar3 = null;
        if (bkEnsemble != null) {
            bkEnsemble.stop();
            bkEnsemble = null;
        }
    }

    private NamespaceBundle makeBundle(final String tenant, final String namespace) {
        return nsFactory.getBundle(NamespaceName.get(tenant, namespace),
                Range.range(NamespaceBundles.FULL_LOWER_BOUND, BoundType.CLOSED, NamespaceBundles.FULL_UPPER_BOUND,
                        BoundType.CLOSED));
    }

    private NamespaceBundle makeBundle(final String all) {
        return makeBundle(all, all);
    }

    private String mockBundleName(final int i) {
        return String.format("%d/%d/0x00000000_0xffffffff", i, i);
    }

    @Test
    public void testFollowerSkipsLoadShedding() {
        Awaitility.await().until(() -> pulsar1.getLeaderElectionService().isLeader()
                || pulsar2.getLeaderElectionService().isLeader());

        ModularLoadManagerImpl followerLoadManager = pulsar1.getLeaderElectionService().isLeader()
                ? secondaryLoadManager : primaryLoadManager;

        LoadSheddingStrategy loadSheddingStrategy = Mockito.mock(LoadSheddingStrategy.class);
        followerLoadManager.setLoadSheddingStrategy(loadSheddingStrategy);

        followerLoadManager.doLoadShedding();

        verifyNoInteractions(loadSheddingStrategy);
    }

    @Test
    public void testMetadataSessionDisconnectionInvalidatesLeadershipAndLogsOnce() throws Exception {
        Awaitility.await().until(() -> pulsar1.getLeaderElectionService().isLeader()
                || pulsar2.getLeaderElectionService().isLeader());

        ModularLoadManagerImpl leaderLoadManager = spy(pulsar1.getLeaderElectionService().isLeader()
                ? primaryLoadManager : secondaryLoadManager);
        assertTrue(leaderLoadManager.isLeader());

        try (TestLogAppender appender = TestLogAppender.create(ModularLoadManagerImpl.class)) {
            leaderLoadManager.handleMetadataSessionEvent(SessionEvent.ConnectionLost);
            leaderLoadManager.handleMetadataSessionEvent(SessionEvent.SessionLost);

            assertFalse(leaderLoadManager.isLeader());
            assertEquals(appender.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.WARN)
                    .filter(event -> event.getMessage().getFormattedMessage()
                            .contains("leader-only operations will be skipped"))
                    .count(), 1L);
        }
    }

    @DataProvider
    public Object[][] sheddingStrategies() {
        return new Object[][] {
                {AvgShedder.class}, {ThresholdShedder.class}, {OverloadShedder.class}, {UniformLoadShedder.class}
        };
    }

    @Test(dataProvider = "sheddingStrategies")
    public void testPolicyVetoDoesNotConsumeSheddingBudget(Class<? extends LoadSheddingStrategy> strategy)
            throws Exception {
        ServiceConfiguration conf = pulsar1.getConfiguration();
        conf.setLoadBalancerLoadSheddingStrategy(strategy.getName());
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(1);
        conf.setMaxUnloadBundleNumPerShedding(1);
        @Cleanup("stop")
        var manager = spy(new LoadManagerWithoutNotifications());
        manager.initialize(pulsar1);
        doReturn(true).when(manager).isLeader();
        doReturn(Set.of(primaryBrokerId, secondaryBrokerId)).when(manager).getAvailableBrokers();
        doReturn(Optional.of(secondaryBrokerId)).when(manager).selectBroker(any());
        doNothing().when(manager).unloadNamespaceBundle(any(), any(), any());

        LoadData loadData = manager.getLoadData();
        LocalBrokerData busy = new LocalBrokerData();
        busy.setCpu(new ResourceUsage(90, 100));
        busy.setMsgThroughputIn(100 * 1024 * 1024);
        loadData.getBrokerData().put(primaryBrokerId, new BrokerData(busy));
        LocalBrokerData idle = new LocalBrokerData();
        idle.setCpu(new ResourceUsage(10, 100));
        idle.setMsgThroughputIn(10 * 1024 * 1024);
        loadData.getBrokerData().put(secondaryBrokerId, new BrokerData(idle));

        // The largest bundle alone would exhaust the traffic target or the one-bundle limit.
        String range = "0x00000000_0xffffffff";
        Map.of("public/isolated", 40, "public/anti-affinity", 35, "public/movable", 25).forEach((namespace, mib) -> {
            String bundle = namespace + "/" + range;
            BundleData data = new BundleData(1, 1);
            data.getShortTermData().setMsgThroughputIn(mib * 1024 * 1024);
            data.getShortTermData().setMsgRateIn(mib * 100);
            loadData.getBundleData().put(bundle, data);
            busy.getBundles().add(bundle);
        });
        doReturn(false).when(manager).shouldNamespacePoliciesUnload("public/isolated", range, primaryBrokerId);
        doReturn(false).when(manager).shouldAntiAffinityNamespaceUnload("public/anti-affinity", range, primaryBrokerId);

        manager.doLoadShedding();

        verify(manager).shouldNamespacePoliciesUnload("public/isolated", range, primaryBrokerId);
        assertThat(loadData.getRecentlyUnloadedBundles()).containsOnlyKeys("public/movable/" + range);
        verify(manager).shouldAntiAffinityNamespaceUnload("public/anti-affinity", range, primaryBrokerId);
        verify(manager).unloadNamespaceBundle("public/movable", range, secondaryBrokerId);

        // Reconsider the previously vetoed bundle next round, this time with a message rate imbalance.
        doReturn(true).when(manager).shouldAntiAffinityNamespaceUnload("public/anti-affinity", range, primaryBrokerId);
        busy.setMsgRateIn(10_000);
        idle.setMsgRateIn(1_000);
        manager.doLoadShedding();

        verify(manager).unloadNamespaceBundle("public/anti-affinity", range, secondaryBrokerId);
        assertThat(loadData.getRecentlyUnloadedBundles())
                .containsOnlyKeys("public/movable/" + range, "public/anti-affinity/" + range);
    }

    @Test
    public void testLoadSheddingStopsWhenLeadershipChangesBeforeUnload() throws Exception {
        Awaitility.await().until(() -> primaryLoadManager.getAvailableBrokers().size() > 1);

        AtomicBoolean leader = new AtomicBoolean(true);
        ModularLoadManagerImpl loadManagerSpy = spy(primaryLoadManager);
        doAnswer(invocation -> leader.get()).when(loadManagerSpy).isLeader();

        LoadSheddingStrategy loadSheddingStrategy = Mockito.mock(LoadSheddingStrategy.class);
        loadManagerSpy.setLoadSheddingStrategy(loadSheddingStrategy);
        when(loadSheddingStrategy.findBundlesForUnloading(any(), any()))
                .thenReturn(ImmutableMultimap.of(primaryBrokerId, mockBundleName(1),
                        primaryBrokerId, mockBundleName(2)));
        doAnswer(invocation -> true).when(loadManagerSpy).shouldNamespacePoliciesUnload(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        doAnswer(invocation -> true).when(loadManagerSpy).shouldAntiAffinityNamespaceUnload(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        doAnswer(invocation -> {
            leader.set(false);
            return Optional.of(secondaryBrokerId);
        }).when(loadManagerSpy).selectBroker(any());
        doNothing().when(loadManagerSpy).unloadNamespaceBundle(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        loadManagerSpy.doLoadShedding();

        verify(loadSheddingStrategy).onUnloadAttemptCompleted();

        verify(loadManagerSpy, Mockito.times(1)).selectBroker(any());
        verify(loadManagerSpy, Mockito.never()).unloadNamespaceBundle(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testLoadSheddingPublishesMetricsWhenLeadershipChangesAfterUnload() throws Exception {
        Awaitility.await().until(() -> primaryLoadManager.getAvailableBrokers().size() > 1);

        String firstBundle = mockBundleName(1);
        String secondBundle = mockBundleName(2);
        AtomicBoolean leader = new AtomicBoolean(true);
        ModularLoadManagerImpl loadManagerSpy = spy(primaryLoadManager);
        doAnswer(invocation -> leader.get()).when(loadManagerSpy).isLeader();

        LoadSheddingStrategy loadSheddingStrategy = Mockito.mock(LoadSheddingStrategy.class);
        loadManagerSpy.setLoadSheddingStrategy(loadSheddingStrategy);
        when(loadSheddingStrategy.findBundlesForUnloading(any(), any()))
                .thenReturn(ImmutableMultimap.of(primaryBrokerId, firstBundle, primaryBrokerId, secondBundle));
        doAnswer(invocation -> true).when(loadManagerSpy).shouldNamespacePoliciesUnload(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        doAnswer(invocation -> true).when(loadManagerSpy).shouldAntiAffinityNamespaceUnload(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        doAnswer(invocation -> Optional.of(secondaryBrokerId)).when(loadManagerSpy).selectBroker(any());
        doAnswer(invocation -> {
            leader.set(false);
            return null;
        }).when(loadManagerSpy).unloadNamespaceBundle(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        loadManagerSpy.doLoadShedding();

        verify(loadSheddingStrategy).onUnloadAttemptCompleted();

        verify(loadManagerSpy, Mockito.times(1)).unloadNamespaceBundle(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        assertTrue(loadManagerSpy.getLoadData().getRecentlyUnloadedBundles().containsKey(firstBundle));
        assertFalse(loadManagerSpy.getLoadData().getRecentlyUnloadedBundles().containsKey(secondBundle));
        Metrics unloadMetrics = loadManagerSpy.getLoadBalancingMetrics().stream()
                .filter(metric -> "bundleUnloading".equals(metric.getDimension("metric")))
                .findFirst()
                .orElseThrow();
        assertEquals(unloadMetrics.getMetrics().get("brk_lb_unload_broker_total"), 1L);
        assertEquals(unloadMetrics.getMetrics().get("brk_lb_unload_bundle_total"), 1L);
    }

    @Test
    public void testBundleSplitDoesNotCleanUpWhenLeadershipIsLostBeforeSplit() throws Exception {
        Awaitility.await().until(() -> primaryLoadManager.getAvailableBrokers().size() > 1);
        pulsar1.getConfiguration().setLoadBalancerAutoBundleSplitEnabled(true);
        pulsar1.getConfiguration().setLoadBalancerAutoUnloadSplitBundlesEnabled(true);
        primaryLoadManager.updateAll();

        String tenant = "split-leadership-loss";
        String namespace = "test";
        admin1.clusters().createCluster("use", ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Set.of("appid1"), Set.of("use")));
        admin1.namespaces().createNamespace(tenant + "/" + namespace);

        String topic = "persistent://" + tenant + "/" + namespace + "/topic";
        String bundle = pulsar1.getNamespaceService().getBundle(TopicName.get(topic)).toString();
        BundleData bundleData = new BundleData(10, 1000);
        primaryLoadManager.getLoadData().getBundleData().put(bundle, bundleData);
        String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundle);
        MetadataCache<BundleData> metadataCache = pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class);
        metadataCache.create(bundleDataPath, bundleData).join();

        ModularLoadManagerImpl loadManagerSpy = spy(primaryLoadManager);
        BundleSplitStrategy splitStrategy = (__, ___) -> Map.of(bundle, primaryBrokerId);
        loadManagerSpy.setBundleSplitStrategy(splitStrategy);
        AtomicBoolean leader = new AtomicBoolean(true);
        doAnswer(invocation -> leader.get()).when(loadManagerSpy).isLeader();
        doAnswer(invocation -> {
            leader.set(false);
            return true;
        }).when(loadManagerSpy).shouldNamespacePoliciesUnload(
                Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        loadManagerSpy.checkNamespaceBundleSplit();

        assertTrue(loadManagerSpy.getLoadData().getBundleData().containsKey(bundle));
        assertTrue(metadataCache.get(bundleDataPath).join().isPresent());
    }

    @Test
    public void testSynchronousWriteRejectsUpdateWorker() throws Exception {
        CompletableFuture<Void> round = primaryLoadManager.getUpdateExecutor().submit(() -> {
            expectThrows(IllegalStateException.class, primaryLoadManager::writeBundleDataOnZooKeeper);
            return primaryLoadManager.writeBundleDataOnZooKeeperAsync();
        }).get(10, TimeUnit.SECONDS);
        round.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testBundleDataWriteStopsWhenLeadershipChangesBeforeMetadataWrite() throws Exception {
        String bundle = mockBundleName(99);
        BundleData bundleData = new BundleData(10, 1000);
        String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundle);
        MetadataCache<BundleData> metadataCache = pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class);
        metadataCache.create(bundleDataPath, bundleData).join();

        Awaitility.await().until(() -> primaryLoadManager.getLoadData().getBrokerData().containsKey(primaryBrokerId));
        AtomicInteger leaderChecks = new AtomicInteger();
        ModularLoadManagerImpl loadManagerSpy = spy(primaryLoadManager);
        LoadData loadData = loadManagerSpy.getLoadData();
        loadData.getBundleData().clear();
        loadData.getBundleData().put(bundle, bundleData);
        loadData.getBrokerData().get(primaryBrokerId).getLocalData().getLastStats()
                .put(bundle, new NamespaceBundleStats());
        doAnswer(invocation -> leaderChecks.getAndIncrement() < 2).when(loadManagerSpy).isLeader();

        loadManagerSpy.writeBundleDataOnZooKeeper();

        assertEquals(metadataCache.getWithStats(bundleDataPath).get().get().getStat().getVersion(), 0);
    }

    @Test
    public void testBundleDataAggregationDoesNotDeleteAfterLeadershipLoss() throws Exception {
        String bundle = mockBundleName(100);
        BundleData bundleData = new BundleData(10, 1000);
        String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundle);
        MetadataCache<BundleData> metadataCache = pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class);
        metadataCache.create(bundleDataPath, bundleData).join();

        Awaitility.await().until(() -> primaryLoadManager.getLoadData().getBrokerData().containsKey(primaryBrokerId));
        AtomicInteger leaderChecks = new AtomicInteger();
        ModularLoadManagerImpl loadManagerSpy = spy(primaryLoadManager);
        LoadData loadData = loadManagerSpy.getLoadData();
        loadData.getBundleData().clear();
        loadData.getBundleData().put(bundle, bundleData);
        doAnswer(invocation -> leaderChecks.getAndIncrement() == 0).when(loadManagerSpy).isLeader();

        loadManagerSpy.writeBundleDataOnZooKeeper();

        assertTrue(metadataCache.get(bundleDataPath).join().isPresent());
    }

    // Test disabled since it's depending on CPU usage in the machine
    @Test(enabled = false)
    public void testCandidateConsistency() throws Exception {
        boolean foundFirst = false;
        boolean foundSecond = false;
        // After 2 selections, the load balancer should select both brokers due to preallocation.
        for (int i = 0; i < 2; ++i) {
            final ServiceUnitId serviceUnit = makeBundle(Integer.toString(i));
            final String broker = primaryLoadManager.selectBrokerForAssignment(serviceUnit).get();
            if (broker.equals(primaryBrokerId)) {
                foundFirst = true;
            } else {
                foundSecond = true;
            }
        }

        assertTrue(foundFirst);
        assertTrue(foundSecond);

        // Now disable the secondary broker.
        secondaryLoadManager.disableBroker();

        LoadData loadData = (LoadData) getField(primaryLoadManager, "loadData");

        // Make sure the second broker is not in the internal map.
        Awaitility.await().untilAsserted(() -> assertFalse(loadData.getBrokerData().containsKey(secondaryBrokerId)));

        // Try 5 more selections, ensure they all go to the first broker.
        for (int i = 2; i < 7; ++i) {
            final ServiceUnitId serviceUnit = makeBundle(Integer.toString(i));
            assertEquals(primaryLoadManager.selectBrokerForAssignment(serviceUnit), primaryBrokerId);
        }
    }

    // Test that bundles belonging to the same namespace are distributed evenly among brokers.

    // Test disabled since it's depending on CPU usage in the machine
    @Test(enabled = false)
    public void testEvenBundleDistribution() throws Exception {
        final NamespaceBundle[] bundles = LoadBalancerTestingUtils.makeBundles(nsFactory, "test", "test", 16);
        int numAssignedToPrimary = 0;
        int numAssignedToSecondary = 0;
        final BundleData bundleData = new BundleData(10, 1000);
        final TimeAverageMessageData longTermMessageData = new TimeAverageMessageData(1000);
        longTermMessageData.setMsgRateIn(1000);
        bundleData.setLongTermData(longTermMessageData);
        final String firstBundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[0]);
        // Write long message rate for first bundle to ensure that even bundle distribution is not a coincidence of
        // balancing by message rate. If we were balancing by message rate, one of the brokers should only have this
        // one bundle.
        pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class).create(firstBundleDataPath,
                bundleData).join();
        for (final NamespaceBundle bundle : bundles) {
            if (primaryLoadManager.selectBrokerForAssignment(bundle).equals(primaryBrokerId)) {
                ++numAssignedToPrimary;
            } else {
                ++numAssignedToSecondary;
            }
            if ((numAssignedToPrimary + numAssignedToSecondary) % 2 == 0) {
                // On even number of assignments, assert that an equal number of bundles have been assigned between
                // them.
                assertEquals(numAssignedToPrimary, numAssignedToSecondary);
            }
        }
    }



    @Test
    public void testBrokerAffinity() throws Exception {
        // Start broker 3
        pulsar3.start();

        final String tenant = "test";
        final String cluster = "use";
        String namespace = tenant + "/" + "test";
        String topic = "persistent://" + namespace + "/my-topic1";
        admin1.clusters().createCluster(cluster, ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(namespace, 16);

        String topicLookup = admin1.lookups().lookupTopic(topic);
        String bundleRange = admin1.lookups().getBundleRange(topic);

        String brokerServiceUrl = pulsar1.getBrokerServiceUrl();
        String brokerId = pulsar1.getBrokerId();
        log.debug().attr("topicLookup", topicLookup).log("initial broker service url");
        Random rand = new Random();

        if (topicLookup.equals(brokerServiceUrl)) {
            int x = rand.nextInt(2);
            if (x == 0) {
                brokerId = pulsar2.getBrokerId();
                brokerServiceUrl = pulsar2.getBrokerServiceUrl();
            } else {
                brokerId = pulsar3.getBrokerId();
                brokerServiceUrl = pulsar3.getBrokerServiceUrl();
            }
        }
        log.debug().attr("brokerServiceUrl", brokerServiceUrl).attr("brokerId", brokerId)
                .log("destination broker service url");
        String leaderBrokerId = admin1.brokers().getLeaderBroker().getBrokerId();
        log.debug().attr("leaderBrokerId", leaderBrokerId)
                .attr("broker1Id", pulsar1.getBrokerId())
                .log("leader lookup address");
        // Make a call to broker which is not a leader
        if (!leaderBrokerId.equals(pulsar1.getBrokerId())) {
            admin1.namespaces().unloadNamespaceBundle(namespace, bundleRange, brokerId);
        } else {
            admin2.namespaces().unloadNamespaceBundle(namespace, bundleRange, brokerId);
        }

        sleep(2000);
        String topicLookupAfterUnload = admin1.lookups().lookupTopic(topic);
        log.debug().attr("topicLookup", topicLookupAfterUnload).log("final broker service url");
        Assert.assertEquals(brokerServiceUrl, topicLookupAfterUnload);
    }

    @Test
    public void testBrokerAffinityLookupUsesFullBundleName() throws Exception {
        String affinityBroker1 = pulsar1.getBrokerId();
        String affinityBroker2 = pulsar2.getBrokerId();
        NamespaceBundle bundle1 = makeBundle("tenant-1", "ns-1");
        NamespaceBundle bundle2 = makeBundle("tenant-1", "ns-2");
        primaryLoadManager.updateAll();

        LoadManager wrapper = pulsar1.getLoadManager().get();
        wrapper.setNamespaceBundleAffinity(bundle1.toString(), affinityBroker1);
        wrapper.setNamespaceBundleAffinity(bundle2.toString(), affinityBroker2);

        Optional<ResourceUnit> leastLoadedBroker1 = wrapper.getLeastLoaded(bundle1);
        Optional<ResourceUnit> leastLoadedBroker2 = wrapper.getLeastLoaded(bundle2);

        Assert.assertTrue(leastLoadedBroker1.isPresent());
        Assert.assertTrue(leastLoadedBroker2.isPresent());
        Assert.assertEquals(leastLoadedBroker1.get().getResourceId(), affinityBroker1);
        Assert.assertEquals(leastLoadedBroker2.get().getResourceId(), affinityBroker2);
    }

    @Test
    public void testPreallocatedBundleLookupDoesNotWaitForMetadata() throws Exception {
        NamespaceBundle bundle = makeBundle("tenant-1", "ns-1");
        primaryLoadManager.updateAll();
        String broker = primaryLoadManager.selectBrokerForAssignmentAsync(bundle).get(10, TimeUnit.SECONDS).get();
        BundleData bundleData = primaryLoadManager.getBundleDataOrDefaultAsync(bundle.toString()).join();
        ModularLoadManagerImpl lm = spy(primaryLoadManager);
        CompletableFuture<BundleData> pendingBundleData = new CompletableFuture<>();
        CompletableFuture<Set<String>> pendingBrokers = new CompletableFuture<>();
        doReturn(pendingBundleData).when(lm).getBundleDataOrDefaultAsync(bundle.toString());
        doReturn(pendingBrokers).when(lm).getAvailableBrokersAsync();

        try {
            // Hold metadata futures pending to prove the preallocated answer does not wait for them.
            assertEquals(lm.selectBrokerForAssignmentAsync(bundle).get(1, TimeUnit.SECONDS), Optional.of(broker));
            assertEquals(CompletableFuture.supplyAsync(() -> lm.selectBrokerForAssignment(bundle), executor)
                            .get(1, TimeUnit.SECONDS),
                    Optional.of(broker));
        } finally {
            pendingBrokers.complete(Set.of(pulsar1.getBrokerId(), pulsar2.getBrokerId()));
            pendingBundleData.complete(bundleData != null ? bundleData : new BundleData());
        }
    }

    @Test
    public void testBrokerAffinityAppliesToEveryLookupUntilOwned() throws Exception {
        NamespaceBundle bundle = makeBundle("tenant-1", "ns-1");
        primaryLoadManager.updateAll();
        // A previous assignment is preallocated before the bundle is unloaded to a destination broker.
        String preallocatedBroker = primaryLoadManager.selectBrokerForAssignment(bundle).get();
        String affinityBroker = preallocatedBroker.equals(pulsar1.getBrokerId())
                ? pulsar2.getBrokerId() : pulsar1.getBrokerId();

        LoadManager wrapper = pulsar1.getLoadManager().get();
        wrapper.setNamespaceBundleAffinity(bundle.toString(), affinityBroker);

        for (int i = 0; i < 10; i++) {
            assertEquals(wrapper.getLeastLoaded(bundle).get().getResourceId(), affinityBroker);
        }
    }

    @Test
    public void testBrokerAffinityTakesPrecedenceOverPreallocationAsync() throws Exception {
        NamespaceBundle bundle = makeBundle("tenant-1", "ns-1");
        primaryLoadManager.updateAll();
        String preallocatedBroker = primaryLoadManager.selectBrokerForAssignment(bundle).get();
        String affinityBroker = preallocatedBroker.equals(pulsar1.getBrokerId())
                ? pulsar2.getBrokerId() : pulsar1.getBrokerId();

        LoadManager wrapper = pulsar1.getLoadManager().get();
        wrapper.setNamespaceBundleAffinity(bundle.toString(), affinityBroker);

        for (int i = 0; i < 10; i++) {
            assertEquals(wrapper.getLeastLoadedAsync(bundle).get(10, TimeUnit.SECONDS).get().getResourceId(),
                    affinityBroker);
        }
    }

    @Test
    public void testBrokerAffinityToUnavailableBrokerIsIgnored() throws Exception {
        NamespaceBundle bundle = makeBundle("tenant-1", "ns-1");
        primaryLoadManager.updateAll();

        LoadManager wrapper = pulsar1.getLoadManager().get();
        wrapper.setNamespaceBundleAffinity(bundle.toString(), "unavailable-broker");

        String broker = wrapper.getLeastLoaded(bundle).get().getResourceId();
        assertTrue(Set.of(pulsar1.getBrokerId(), pulsar2.getBrokerId()).contains(broker));
        // The affinity is consumed, so the next lookup gets the same preallocated broker.
        assertEquals(wrapper.getLeastLoaded(bundle).get().getResourceId(), broker);
    }

    /**
     * It verifies that once broker owns max-number of topics: load-manager doesn't allocates new bundles to that broker
     * unless all the brokers are in same state.
     *
     * <pre>
     * 1. Create a bundle whose bundle-resource-quota will contain max-topics
     * 2. Load-manager assigns broker to this bundle so, assigned broker is overloaded with max-topics
     * 3. For any new further bundles: broker assigns different brokers.
     * </pre>
     *
     * @throws Exception
     */
    @Test
    public void testMaxTopicDistributionToBroker() throws Exception {
        // Ignore the host's real CPU usage: on a busy machine a broker reads as overloaded, and selectBroker then
        // falls back to all the brokers, the one above the max topics included.
        pulsar1.getConfiguration().setLoadBalancerCPUResourceWeight(0);

        final int totalBundles = 50;
        final NamespaceBundle[] bundles = LoadBalancerTestingUtils.makeBundles(nsFactory, "test", "test",
                totalBundles);
        final BundleData bundleData = new BundleData(10, 1000);
        // it sets max topics under this bundle so, owner of this broker reaches max-topic threshold
        bundleData.setTopics(pulsar1.getConfiguration().getLoadBalancerBrokerMaxTopics() + 10);
        final TimeAverageMessageData longTermMessageData = new TimeAverageMessageData(1000);
        longTermMessageData.setMsgRateIn(1000);
        bundleData.setLongTermData(longTermMessageData);
        final String firstBundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[0]);
        pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class)
                .create(firstBundleDataPath, bundleData).join();
        String maxTopicOwnedBroker = primaryLoadManager.selectBrokerForAssignment(bundles[0]).get();

        for (int i = 1; i < totalBundles; i++) {
            assertNotEquals(primaryLoadManager.selectBrokerForAssignment(bundles[i]).get(), maxTopicOwnedBroker);
        }
    }

    /**
     * It verifies that the load-manager of leader broker only write topK * brokerCount bundles to zk.
     */
    @Test
    public void testFilterBundlesWhileWritingToMetadataStore() throws Exception {
        Map<String, PulsarService> pulsarServices = new HashMap<>();
        pulsarServices.put(pulsar1.getWebServiceAddress(), pulsar1);
        pulsarServices.put(pulsar2.getWebServiceAddress(), pulsar2);
        MetadataCache<BundleData> metadataCache = pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class);
        String protocol = "http://";
        PulsarService leaderBroker = pulsarServices.get(protocol + pulsar1.getLeaderElectionService()
                .getCurrentLeader().get().getBrokerId());
        ModularLoadManagerImpl loadManager = (ModularLoadManagerImpl) getField(
                leaderBroker.getLoadManager().get(), "loadManager");
        int topK = 1;
        leaderBroker.getConfiguration().setLoadBalancerMaxNumberOfBundlesInBundleLoadReport(topK);
        // there are two broker in cluster, so total bundle count will be topK * 2
        int exportBundleCount = topK * 2;

        // create and configure bundle-data
        final int totalBundles = 5;
        final NamespaceBundle[] bundles = LoadBalancerTestingUtils.makeBundles(
                nsFactory, "test", "test", totalBundles);
        LoadData loadData = (LoadData) getField(loadManager, "loadData");
        for (int i = 0; i < totalBundles; i++) {
            final BundleData bundleData = new BundleData(10, 1000);
            final String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[i]);
            final TimeAverageMessageData longTermMessageData = new TimeAverageMessageData(1000);
            longTermMessageData.setMsgThroughputIn(1000 * i);
            longTermMessageData.setMsgThroughputOut(1000 * i);
            longTermMessageData.setMsgRateIn(1000 * i);
            longTermMessageData.setNumSamples(1000);
            bundleData.setLongTermData(longTermMessageData);
            loadData.getBundleData().put(bundles[i].toString(), bundleData);
            loadData.getBrokerData().get(leaderBroker.getWebServiceAddress().substring(protocol.length()))
                    .getLocalData().getLastStats().put(bundles[i].toString(), new NamespaceBundleStats());
            metadataCache.create(bundleDataPath, bundleData).join();
        }
        for (int i = 0; i < totalBundles; i++) {
            final String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[i]);
            assertEquals(metadataCache.getWithStats(bundleDataPath).get().get().getStat().getVersion(), 0);
        }

        // update bundle data to zk and verify
        loadManager.writeBundleDataOnZooKeeper();
        int filterBundleCount = totalBundles - exportBundleCount;
        for (int i = 0; i < filterBundleCount; i++) {
            final String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[i]);
            assertEquals(metadataCache.getWithStats(bundleDataPath).get().get().getStat().getVersion(), 0);
        }
        for (int i = filterBundleCount; i < totalBundles; i++) {
            final String bundleDataPath = String.format("%s/%s", BUNDLE_DATA_BASE_PATH, bundles[i]);
            assertEquals(metadataCache.getWithStats(bundleDataPath).get().get().getStat().getVersion(), 1);
        }
    }

    // Test that load shedding works
    @Test
    public void testLoadShedding() throws Exception {
        final NamespaceBundleStats stats1 = new NamespaceBundleStats();
        final NamespaceBundleStats stats2 = new NamespaceBundleStats();
        stats1.msgRateIn = 100;
        stats1.msgThroughputIn = 100;
        stats2.msgRateIn = 200;
        stats2.msgThroughputIn = 200;
        final Map<String, NamespaceBundleStats> statsMap = new ConcurrentHashMap<>();
        statsMap.put(mockBundleName(1), stats1);
        statsMap.put(mockBundleName(2), stats2);
        final LocalBrokerData localBrokerData = new LocalBrokerData();
        localBrokerData.update(new SystemResourceUsage(), statsMap);
        final Namespaces namespacesSpy1 = spy(pulsar1.getAdminClient().namespaces());
        AtomicReference<String> bundleReference = new AtomicReference<>();
        doAnswer(invocation -> {
            bundleReference.set(invocation.getArguments()[0].toString() + '/' + invocation.getArguments()[1]);
            return null;
        }).when(namespacesSpy1).unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        AtomicReference<Optional<String>> selectedBrokerRef = new AtomicReference<>();
        ModularLoadManagerImpl primaryLoadManagerSpy = spy(primaryLoadManager);
        doAnswer(invocation -> {
            ServiceUnitId serviceUnitId = (ServiceUnitId) invocation.getArguments()[0];
            Optional<String> broker = primaryLoadManager.selectBroker(serviceUnitId);
            selectedBrokerRef.set(broker);
            return broker;
        }).when(primaryLoadManagerSpy).selectBroker(any());

        setField(pulsar1.getAdminClient(), "namespaces", namespacesSpy1);
        pulsar1.getConfiguration().setLoadBalancerEnabled(true);
        final LoadData loadData = (LoadData) getField(primaryLoadManagerSpy, "loadData");
        final Map<String, BrokerData> brokerDataMap = loadData.getBrokerData();
        final BrokerData brokerDataSpy1 = spy(brokerDataMap.get(primaryBrokerId));
        when(brokerDataSpy1.getLocalData()).thenReturn(localBrokerData);
        brokerDataMap.put(primaryBrokerId, brokerDataSpy1);
        // Need to update all the bundle data for the shredder to see the spy.
        primaryLoadManagerSpy.handleDataNotification(new Notification(NotificationType.Created,
                LoadManager.LOADBALANCE_BROKERS_ROOT + "/broker:8080"));

        sleep(100);
        localBrokerData.setCpu(new ResourceUsage(80, 100));
        primaryLoadManagerSpy.doLoadShedding();

        // 80% is below overload threshold: verify nothing is unloaded.
        verify(namespacesSpy1, Mockito.times(0))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        localBrokerData.setCpu(new ResourceUsage(90, 100));
        primaryLoadManagerSpy.doLoadShedding();
        // Most expensive bundle will be unloaded.
        verify(namespacesSpy1, Mockito.times(1))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        assertEquals(bundleReference.get(), mockBundleName(2));
        assertEquals(selectedBrokerRef.get().get(), secondaryBrokerId);

        primaryLoadManagerSpy.doLoadShedding();
        // Now less expensive bundle will be unloaded (normally other bundle would move off and nothing would be
        // unloaded, but this is not the case due to the spy's behavior).
        verify(namespacesSpy1, Mockito.times(2))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        assertEquals(bundleReference.get(), mockBundleName(1));
        assertEquals(selectedBrokerRef.get().get(), secondaryBrokerId);

        primaryLoadManagerSpy.doLoadShedding();
        // Now both are in grace period: neither should be unloaded.
        verify(namespacesSpy1, Mockito.times(2))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
        assertEquals(selectedBrokerRef.get().get(), secondaryBrokerId);

        // Test bundle transfer to same broker

        loadData.getRecentlyUnloadedBundles().clear();
        primaryLoadManagerSpy.doLoadShedding();
        verify(namespacesSpy1, Mockito.times(3))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());

        loadData.getRecentlyUnloadedBundles().clear();
        primaryLoadManagerSpy.doLoadShedding();
        // The bundle shouldn't be unloaded because the broker is the same.
        verify(namespacesSpy1, Mockito.times(4))
                .unloadNamespaceBundle(Mockito.anyString(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testLoadSheddingPassesBundleNameAndCompletesAttempt() throws Exception {
        RecordingLoadSheddingStrategy.reset();
        String strategyClass = RecordingLoadSheddingStrategy.class.getName();
        pulsar3.getConfiguration().setLoadBalancerEnabled(true);
        pulsar3.getConfiguration().setLoadBalancerLoadPlacementStrategy(strategyClass);
        pulsar3.getConfiguration().setLoadBalancerLoadSheddingStrategy(strategyClass);
        pulsar3.start();

        ModularLoadManagerWrapper loadManagerWrapper = (ModularLoadManagerWrapper) pulsar3.getLoadManager().get();
        ModularLoadManagerImpl loadManager = spy((ModularLoadManagerImpl) loadManagerWrapper.getLoadManager());
        doAnswer(invocation -> true).when(loadManager).isLeader();
        Awaitility.await().untilAsserted(() -> assertTrue(loadManager.getAvailableBrokers().size() > 1));

        NamespaceBundle bundle = makeBundle("test", "load-shedding-strategy");
        RecordingLoadSheddingStrategy strategy = RecordingLoadSheddingStrategy.getInstance();
        assertTrue(strategy != null);
        strategy.setBundlesToUnload(primaryBrokerId, bundle.toString());

        loadManager.doLoadShedding();

        assertEquals(strategy.getBundlePassedToSelector(), bundle.toString());
        assertEquals(strategy.getCompletedAttempts(), 1);

        strategy.failNextPlanning();
        expectThrows(IllegalStateException.class, loadManager::doLoadShedding);
        assertEquals(strategy.getCompletedAttempts(), 2);
    }

    @Test
    public void testOverloadRetryUsesBundleAwareSelectionWithoutRemovingCandidates() throws Exception {
        // Force every populated broker report through the overload retry branch without mutating live load data.
        pulsar1.getConfiguration().setLoadBalancerBrokerOverloadedThresholdPercentage(-1);
        LoadData loadData = primaryLoadManager.getLoadData();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(primaryLoadManager.getAvailableBrokers().size() > 1);
            assertTrue(loadData.getBrokerData().keySet().containsAll(primaryLoadManager.getAvailableBrokers()));
        });
        AtomicInteger bundleAwareSelectionCount = new AtomicInteger();
        AtomicInteger legacySelectionCount = new AtomicInteger();
        AtomicReference<String> firstSelectedBroker = new AtomicReference<>();
        AtomicReference<Set<String>> retryCandidates = new AtomicReference<>();
        ModularLoadManagerStrategy strategy = new ModularLoadManagerStrategy() {
            @Override
            public Optional<String> selectBroker(Set<String> candidates, BundleData bundleToAssign, LoadData data,
                                                 ServiceConfiguration conf) {
                legacySelectionCount.incrementAndGet();
                return Optional.empty();
            }

            @Override
            public Optional<String> selectBrokerForBundle(Set<String> candidates, String bundle,
                                                           BundleData bundleToAssign, LoadData data,
                                                           ServiceConfiguration conf) {
                if (bundleAwareSelectionCount.incrementAndGet() == 1) {
                    String broker = candidates.iterator().next();
                    firstSelectedBroker.set(broker);
                    return Optional.of(broker);
                }
                retryCandidates.set(Set.copyOf(candidates));
                return Optional.of(firstSelectedBroker.get());
            }
        };
        primaryLoadManager.setPlacementStrategy(strategy);

        Optional<String> selectedBroker = primaryLoadManager.selectBroker(makeBundle("test", "overload-retry"));

        assertEquals(bundleAwareSelectionCount.get(), 2);
        assertEquals(legacySelectionCount.get(), 0);
        assertTrue(retryCandidates.get().contains(firstSelectedBroker.get()));
        assertEquals(selectedBroker, Optional.of(firstSelectedBroker.get()));
    }

    @Test
    public void testUnloadBundleMetric() throws Exception {
        final NamespaceBundleStats stats1 = new NamespaceBundleStats();
        final NamespaceBundleStats stats2 = new NamespaceBundleStats();
        stats1.msgRateIn = 100;
        stats1.msgThroughputIn = 100;
        stats2.msgRateIn = 200;
        stats2.msgThroughputIn = 200;
        final Map<String, NamespaceBundleStats> statsMap = new ConcurrentHashMap<>();
        statsMap.put(mockBundleName(1), stats1);
        statsMap.put(mockBundleName(2), stats2);
        final LocalBrokerData localBrokerData = new LocalBrokerData();
        localBrokerData.update(new SystemResourceUsage(), statsMap);
        final Namespaces namespacesSpy1 = spy(pulsar1.getAdminClient().namespaces());
        doNothing().when(namespacesSpy1).unloadNamespaceBundle(Mockito.anyString(),
                Mockito.anyString(), Mockito.anyString());
        setField(pulsar1.getAdminClient(), "namespaces", namespacesSpy1);
        ModularLoadManagerImpl primaryLoadManagerSpy = spy(primaryLoadManager);

        pulsar1.getConfiguration().setLoadBalancerEnabled(true);
        final LoadData loadData = (LoadData) getField(primaryLoadManagerSpy, "loadData");

        final Map<String, BrokerData> brokerDataMap = loadData.getBrokerData();
        final BrokerData brokerDataSpy1 = spy(brokerDataMap.get(primaryBrokerId));
        when(brokerDataSpy1.getLocalData()).thenReturn(localBrokerData);
        brokerDataMap.put(primaryBrokerId, brokerDataSpy1);
        // Need to update all the bundle data for the shredder to see the spy.
        primaryLoadManagerSpy.handleDataNotification(new Notification(NotificationType.Created,
                LoadManager.LOADBALANCE_BROKERS_ROOT + "/broker:8080"));

        sleep(100);

        // Most expensive bundle will be unloaded.
        localBrokerData.setCpu(new ResourceUsage(90, 100));
        primaryLoadManagerSpy.doLoadShedding();
        assertEquals(getField(primaryLoadManagerSpy, "unloadBundleCount"), 1L);
        assertEquals(getField(primaryLoadManagerSpy, "unloadBrokerCount"), 1L);

        // Now less expensive bundle will be unloaded
        primaryLoadManagerSpy.doLoadShedding();
        assertEquals(getField(primaryLoadManagerSpy, "unloadBundleCount"), 2L);
        assertEquals(getField(primaryLoadManagerSpy, "unloadBrokerCount"), 2L);

        // Now both are in grace period: neither should be unloaded.
        primaryLoadManagerSpy.doLoadShedding();
        assertEquals(getField(primaryLoadManagerSpy, "unloadBundleCount"), 2L);
        assertEquals(getField(primaryLoadManagerSpy, "unloadBrokerCount"), 2L);

        // clear the recently unloaded bundles to avoid the grace period
        loadData.getRecentlyUnloadedBundles().clear();

        // Test bundle to be unloaded is filtered.
        doAnswer(invocation -> {
            // return empty broker to avoid unloading the bundle
            return Optional.empty();
        }).when(primaryLoadManagerSpy).selectBroker(any());
        primaryLoadManagerSpy.doLoadShedding();

        assertEquals(getField(primaryLoadManagerSpy, "unloadBundleCount"), 2L);
        assertEquals(getField(primaryLoadManagerSpy, "unloadBrokerCount"), 2L);
    }

    // Test that ModularLoadManagerImpl will determine that writing local data to ZooKeeper is necessary if certain
    // metrics change by a percentage threshold.

    @Test
    public void testNeedBrokerDataUpdate() throws Exception {
        final LocalBrokerData lastData = new LocalBrokerData();
        final LocalBrokerData currentData = new LocalBrokerData();
        final ServiceConfiguration conf = pulsar1.getConfiguration();
        // Set this manually in case the default changes.
        conf.setLoadBalancerReportUpdateThresholdPercentage(5);
        // Easier to test using an uninitialized ModularLoadManagerImpl.
        final ModularLoadManagerImpl loadManager = new ModularLoadManagerImpl();
        setField(loadManager, "lastData", lastData);
        setField(loadManager, "localData", currentData);
        setField(loadManager, "conf", conf);
        Supplier<Boolean> needUpdate = () -> {
            try {
                return (Boolean) invokeSimpleMethod(loadManager, "needBrokerDataUpdate");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        lastData.setMsgRateIn(100);
        currentData.setMsgRateIn(104);
        // 4% difference: shouldn't trigger an update.
        assert (!needUpdate.get());
        currentData.setMsgRateIn(105.1);
        // 5% difference: should trigger an update (exactly 5% is flaky due to precision).
        assert (needUpdate.get());

        // Do similar tests for lower values.
        currentData.setMsgRateIn(94);
        assert (needUpdate.get());
        currentData.setMsgRateIn(95.1);
        assert (!needUpdate.get());

        // 0 to non-zero should always trigger an update.
        lastData.setMsgRateIn(0);
        currentData.setMsgRateIn(1e-8);
        assert (needUpdate.get());

        // non-zero to zero should trigger an update as long as the threshold is less than 100.
        lastData.setMsgRateIn(1e-8);
        currentData.setMsgRateIn(0);
        assert (needUpdate.get());

        // zero to zero should never trigger an update.
        currentData.setMsgRateIn(0);
        lastData.setMsgRateIn(0);
        assert (!needUpdate.get());

        // Minimally test other absolute values to ensure they are included.
        lastData.setCpu(new ResourceUsage(100, 1000));
        currentData.setCpu(new ResourceUsage(106, 1000));
        assert (!needUpdate.get());

        // Minimally test other absolute values to ensure they are included.
        lastData.setCpu(new ResourceUsage(100, 1000));
        currentData.setCpu(new ResourceUsage(206, 1000));
        assert (needUpdate.get());

        // set the resource weight of cpu to 0, so that it should not trigger an update
        conf.setLoadBalancerCPUResourceWeight(0);
        assert (!needUpdate.get());

        lastData.setCpu(new ResourceUsage());
        currentData.setCpu(new ResourceUsage());

        lastData.setMsgThroughputIn(100);
        currentData.setMsgThroughputIn(106);
        assert (needUpdate.get());
        currentData.setMsgThroughputIn(100);

        lastData.setNumBundles(100);
        currentData.setNumBundles(106);
        assert (needUpdate.get());

        currentData.setNumBundles(100);
        assert (!needUpdate.get());
    }

    public static class LoadManagerWithoutNotifications extends ModularLoadManagerImpl {
        @Override
        public void handleDataNotification(Notification notification) {
            // Exercise startup before the registration notification refreshes the load data.
        }
    }

    @Test
    public void testAssignmentBeforeBrokerReportRefresh() throws Exception {
        admin1.clusters().createCluster("use", ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        var failover = AutoFailoverPolicyData.builder().policyType(AutoFailoverPolicyType.min_available)
                .parameters(Map.of("min_limit", "1", "usage_threshold", "100")).build();
        admin1.clusters().createNamespaceIsolationPolicy("use", "failover", NamespaceIsolationData.builder()
                .namespaces(List.of("example/isolated-.*")).primary(List.of(primaryBrokerId))
                .secondary(List.of(secondaryBrokerId)).autoFailoverPolicy(failover).build());
        admin1.clusters().createNamespaceIsolationPolicy("use", "strict", NamespaceIsolationData.builder()
                .namespaces(List.of("example/strict")).primary(List.of(primaryBrokerId))
                .secondary(List.of("unregistered")).autoFailoverPolicy(failover).build());

        // Both brokers are registered, but the leader has only seen the secondary's report.
        @Cleanup("stop")
        var manager = new LoadManagerWithoutNotifications();
        manager.initialize(pulsar1);
        var reports = manager.getLoadData().getBrokerData();
        var secondary = new LocalBrokerData();
        secondary.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        reports.put(secondaryBrokerId, new BrokerData(secondary));
        Awaitility.await().untilAsserted(() ->
                assertEquals(manager.getAvailableBrokers(), Set.of(primaryBrokerId, secondaryBrokerId)));
        NamespaceBundle strict = makeBundle("example", "strict");
        for (var strategy : List.of(new AvgShedder(), new LeastLongTermMessageRate())) {
            manager.setPlacementStrategy(strategy);
            NamespaceBundle bundle = makeBundle("example", "isolated-" + strategy.getClass().getSimpleName());
            assertEquals(manager.selectBrokerForAssignmentAsync(bundle).get(10, TimeUnit.SECONDS),
                    Optional.of(secondaryBrokerId));
            assertEquals(manager.selectBrokerForAssignment(strict), Optional.empty());
        }

        // A partial report cannot be used even for an explicit destination or an overload retry.
        reports.put(primaryBrokerId, new BrokerData(null));
        pulsar1.getConfiguration().setLoadBalancerBrokerOverloadedThresholdPercentage(-1);
        NamespaceBundle bundle = makeBundle("example", "isolated-retry");
        manager.setNamespaceBundleAffinity(bundle.toString(), primaryBrokerId);
        assertEquals(manager.selectBrokerForAssignment(bundle), Optional.of(secondaryBrokerId));

        // Restore candidates after a filter error, and after the class filter removes the only candidate.
        pulsar1.getConfiguration().setPreferLaterVersions(true);
        assertEquals(manager.selectBroker(makeBundle("example", "isolated-version")), Optional.of(secondaryBrokerId));
        pulsar1.getConfiguration().setPreferLaterVersions(false);
        secondary.setLoadManagerClassName(null);
        assertEquals(manager.selectBroker(makeBundle("example", "isolated-class")), Optional.of(secondaryBrokerId));

        manager.updateAll();
        assertEquals(manager.selectBrokerForAssignment(strict), Optional.of(primaryBrokerId));
    }

    @Test
    public void testBrokerRemovalClearsPreallocation() throws Exception {
        @Cleanup("stop")
        var manager = spy(new LoadManagerWithoutNotifications());
        manager.initialize(pulsar1);
        doReturn(false).when(manager).isLeader();
        manager.updateAll();
        NamespaceBundle bundle = makeBundle("example", "reassign");
        manager.setNamespaceBundleAffinity(bundle.toString(), primaryBrokerId);
        assertEquals(manager.selectBrokerForAssignment(bundle), Optional.of(primaryBrokerId));

        // The broker leaves and registers again under the same ID before the next lookup.
        doReturn(Set.of(secondaryBrokerId)).when(manager).getAvailableBrokers();
        manager.updateAll();
        doReturn(Set.of(primaryBrokerId, secondaryBrokerId)).when(manager).getAvailableBrokers();
        manager.updateAll();
        assertTrue(manager.getLoadData().getBrokerData().containsKey(primaryBrokerId));
        manager.setPlacementStrategy((candidates, data, load, conf) -> Optional.of(secondaryBrokerId));
        assertEquals(manager.selectBrokerForAssignment(bundle), Optional.of(secondaryBrokerId));
    }

    @Test
    public void testFirstAssignmentBeforeRegistrationNotification() throws Exception {
        pulsar1.close();
        pulsar1 = null;

        NamespaceBundle bundle = makeBundle("first-assignment");
        pulsar3.getConfiguration().setLoadManagerClassName(LoadManagerWithoutNotifications.class.getName());
        pulsar3.start();

        LoadManager loadManager = pulsar3.getLoadManager().get();
        assertEquals(loadManager.getAvailableBrokers(), Set.of(pulsar3.getBrokerId()));
        assertEquals(loadManager.getLeastLoaded(bundle).map(ResourceUnit::getResourceId),
                Optional.of(pulsar3.getBrokerId()));
    }

    @Test
    public void testBrokerNotificationRefreshWaitsForReady() throws Exception {
        ModularLoadManagerImpl manager = spy(primaryLoadManager);
        manager.pulsar = pulsar3;
        doNothing().when(manager).updateAll();

        manager.handleDataNotification(new Notification(NotificationType.Created,
                LoadManager.LOADBALANCE_BROKERS_ROOT + "/" + primaryBrokerId));
        // Wait for any refresh submitted before readiness.
        manager.getUpdateExecutor().submit(() -> { }).get(10, TimeUnit.SECONDS);
        verify(manager, Mockito.never()).updateAll();

        pulsar3.start();
        verify(manager, Mockito.timeout(10_000)).updateAll();
    }

    /**
     * It verifies that deletion of broker-znode on broker-stop will invalidate availableBrokerCache list.
     */
    @Test
    public void testBrokerStopCacheUpdate() throws Exception {
        ModularLoadManagerWrapper loadManagerWrapper = (ModularLoadManagerWrapper) pulsar1.getLoadManager().get();
        ModularLoadManagerImpl lm = (ModularLoadManagerImpl) loadManagerWrapper.getLoadManager();
        assertEquals(lm.getAvailableBrokers().size(), 2);

        pulsar2.close();

        Awaitility.await().untilAsserted(() -> assertEquals(lm.getAvailableBrokers().size(), 1));
    }

    /**
     * It verifies namespace-isolation policies with primary and secondary brokers.
     *
     * usecase:
     *
     * <pre>
     *  1. Namespace: primary=broker1, secondary=broker2, shared=broker3, min_limit = 1
     *     a. available-brokers: broker1, broker2, broker3 => result: broker1
     *     b. available-brokers: broker2, broker3          => result: broker2
     *     c. available-brokers: broker3                   => result: NULL
     *  2. Namespace: primary=broker1, secondary=broker2, shared=broker3, min_limit = 2
     *     a. available-brokers: broker1, broker2, broker3 => result: broker1, broker2
     *     b. available-brokers: broker2, broker3          => result: broker2
     *     c. available-brokers: broker3                   => result: NULL
     * </pre>
     */
    @Test
    public void testNamespaceIsolationPoliciesForPrimaryAndSecondaryBrokers() throws Exception {

        final String tenant = "my-property";
        final String cluster = "use";
        final String namespace = "my-ns";
        String broker1Host = pulsar1.getAdvertisedAddress() + "0";
        final String broker1Address = broker1Host + ":8080";
        String broker2Host = pulsar1.getAdvertisedAddress() + "1";
        final String broker2Address = broker2Host + ":8080";
        final String sharedBroker = "broker3:8080";
        admin1.clusters().createCluster(cluster, ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(tenant + "/" + namespace);

        // set a new policy
        String newPolicyJsonTemplate = "{\"namespaces\":[\"%s/%s.*\"],\"primary\":[\"%s\"],"
                + "\"secondary\":[\"%s\"],\"auto_failover_policy\":{\"policy_type\":\"min_available\","
                + "\"parameters\":{\"min_limit\":%s,\"usage_threshold\":80}}}";
        String newPolicyJson = String.format(newPolicyJsonTemplate, tenant, namespace, broker1Host,
                broker2Host, 1);
        String newPolicyName = "my-ns-isolation-policies";
        ObjectMapper jsonMapper = ObjectMapperFactory.create();
        NamespaceIsolationDataImpl nsPolicyData = jsonMapper.readValue(newPolicyJson.getBytes(),
                NamespaceIsolationDataImpl.class);
        admin1.clusters().createNamespaceIsolationPolicy("use", newPolicyName, nsPolicyData);

        SimpleResourceAllocationPolicies simpleResourceAllocationPolicies = new SimpleResourceAllocationPolicies(
                pulsar1);
        ServiceUnitId serviceUnit = LoadBalancerTestingUtils.makeBundles(nsFactory, tenant, namespace, 1)[0];
        BrokerTopicLoadingPredicate brokerTopicLoadingPredicate = new BrokerTopicLoadingPredicate() {
            @Override
            public boolean isEnablePersistentTopics(String brokerId) {
                return true;
            }

            @Override
            public boolean isEnableNonPersistentTopics(String brokerId) {
                return true;
            }
        };

        // (1) now we have isolation policy : primary=broker1, secondary=broker2, minLimit=1

        // test1: shared=1, primary=1, secondary=1 => It should return 1 primary broker only
        Set<String> brokerCandidateCache = new HashSet<>();
        Set<String> availableBrokers = Sets.newHashSet(sharedBroker, broker1Address, broker2Address);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 1);
        assertTrue(brokerCandidateCache.contains(broker1Address));

        // test2: shared=1, primary=0, secondary=1 => It should return 1 secondary broker only
        brokerCandidateCache = new HashSet<>();
        availableBrokers = Sets.newHashSet(sharedBroker, broker2Address);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 1);
        assertTrue(brokerCandidateCache.contains(broker2Address));

        // test3: shared=1, primary=0, secondary=0 => It should return 0 broker
        brokerCandidateCache = new HashSet<>();
        availableBrokers = Sets.newHashSet(sharedBroker);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 0);

        // (2) now we will have isolation policy : primary=broker1, secondary=broker2, minLimit=2

        newPolicyJson = String.format(newPolicyJsonTemplate, tenant, namespace, broker1Host,
                broker2Host, 2);
        nsPolicyData = jsonMapper.readValue(newPolicyJson.getBytes(), NamespaceIsolationDataImpl.class);
        admin1.clusters().createNamespaceIsolationPolicy("use", newPolicyName, nsPolicyData);

        // test1: shared=1, primary=1, secondary=1 => It should return primary + secondary
        brokerCandidateCache = new HashSet<>();
        availableBrokers = Sets.newHashSet(sharedBroker, broker1Address, broker2Address);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 2);
        assertTrue(brokerCandidateCache.contains(broker1Address));
        assertTrue(brokerCandidateCache.contains(broker2Address));

        // test2: shared=1, secondary=1 => It should return secondary
        brokerCandidateCache = new HashSet<>();
        availableBrokers = Sets.newHashSet(sharedBroker, broker2Address);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 1);
        assertTrue(brokerCandidateCache.contains(broker2Address));

        // test3: shared=1, => It should return 0 broker
        brokerCandidateCache = new HashSet<>();
        availableBrokers = Sets.newHashSet(sharedBroker);
        LoadManagerShared.applyNamespacePolicies(serviceUnit, simpleResourceAllocationPolicies, brokerCandidateCache,
                availableBrokers, brokerTopicLoadingPredicate);
        assertEquals(brokerCandidateCache.size(), 0);

    }

    @Test
    public void testLoadSheddingWithNamespaceIsolationPolicies() throws Exception {

        final String cluster = "use";
        final String tenant = "my-tenant";
        final String namespace = "my-tenant/my-ns";
        final String bundle = "0x00000000_0xffffffff";
        final String brokerHost = pulsar1.getAdvertisedAddress();
        final String brokerAddress = brokerHost  + ":8080";
        final String broker1Host = pulsar1.getAdvertisedAddress() + "1";
        final String broker1Address = broker1Host + ":8080";

        admin1.clusters().createCluster(cluster, ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(namespace);

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsar1.getWebServiceAddress()).build();
        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://" + namespace + "/my-topic1")
                .create();
        ModularLoadManagerImpl loadManager = (ModularLoadManagerImpl) ((ModularLoadManagerWrapper) pulsar1
                .getLoadManager().get()).getLoadManager();
        pulsar1.getBrokerService().updateRates();
        loadManager.updateAll();

        // test1: no isolation policy
        assertTrue(loadManager.shouldNamespacePoliciesUnload(namespace, bundle, primaryBrokerId));

        // test2: as isolation policy, there are not another broker to load the bundle.
        String newPolicyJsonTemplate = "{\"namespaces\":[\"%s.*\"],\"primary\":[\"%s\"],"
                + "\"secondary\":[\"%s\"],\"auto_failover_policy\":{\"policy_type\":\"min_available\","
                + "\"parameters\":{\"min_limit\":%s,\"usage_threshold\":80}}}";

        String newPolicyJson = String.format(newPolicyJsonTemplate, namespace, broker1Host, broker1Host, 1);
        String newPolicyName = "my-ns-isolation-policies";
        ObjectMapper jsonMapper = ObjectMapperFactory.create();
        NamespaceIsolationDataImpl nsPolicyData = jsonMapper.readValue(newPolicyJson.getBytes(),
                NamespaceIsolationDataImpl.class);
        admin1.clusters().createNamespaceIsolationPolicy(cluster, newPolicyName, nsPolicyData);
        assertFalse(loadManager.shouldNamespacePoliciesUnload(namespace, bundle, broker1Address));

        // test3: as isolation policy, there are another can load the bundle.
        String newPolicyJson1 = String.format(newPolicyJsonTemplate, namespace, brokerHost, brokerHost, 1);
        NamespaceIsolationDataImpl nsPolicyData1 = jsonMapper.readValue(newPolicyJson1.getBytes(),
                NamespaceIsolationDataImpl.class);
        admin1.clusters().updateNamespaceIsolationPolicy(cluster, newPolicyName, nsPolicyData1);
        assertTrue(loadManager.shouldNamespacePoliciesUnload(namespace, bundle, primaryBrokerId));

        producer.close();
    }

    /**
     * It verifies that pulsar-service fails if load-manager tries to create ephemeral znode for broker which is already
     * created by other zk-session-id.
     *
     * @throws Exception
     */
    @Test
    public void testOwnBrokerZnodeByMultipleBroker() throws Exception {

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName("use");
        // Pre-allocate a port: the test creates a znode at the broker's would-be address before
        // starting the broker, so it needs to know the address up front.
        int webPort = PortManager.nextLockedFreePort();
        try {
            config.setWebServicePort(Optional.of(webPort));
            config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
            config.setBrokerShutdownTimeoutMs(0L);
            config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
            config.setBrokerServicePort(Optional.of(0));
            config.setManagedLedgerDefaultEnsembleSize(1);
            config.setManagedLedgerDefaultWriteQuorum(1);
            config.setManagedLedgerDefaultAckQuorum(1);
            PulsarService pulsar = new PulsarService(config);
            // create znode using different zk-session
            final String brokerZnode = LoadManager.LOADBALANCE_BROKERS_ROOT + "/" + pulsar.getAdvertisedAddress() + ":"
                    + config.getWebServicePort().get();
            pulsar1.getLocalMetadataStore()
                    .put(brokerZnode, new byte[0], Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).join();
            try {
                pulsar.start();
                fail("should have failed");
            } catch (PulsarServerException e) {
                //Ok.
            }

            pulsar.close();
        } finally {
            PortManager.releaseLockedPort(webPort);
        }
    }

    @Test
    public void testRemoveDeadBrokerTimeAverageData() throws Exception {
        ModularLoadManagerWrapper loadManagerWrapper = (ModularLoadManagerWrapper) pulsar1.getLoadManager().get();
        ModularLoadManagerImpl lm = (ModularLoadManagerImpl) loadManagerWrapper.getLoadManager();
        assertEquals(lm.getAvailableBrokers().size(), 2);

        pulsar2.close();

        Awaitility.await().untilAsserted(() -> assertEquals(lm.getAvailableBrokers().size(), 1));
        lm.updateAll();

        List<String> data =  pulsar1.getLocalMetadataStore()
                .getMetadataCache(TimeAverageBrokerData.class)
                .getChildren(BROKER_TIME_AVERAGE_BASE_PATH)
                .join();

        Awaitility.await().untilAsserted(() -> assertTrue(pulsar1.getLeaderElectionService().isLeader()));
        assertEquals(data.size(), 1);
    }

    @Test
    public void testBundleDataDefaultValue() throws Exception {
        final String cluster = "use";
        final String tenant = "my-tenant";
        final String namespace = "my-ns";
        NamespaceName ns = NamespaceName.get(tenant, namespace);
        admin1.clusters().createCluster(cluster, ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(ns.toString(), 16);

        // set resourceQuota to the first bundle range.
        BundlesData bundlesData = admin1.namespaces().getBundles(ns.toString());
        NamespaceBundle namespaceBundle = nsFactory.getBundle(ns,
                Range.range(Long.decode(bundlesData.getBoundaries().get(0)), BoundType.CLOSED,
                        Long.decode(bundlesData.getBoundaries().get(1)), BoundType.OPEN));
        ResourceQuota quota = new ResourceQuota();
        quota.setMsgRateIn(1024.1);
        quota.setMsgRateOut(1024.2);
        quota.setBandwidthIn(1024.3);
        quota.setBandwidthOut(1024.4);
        quota.setMemory(1024.0);
        admin1.resourceQuotas().setNamespaceBundleResourceQuota(ns.toString(), namespaceBundle.getBundleRange(), quota);

        ModularLoadManagerWrapper loadManagerWrapper = (ModularLoadManagerWrapper) pulsar1.getLoadManager().get();
        ModularLoadManagerImpl lm = (ModularLoadManagerImpl) loadManagerWrapper.getLoadManager();

        // get the bundleData of the first bundle range.
        // The default value of the bundleData be the same as resourceQuota because the resourceQuota is present.
        BundleData defaultBundleData = lm.getBundleDataOrDefaultAsync(namespaceBundle.toString()).join();

        TimeAverageMessageData shortTermData = defaultBundleData.getShortTermData();
        TimeAverageMessageData longTermData = defaultBundleData.getLongTermData();
        assertEquals(shortTermData.getMsgRateIn(), 1024.1);
        assertEquals(shortTermData.getMsgRateOut(), 1024.2);
        assertEquals(shortTermData.getMsgThroughputIn(), 1024.3);
        assertEquals(shortTermData.getMsgThroughputOut(), 1024.4);

        assertEquals(longTermData.getMsgRateIn(), 1024.1);
        assertEquals(longTermData.getMsgRateOut(), 1024.2);
        assertEquals(longTermData.getMsgThroughputIn(), 1024.3);
        assertEquals(longTermData.getMsgThroughputOut(), 1024.4);
    }


    @Test
    public void testRemoveNonExistBundleData()
            throws PulsarAdminException, InterruptedException,
            PulsarClientException, PulsarServerException, NoSuchFieldException, IllegalAccessException {
        final String cluster = "use";
        final String tenant = "my-tenant";
        final String namespace = "remove-non-exist-bundle-data-ns";
        final String topicName = tenant + "/" + namespace + "/" + "topic";
        int bundleNumbers = 8;

        admin1.clusters().createCluster(cluster, ClusterData.builder()
                .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(tenant + "/" + namespace, bundleNumbers);

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();

        // create a lot of topic to fully distributed among bundles.
        for (int i = 0; i < 10; i++) {
            String topicNameI = topicName + i;
            admin1.topics().createPartitionedTopic(topicNameI, 20);
            // trigger bundle assignment

            pulsarClient.newConsumer().topic(topicNameI)
                    .subscriptionName("my-subscriber-name2").subscribe();
        }

        ModularLoadManagerWrapper loadManagerWrapper = (ModularLoadManagerWrapper) pulsar1.getLoadManager().get();
        ModularLoadManagerImpl lm1 = (ModularLoadManagerImpl) loadManagerWrapper.getLoadManager();
        ModularLoadManagerWrapper loadManager2 = (ModularLoadManagerWrapper) pulsar2.getLoadManager().get();
        ModularLoadManagerImpl lm2 = (ModularLoadManagerImpl) loadManager2.getLoadManager();

        Field executors = lm1.getClass().getDeclaredField("executors");
        executors.setAccessible(true);
        ExecutorService executorService = (ExecutorService) executors.get(lm1);

        assertEquals(lm1.getAvailableBrokers().size(), 2);

        pulsar1.getBrokerService().updateRates();
        pulsar2.getBrokerService().updateRates();

        lm1.writeBrokerDataOnZooKeeper(true);
        lm2.writeBrokerDataOnZooKeeper(true);

        // wait for metadata store notification finish
        CountDownLatch latch = new CountDownLatch(1);
        executorService.submit(latch::countDown);
        latch.await();

        // Ensure lm1 has loaded broker data from both brokers before writing bundle data.
        // Without this, lm1 may only see bundles from one broker, causing fewer than
        // bundleNumbers bundles to be written to the metadata store.
        lm1.updateAll();

        loadManagerWrapper.writeResourceQuotasToZooKeeper();

        MetadataCache<BundleData> bundlesCache = pulsar1.getLocalMetadataStore().getMetadataCache(BundleData.class);

        // trigger bundle split
        String topicToFindBundle = topicName + 0;
        NamespaceBundle bundleWillBeSplit = pulsar1.getNamespaceService().getBundle(TopicName.get(topicToFindBundle));

        final Optional<ResourceUnit> leastLoaded = loadManagerWrapper.getLeastLoaded(bundleWillBeSplit);
        assertFalse(leastLoaded.isEmpty());

        String bundleDataPath = BUNDLE_DATA_BASE_PATH + "/" + tenant + "/" + namespace;
        CompletableFuture<List<String>> children = bundlesCache.getChildren(bundleDataPath);
        List<String> bundles = children.join();
        assertTrue(bundles.contains(bundleWillBeSplit.getBundleRange()));

        // after updateAll no namespace bundle data is deleted from metadata store.
        lm1.updateAll();

        children = bundlesCache.getChildren(bundleDataPath);
        bundles = children.join();
        assertFalse(bundles.isEmpty());
        assertEquals(bundleNumbers, bundles.size());

        NamespaceName namespaceName = NamespaceName.get(tenant, namespace);
        pulsar1.getAdminClient().namespaces().splitNamespaceBundle(tenant + "/" + namespace,
                bundleWillBeSplit.getBundleRange(),
                false, NamespaceBundleSplitAlgorithm.RANGE_EQUALLY_DIVIDE_NAME);

        NamespaceBundles allBundlesAfterSplit =
                pulsar1.getNamespaceService().getNamespaceBundleFactory()
                        .getBundles(namespaceName);

        assertFalse(allBundlesAfterSplit.getBundles().contains(bundleWillBeSplit));

        // the bundle data should be deleted

        pulsar1.getBrokerService().updateRates();
        pulsar2.getBrokerService().updateRates();

        lm1.writeBrokerDataOnZooKeeper(true);
        lm2.writeBrokerDataOnZooKeeper(true);

        latch = new CountDownLatch(1);
        // wait for metadata store notification finish
        CountDownLatch finalLatch = latch;
        executorService.submit(finalLatch::countDown);
        latch.await();

        loadManagerWrapper.writeResourceQuotasToZooKeeper();

        lm1.updateAll();

        log.info("update all triggered.");

        // check bundle data should be deleted from metadata store.

        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<List<String>> childrenAfterSplit = bundlesCache.getChildren(bundleDataPath);
            List<String> bundlesAfterSplit = childrenAfterSplit.join();

            assertFalse(bundlesAfterSplit.contains(bundleWillBeSplit.getBundleRange()));
        });
    }

    @Test
    public void testRepeatSplitBundle() throws Exception {
        final String cluster = "use";
        final String tenant = "my-tenant";
        final String namespace = "repeat-split-bundle";
        final String topicName = tenant + "/" + namespace + "/" + "topic";
        int bundleNumbers = 8;

        admin1.clusters().createCluster(cluster, ClusterData.builder()
            .serviceUrl(pulsar1.getWebServiceAddress()).build());
        admin1.tenants().createTenant(tenant,
            new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet(cluster)));
        admin1.namespaces().createNamespace(tenant + "/" + namespace, bundleNumbers);

        LoadData loadData = (LoadData) getField(primaryLoadManager, "loadData");
        LocalBrokerData localData = (LocalBrokerData) getField(primaryLoadManager, "localData");

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();

        // create a lot of topic to fully distributed among bundles.
        List<Consumer<?>> consumers = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String topicNameI = topicName + i;
            admin1.topics().createPartitionedTopic(topicNameI, 20);
            // trigger bundle assignment

            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicNameI)
                .subscriptionName("my-subscriber-name2").subscribe();
            consumers.add(consumer);
        }

        String topicToFindBundle = topicName + 0;
        NamespaceBundle realBundle = pulsar1.getNamespaceService().getBundle(TopicName.get(topicToFindBundle));
        String bundleKey = realBundle.toString();
        log.info().attr("bundle", bundleKey).log("Before bundle");

        NamespaceBundleStats stats = new NamespaceBundleStats();
        stats.msgRateIn = 100000.0;
        localData.getLastStats().put(bundleKey, stats);
        pulsar1.getBrokerService().updateRates();

        primaryLoadManager.updateAll();

        primaryLoadManager.updateAll();
        Assert.assertFalse(loadData.getBundleData().containsKey(bundleKey));

        for (Consumer<?> consumer : consumers) {
            consumer.close();
        }
    }

}
