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
package org.apache.pulsar.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import static org.testng.AssertJUnit.assertSame;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.offload.Offloaders;
import org.apache.bookkeeper.mledger.offload.OffloadersCache;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateMetadataStoreTableViewImpl;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.namespace.OwnershipCache;
import org.apache.pulsar.broker.service.scalable.PrometheusSamples;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.testcontext.SpyConfig;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.metadata.api.MetadataCacheConfig;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.packages.management.core.MockedPackagesStorageProvider;
import org.apache.pulsar.packages.management.core.PackagesManagement;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.ZooDefs.Ids;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class PulsarServiceTest extends MockedPulsarServiceBaseTest {

    private boolean useStaticPorts = false;
    // When set, what the broker's getCreateAdminClientBuilder() returns instead of a builder of its own
    private volatile PulsarAdminBuilder brokerAdminClientBuilder;
    private volatile Function<Consumer<PulsarClientImpl.PulsarClientImplBuilder>, PulsarClientImpl>
            healthCheckerClientFactory;

    @Override
    protected void setup() throws Exception {
        super.internalSetup();
    }

    @Override
    protected void beforePulsarStart(PulsarService pulsar) throws Exception {
        super.beforePulsarStart(pulsar);
        // Stubbed before the broker starts, since its threads call the spy too: Mockito takes a call from any thread
        // that lands in a doReturn(...).when(pulsar) stubbing as the stubbed call
        doAnswer(invocation -> {
            PulsarAdminBuilder builder = brokerAdminClientBuilder;
            return builder != null ? builder : invocation.callRealMethod();
        }).when(pulsar).getCreateAdminClientBuilder();
        doAnswer(invocation -> {
            Function<Consumer<PulsarClientImpl.PulsarClientImplBuilder>, PulsarClientImpl> factory =
                    healthCheckerClientFactory;
            return factory != null ? factory.apply(invocation.getArgument(0)) : invocation.callRealMethod();
        }).when(pulsar).createClientImpl(any(Consumer.class));
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        useStaticPorts = false;
        brokerAdminClientBuilder = null;
        healthCheckerClientFactory = null;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTopicNameCacheMaxCapacity(5000);
        conf.setMaxSecondsToClearTopicNameCache(1);
        if (useStaticPorts) {
            conf.setBrokerServicePortTls(Optional.of(6651));
            conf.setBrokerServicePort(Optional.of(6660));
            conf.setWebServicePort(Optional.of(8081));
            conf.setWebServicePortTls(Optional.of(8082));
        }
        conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
    }

    @Test
    public void testGetWorkerService() throws Exception {
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setMetadataStoreUrl("zk:localhost");
        configuration.setClusterName("clusterName");
        configuration.setFunctionsWorkerEnabled(true);
        configuration.setBrokerShutdownTimeoutMs(0L);
        configuration.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        WorkerService expectedWorkerService = mock(WorkerService.class);
        @Cleanup
        PulsarService pulsarService = spy(new PulsarService(configuration, new WorkerConfig(),
                Optional.of(expectedWorkerService), (exitCode) -> {}));

        WorkerService actualWorkerService = pulsarService.getWorkerService();
        assertSame(expectedWorkerService, actualWorkerService);
    }

    /**
     * Verifies that the packages management service is available when the function worker service starts, so the
     * function instances the worker schedules right after a broker restart can download their package URLs.
     */
    @Test
    public void testPackagesManagementStartsBeforeWorkerService() throws Exception {
        AtomicReference<PulsarService> pulsarRef = new AtomicReference<>();
        AtomicReference<PackagesManagement> packagesManagementAtWorkerStart = new AtomicReference<>();
        WorkerService workerService = mock(WorkerService.class);
        doAnswer(invocation -> {
            packagesManagementAtWorkerStart.set(pulsarRef.get().getPackagesManagement());
            return null;
        }).when(workerService).start(any(), any(), any());

        @Cleanup
        PulsarTestContext context = PulsarTestContext.builder()
                .configCustomizer(config -> {
                    config.setEnablePackagesManagement(true);
                    config.setPackagesManagementStorageProvider(MockedPackagesStorageProvider.class.getName());
                })
                .functionWorkerService(workerService)
                .pulsarServiceCustomizer(pulsarRef::set)
                .build();

        verify(workerService).start(any(), any(), any());
        assertThat(packagesManagementAtWorkerStart.get())
                .isNotNull()
                .isSameAs(context.getPulsarService().getPackagesManagement());
    }

    /**
     * Regression test for issue 27886: when a broker binds dynamic web ports (port 0) or configures listeners
     * only via {@code bindAddresses}, {@link PulsarService#initializeWorkerConfigFromBrokerConfig} derives
     * {@code workerPort}/{@code workerPortTls} and {@code workerId} before binding. Once {@code WebService}
     * binds and writes the actual ports back to {@link ServiceConfiguration}, starting the embedded worker must
     * refresh those fields to the bound ports while preserving any explicitly customized {@code workerId} and
     * skipping lazy {@code getWorkerId()} evaluation on an uninitialized {@link WorkerConfig}.
     */
    @Test
    @SuppressWarnings("deprecation")
    public void testUpdateWorkerConfigPortsAndId() throws Exception {
        // 1. Mixed plaintext + TLS listeners with dynamic port 0
        ServiceConfiguration tlsConfig = new ServiceConfiguration();
        tlsConfig.setClusterName("my-cluster");
        tlsConfig.setAdvertisedAddress("localhost");
        tlsConfig.setTlsEnabled(true);
        tlsConfig.setWebServicePort(Optional.of(0));
        tlsConfig.setWebServicePortTls(Optional.of(0));
        WorkerConfig tlsWorker = PulsarService.initializeWorkerConfigFromBrokerConfig(tlsConfig, null);
        assertThat(tlsWorker.getWorkerId())
                .as("pre-bind workerId reflects configured dynamic port 0")
                .isEqualTo("c-my-cluster-fw-localhost-0");

        tlsConfig.setWebServicePort(Optional.of(18080));
        tlsConfig.setWebServicePortTls(Optional.of(18443));
        PulsarService.updateWorkerConfigPortsAndId(tlsConfig, tlsWorker, "localhost");
        assertThat(tlsWorker.getWorkerPort())
                .as("worker HTTP port updated to bound port")
                .isEqualTo(18080);
        assertThat(tlsWorker.getWorkerPortTls())
                .as("worker HTTPS port updated to bound port")
                .isEqualTo(18443);
        assertThat(tlsWorker.getWorkerId())
                .as("derived TLS workerId updated to bound HTTPS port")
                .isEqualTo("c-my-cluster-fw-localhost-18443");

        // 2. Plaintext-only listener with dynamic port 0
        ServiceConfiguration plainConfig = new ServiceConfiguration();
        plainConfig.setClusterName("my-cluster");
        plainConfig.setAdvertisedAddress("localhost");
        plainConfig.setWebServicePort(Optional.of(0));
        plainConfig.setWebServicePortTls(Optional.empty());
        WorkerConfig plainWorker = PulsarService.initializeWorkerConfigFromBrokerConfig(plainConfig, null);

        plainConfig.setWebServicePort(Optional.of(28080));
        PulsarService.updateWorkerConfigPortsAndId(plainConfig, plainWorker, "localhost");
        assertThat(plainWorker.getWorkerPort())
                .as("plaintext worker HTTP port updated to bound port")
                .isEqualTo(28080);
        assertThat(plainWorker.getWorkerPortTls())
                .as("unset TLS port remains null")
                .isNull();
        assertThat(plainWorker.getWorkerId())
                .as("derived plaintext workerId updated to bound HTTP port")
                .isEqualTo("c-my-cluster-fw-localhost-28080");

        // 3. bindAddresses-only TLS config where webServicePortTls starts empty until WebService binds
        ServiceConfiguration bindAddrConfig = new ServiceConfiguration();
        bindAddrConfig.setClusterName("my-cluster");
        bindAddrConfig.setAdvertisedAddress("localhost");
        bindAddrConfig.setTlsEnabled(true);
        bindAddrConfig.setWebServicePort(Optional.empty());
        bindAddrConfig.setWebServicePortTls(Optional.empty());
        WorkerConfig bindAddrWorker = PulsarService.initializeWorkerConfigFromBrokerConfig(bindAddrConfig, null);
        assertThat(bindAddrWorker.getWorkerId())
                .as("pre-bind workerId has null port before bindAddresses resolves")
                .isEqualTo("c-my-cluster-fw-localhost-null");

        bindAddrConfig.setWebServicePortTls(Optional.of(38443));
        PulsarService.updateWorkerConfigPortsAndId(bindAddrConfig, bindAddrWorker, "localhost");
        assertThat(bindAddrWorker.getWorkerPortTls())
                .as("bindAddresses worker HTTPS port updated to bound port")
                .isEqualTo(38443);
        assertThat(bindAddrWorker.getWorkerId())
                .as("derived workerId updated from null to bound HTTPS port")
                .isEqualTo("c-my-cluster-fw-localhost-38443");

        // 4. Explicitly customized workerId is preserved while ports are still synced
        ServiceConfiguration customIdConfig = new ServiceConfiguration();
        customIdConfig.setClusterName("my-cluster");
        customIdConfig.setAdvertisedAddress("localhost");
        customIdConfig.setTlsEnabled(true);
        customIdConfig.setWebServicePortTls(Optional.of(0));
        WorkerConfig customIdWorker = PulsarService.initializeWorkerConfigFromBrokerConfig(customIdConfig, null);
        customIdWorker.setWorkerId("custom-worker-1");

        customIdConfig.setWebServicePortTls(Optional.of(48443));
        PulsarService.updateWorkerConfigPortsAndId(customIdConfig, customIdWorker, "localhost");
        assertThat(customIdWorker.getWorkerPortTls())
                .as("worker HTTPS port still updated when workerId is custom")
                .isEqualTo(48443);
        assertThat(customIdWorker.getWorkerId())
                .as("explicit custom workerId must not be overwritten")
                .isEqualTo("custom-worker-1");

        // 5. Uninitialized WorkerConfig (no cluster name) syncs ports without invoking lazy getWorkerId()
        ServiceConfiguration uninitializedConfig = new ServiceConfiguration();
        uninitializedConfig.setClusterName("my-cluster");
        uninitializedConfig.setAdvertisedAddress("localhost");
        uninitializedConfig.setWebServicePort(Optional.of(58080));
        uninitializedConfig.setWebServicePortTls(Optional.of(58443));
        WorkerConfig uninitializedWorker = spy(new WorkerConfig());

        PulsarService.updateWorkerConfigPortsAndId(uninitializedConfig, uninitializedWorker, "localhost");
        assertThat(uninitializedWorker.getWorkerPort())
                .as("uninitialized worker HTTP port updated to bound port")
                .isEqualTo(58080);
        assertThat(uninitializedWorker.getWorkerPortTls())
                .as("uninitialized worker HTTPS port updated to bound port")
                .isEqualTo(58443);
        verify(uninitializedWorker, never()).getWorkerId();
    }

    @DataProvider
    public Object[][] offloadStorageCheckFailures() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "offloadStorageCheckFailures", timeOut = 30000)
    public void testOffloadStorageCheckFailureDoesNotPreventStartup(boolean synchronousFailure) throws Exception {
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        RuntimeException failure = new RuntimeException("Storage is unavailable");
        doAnswer(invocation -> {
            if (synchronousFailure) {
                throw failure;
            }
            return CompletableFuture.failedFuture(failure);
        }).when(offloader).checkStorageAsync(any());

        @Cleanup TestLogAppender appender = TestLogAppender.create(PulsarService.class);
        @Cleanup PulsarTestContext context = newContextWithOffloader(offloader, 30);

        assertTrue(context.getPulsarService().isRunning());
        Awaitility.await().untilAsserted(() -> assertThat(appender.getEvents()).anySatisfy(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
            assertThat(event.getMessage().getFormattedMessage())
                    .contains("Failed to validate offload storage at startup");
            assertThat(event.getThrown()).isSameAs(failure);
        }));
        verify(offloader).checkStorageAsync(Duration.ofSeconds(30));
    }

    @DataProvider
    public Object[][] offloadStorageCheckTimeouts() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "offloadStorageCheckTimeouts", timeOut = 30000)
    public void testOffloadStorageCheckDoesNotBlockStartup(boolean blockBeforeReturning) throws Exception {
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        CompletableFuture<Thread> checkingThread = new CompletableFuture<>();
        CompletableFuture<Void> checkResult = new CompletableFuture<>();
        CountDownLatch releaseCheck = new CountDownLatch(1);
        doAnswer(invocation -> {
            checkingThread.complete(Thread.currentThread());
            if (blockBeforeReturning && !releaseCheck.await(20, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Storage check was not released");
            }
            return checkResult;
        }).when(offloader).checkStorageAsync(any());

        @Cleanup TestLogAppender appender = TestLogAppender.create(PulsarService.class);
        try (PulsarTestContext context = newContextWithOffloader(offloader, 1)) {
            try {
                assertTrue(context.getPulsarService().isRunning());
                assertThat(checkingThread.get(10, TimeUnit.SECONDS)).isNotSameAs(Thread.currentThread());
                Awaitility.await().untilAsserted(() -> assertThat(appender.getEvents()).anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                    assertThat(event.getMessage().getFormattedMessage())
                            .contains("Failed to validate offload storage at startup");
                    assertThat(event.getThrown()).isInstanceOf(TimeoutException.class);
                }));
            } finally {
                releaseCheck.countDown();
                checkResult.complete(null);
            }
        } finally {
            releaseCheck.countDown();
            checkResult.complete(null);
        }
    }

    @Test(timeOut = 30000)
    public void testOffloadStorageCheckCanBeDisabled() throws Exception {
        LedgerOffloader offloader = mock(LedgerOffloader.class);
        @Cleanup PulsarTestContext context = newContextWithOffloader(offloader, 0);

        assertTrue(context.getPulsarService().isRunning());
        verify(offloader, never()).checkStorageAsync(any());
    }

    private PulsarTestContext newContextWithOffloader(LedgerOffloader offloader, int timeoutSeconds) {
        return PulsarTestContext.builder()
                .configCustomizer(config -> config.setManagedLedgerOffloadStorageCheckTimeoutSeconds(timeoutSeconds))
                .spyConfigCustomizer(spyConfig -> spyConfig.pulsarService(SpyConfig.SpyType.SPY))
                .pulsarServiceCustomizer(service -> {
                    try {
                        doReturn(offloader).when(service).createManagedLedgerOffloader(any());
                    } catch (PulsarServerException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
    }

    /**
     * Verifies that the getWorkerService throws {@link UnsupportedOperationException}
     * when functionsWorkerEnabled is set to false .
     */
    @Test
    public void testGetWorkerServiceException() throws Exception {
        conf.setFunctionsWorkerEnabled(false);
        setup();

        String errorMessage = "Pulsar Function Worker is not enabled, probably functionsWorkerEnabled is set to false";

        int thrownCnt = 0;
        try {
            pulsar.getWorkerService();
        } catch (UnsupportedOperationException e) {
            thrownCnt++;
            assertEquals(e.getMessage(), errorMessage);
        }

        try {
            admin.sources().listSources("my", "test");
        } catch (PulsarAdminException e) {
            thrownCnt++;
            assertEquals(e.getStatusCode(), 409);
            assertEquals(e.getMessage(), errorMessage);
        }

        try {
            admin.sinks().getSinkStatus("my", "test", "test");
        } catch (PulsarAdminException e) {
            thrownCnt++;
            assertEquals(e.getStatusCode(), 409);
            assertEquals(e.getMessage(), errorMessage);
        }

        try {
            admin.functions().getFunction("my", "test", "test");
        } catch (PulsarAdminException e) {
            thrownCnt++;
            assertEquals(e.getStatusCode(), 409);
            assertEquals(e.getMessage(), errorMessage);
        }

        try {
            admin.worker().getClusterLeader();
        } catch (PulsarAdminException e) {
            thrownCnt++;
            assertEquals(e.getStatusCode(), 409);
            assertEquals(e.getMessage(), errorMessage);
        }

        try {
            admin.worker().getFunctionsStats();
        } catch (PulsarAdminException e) {
            thrownCnt++;
            assertEquals(e.getStatusCode(), 409);
            assertEquals(e.getMessage(), errorMessage);
        }

        assertEquals(thrownCnt, 6);
    }

    @Test
    public void testScalableConsumerMetricsReleasedOnBrokerShutdown() throws Exception {
        restartBroker(config -> config.setScalableTopicsEnabled(true));
        assertThat(pulsar.getBrokerService().getScalableTopicService()).isNotNull();
        String name = "pulsar_scalable_topic_consumer_count";
        String[] labels = {"cluster", "consumer_state"};
        String[] values = {conf.getClusterName(), "active"};
        assertThat(PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry, name, labels, values))
                .isEqualTo(0.0);

        pulsar.closeAsync().get(30, TimeUnit.SECONDS);

        assertThat(PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry, name, labels, values))
                .isNull();
    }

    @Test
    public void testAdvertisedAddress() throws Exception {
        cleanup();
        useStaticPorts = true;
        setup();
        assertEquals(pulsar.getAdvertisedAddress(), "localhost");
        assertEquals(pulsar.getBrokerServiceUrlTls(), "pulsar+ssl://localhost:6651");
        assertEquals(pulsar.getBrokerServiceUrl(), "pulsar://localhost:6660");
        assertEquals(pulsar.getWebServiceAddress(), "http://localhost:8081");
        assertEquals(pulsar.getWebServiceAddressTls(), "https://localhost:8082");
        assertEquals(conf, pulsar.getConfiguration());
    }

    @Test
    public void testAdvertisedListeners() throws Exception {
        cleanup();
        // don't use dynamic ports when using advertised listeners (#12079)
        useStaticPorts = true;
        conf.setAdvertisedListeners("internal:pulsar://gateway:6650, internal:pulsar+ssl://gateway:6651");
        conf.setInternalListenerName("internal");
        setup();
        assertEquals(pulsar.getAdvertisedAddress(), "localhost");
        assertEquals(pulsar.getBrokerServiceUrlTls(), "pulsar+ssl://gateway:6651");
        assertEquals(pulsar.getBrokerServiceUrl(), "pulsar://gateway:6650");
        assertEquals(pulsar.getWebServiceAddress(), "http://localhost:8081");
        assertEquals(pulsar.getWebServiceAddressTls(), "https://localhost:8082");
        assertEquals(conf, pulsar.getConfiguration());
    }

    @Test
    public void testDynamicBrokerPort() throws Exception {
        cleanup();
        useStaticPorts = false;
        setup();
        assertEquals(pulsar.getAdvertisedAddress(), "localhost");
        assertEquals(conf, pulsar.getConfiguration());
        assertEquals(conf.getBrokerServicePortTls(), pulsar.getBrokerListenPortTls());
        assertEquals(conf.getBrokerServicePort(), pulsar.getBrokerListenPort());
        assertEquals(pulsar.getBrokerServiceUrlTls(),
                "pulsar+ssl://localhost:" + pulsar.getBrokerListenPortTls().get());
        assertEquals(pulsar.getBrokerServiceUrl(),
                "pulsar://localhost:" + pulsar.getBrokerListenPort().get());
        assertEquals(pulsar.getWebServiceAddress(),
                "http://localhost:" + pulsar.getWebService().getListenPortHTTP().get());
        assertEquals(pulsar.getWebServiceAddressTls(),
                "https://localhost:" + pulsar.getWebService().getListenPortHTTPS().get());
    }

    @Test
    public void testOffloaderReadSchedulerWithoutConfiguredReadThreads() throws Exception {
        cleanup();
        setup();
        // Offload policies built from a broker.conf that sets a driver but no managedLedgerOffloadReadThreads
        // leave the read threads null, and the scheduler must fall back to the default instead of failing
        OffloadPoliciesImpl policies = OffloadPoliciesImpl.create(new Properties());
        assertNull(policies.getManagedLedgerOffloadReadThreads());
        OrderedScheduler scheduler = pulsar.getOffloaderReadScheduler(policies);
        assertNotNull(scheduler);
        assertFalse(scheduler.isShutdown());
    }

    @Test
    public void testTopicCacheConfiguration() throws Exception {
        cleanup();
        setup();
        assertEquals(conf.getTopicNameCacheMaxCapacity(), 5000);
        assertEquals(conf.getMaxSecondsToClearTopicNameCache(), 1);

        List<TopicName> topicNameCached = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            topicNameCached.add(TopicName.get("public/default/tp_" + i));
        }

        // Verify: the cache does not clear since it is not larger than max capacity, in two runs of the clearing.
        Thread.sleep(2500);
        for (int i = 0; i < 20; i++) {
            assertTrue(topicNameCached.get(i) == TopicName.get("public/default/tp_" + i));
        }

        // Update max capacity.
        admin.brokers().updateDynamicConfiguration("topicNameCacheMaxCapacity", "10");

        // Verify: the cache were cleared.
        Awaitility.await().untilAsserted(() -> {
            for (int i = 0; i < 20; i++) {
                assertFalse(topicNameCached.get(i) == TopicName.get("public/default/tp_" + i));
            }
        });
    }

    @Test
    public void testBacklogAndRetentionCheck() throws PulsarServerException {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setMetadataStoreUrl("memory:local");
        config.setMetadataStoreConfigPath("memory:local");
        PulsarService pulsarService = new PulsarService(config);

        // Check the default configuration
        try {
            pulsarService.start();
        } catch (Exception e) {
            assertFalse(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }

        // Only set retention
        config.setDefaultRetentionSizeInMB(5);
        config.setDefaultRetentionTimeInMinutes(5);

        pulsarService = new PulsarService(config);

        try {
            pulsarService.start();
        } catch (Exception e) {
            assertFalse(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }

        // Set both retention and backlog quota
        config.setBacklogQuotaDefaultLimitBytes(4 * 1024 * 1024);
        config.setBacklogQuotaDefaultLimitSecond(4 * 60);

        pulsarService = new PulsarService(config);

        try {
            pulsarService.start();
        } catch (Exception e) {
            assertFalse(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }

        // Set invalidated retention and backlog quota
        config.setBacklogQuotaDefaultLimitBytes(6 * 1024 * 1024);

        pulsarService = new PulsarService(config);

        try {
            pulsarService.start();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }

        config.setBacklogQuotaDefaultLimitBytes(4 * 1024 * 1024);
        config.setBacklogQuotaDefaultLimitSecond(6 * 60);

        pulsarService = new PulsarService(config);

        try {
            pulsarService.start();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }

        // Only set backlog quota
        config.setDefaultRetentionSizeInMB(0);
        config.setDefaultRetentionTimeInMinutes(0);

        pulsarService = new PulsarService(config);

        try {
            pulsarService.start();
        } catch (Exception e) {
            assertFalse(e.getCause() instanceof IllegalArgumentException);
        } finally {
            pulsarService.close();
        }
    }

    @Test
    public void testShutdownViaAdminApi() throws Exception {
        super.internalSetup();
        super.setupDefaultTenantAndNamespace();
        String topic = "persistent://public/default/testShutdownViaAdminApi";
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .sendTimeout(5, TimeUnit.SECONDS)
                .create();
        producer.send("message 1".getBytes());
        admin.brokers()
                .shutDownBrokerGracefully(0, false)
                .get(30, TimeUnit.SECONDS);
        try {
            producer.send("message 2".getBytes());
            fail("sending msg should timeout, because broker is down and there is only one broker");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.TimeoutException);
        }
    }

    @Test
    public void testCloseDoesNotWaitForInternalAdminClientConnections() throws Exception {
        setup();
        // a request through the broker's own admin client leaves its connection to the web service open
        pulsar.getAdminClient().clusters().getClusters();

        long startNanos = System.nanoTime();
        pulsar.close();

        // the graceful web service stop would wait until that connection had been idle for 1 s
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos))
                .as("broker close time in ms")
                .isLessThan(500);
    }

    @Test
    public void testAsyncInternalAdminClientInitializationIsSharedAndDoesNotBlock() throws Exception {
        setup();
        PulsarAdmin adminClient = mock(PulsarAdmin.class);
        PulsarAdminBuilder adminClientBuilder = mock(PulsarAdminBuilder.class);
        var initializing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            initializing.countDown();
            assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
            return adminClient;
        }).when(adminClientBuilder).build();
        brokerAdminClientBuilder = adminClientBuilder;

        try {
            var stopped = new CompletableFuture<Void>();
            var first = CompletableFuture.supplyAsync(() -> pulsar.getAdminClientAsync(stopped), pulsar.getExecutor())
                    .get(5, TimeUnit.SECONDS);
            assertThat(initializing.await(5, TimeUnit.SECONDS)).isTrue();
            var deadline = new CompletableFuture<Void>();
            var second = pulsar.getAdminClientAsync(deadline);

            stopped.complete(null);
            assertThatThrownBy(first::join).hasCauseInstanceOf(CancellationException.class);
            var timeout = new TimeoutException();
            deadline.completeExceptionally(timeout);
            assertThatThrownBy(second::join).hasCause(timeout);
            assertThat(pulsar.getAdminClientWaiterCount()).isZero();

            var third = pulsar.getAdminClientAsync(new CompletableFuture<>());
            assertThat(third).isNotDone();
            release.countDown();
            assertThat(third.get(5, TimeUnit.SECONDS)).isSameAs(adminClient);
            assertThat(pulsar.getAdminClientAsync(new CompletableFuture<>()).join()).isSameAs(adminClient);
            verify(adminClientBuilder).build();
        } finally {
            release.countDown();
        }
    }

    @Test
    public void testCloseClosesInternalAdminClientBeingCreated() throws Exception {
        setup();
        PulsarAdmin adminClient = mock(PulsarAdmin.class);
        PulsarAdminBuilder adminClientBuilder = mock(PulsarAdminBuilder.class);
        Thread closingThread = new Thread(pulsar::closeAsync, "closing-broker");
        // The broker starts closing while getAdminClient() creates the client under the service's lock, and the
        // creation ends once the close waits for that lock
        doAnswer(invocation -> {
            Thread creatingThread = Thread.currentThread();
            closingThread.start();
            Awaitility.await().until(() -> {
                ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(closingThread.threadId());
                return threadInfo != null
                        && threadInfo.getThreadState() == Thread.State.BLOCKED
                        && threadInfo.getLockOwnerId() == creatingThread.threadId();
            });
            return adminClient;
        }).when(adminClientBuilder).build();
        brokerAdminClientBuilder = adminClientBuilder;

        assertThat(pulsar.getAdminClient()).isSameAs(adminClient);
        assertThat(closingThread.join(Duration.ofSeconds(30))).as("close finished").isTrue();
        verify(adminClient).close();
    }

    @Test
    public void testCloseClosesHealthCheckerBeingCreated() throws Exception {
        setup();
        PulsarClientImpl healthCheckerClient = mock(PulsarClientImpl.class);
        AtomicBoolean monitorHeldOnClose = new AtomicBoolean(false);
        doAnswer(inv -> {
            monitorHeldOnClose.set(Thread.holdsLock(pulsar));
            return null;
        }).when(healthCheckerClient).close();
        Thread closingThread = new Thread(pulsar::closeAsync, "closing-broker");
        // The broker starts closing while getHealthChecker() creates the health checker under the service's lock,
        // and the creation ends once the close waits for that lock
        healthCheckerClientFactory = customizer -> {
            Thread creatingThread = Thread.currentThread();
            closingThread.start();
            Awaitility.await().until(() -> {
                ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(closingThread.threadId());
                return threadInfo != null
                        && threadInfo.getThreadState() == Thread.State.BLOCKED
                        && threadInfo.getLockOwnerId() == creatingThread.threadId();
            });
            return healthCheckerClient;
        };

        pulsar.getHealthChecker();
        assertThat(closingThread.join(Duration.ofSeconds(30))).as("close finished").isTrue();
        verify(healthCheckerClient).close();
        assertThat(monitorHeldOnClose.get()).isFalse();
    }

    @Test
    public void testNoInternalAdminClientCreatedOnceClosed() throws Exception {
        setup();
        pulsar.close();

        // The close has closed the client it found, so nothing would close a new one
        assertThatThrownBy(() -> pulsar.getAdminClient()).isInstanceOf(PulsarServerException.class);
    }

    @DataProvider
    public Object[][] loadManagers() {
        return new Object[][] {{ModularLoadManagerImpl.class.getName()}, {ExtensibleLoadManagerImpl.class.getName()}};
    }

    @Test(dataProvider = "loadManagers")
    public void testCloseUnregistersMetadataStoreListeners(String loadManagerClassName) throws Exception {
        // Like the tests that restart brokers on a shared metadata store: the brokers that are closed must not
        // stay registered with the store
        @Cleanup
        LocalMemoryMetadataStore store =
                new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build());
        int listenerCount = store.getListenerCount();
        int sessionListenerCount = store.getSessionListenerCount();
        for (int i = 0; i < 2; i++) {
            PulsarTestContext context = PulsarTestContext.builder()
                    .localMetadataStore(store)
                    .configurationMetadataStore(store)
                    .configCustomizer(config -> {
                        config.setLoadManagerClassName(loadManagerClassName);
                        // The tableview that is kept in the metadata store, which the store must not keep reachable
                        config.setLoadManagerServiceUnitStateTableViewClassName(
                                ServiceUnitStateMetadataStoreTableViewImpl.class.getName());
                    })
                    .build();
            assertThat(store.getListenerCount()).as("listeners of a running broker").isGreaterThan(listenerCount);
            context.close();

            assertThat(store.getListenerCount()).as("listeners after closing broker %d", i)
                    .isEqualTo(listenerCount);
            assertThat(store.getSessionListenerCount()).as("session listeners after closing broker %d", i)
                    .isEqualTo(sessionListenerCount);
        }
    }

    @DataProvider
    public Object[][] ownershipLockExpiryScenarios() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "ownershipLockExpiryScenarios")
    public void testOwnershipLockExpiryLogging(boolean shuttingDown) throws Exception {
        @Cleanup
        ZookeeperServerTest zk = new ZookeeperServerTest(0);
        zk.start();
        @Cleanup
        ZKMetadataStore store = new ZKMetadataStore(zk.getHostPort(),
                MetadataStoreConfig.builder().build(), true);
        FaultInjectionMetadataStore faultStore = new FaultInjectionMetadataStore(store);
        @Cleanup
        PulsarTestContext context = PulsarTestContext.builder()
                .localMetadataStore(faultStore)
                .configurationMetadataStore(store)
                .build();
        PulsarService broker = context.getPulsarService();
        OwnershipCache ownershipCache = broker.getNamespaceService().getOwnershipCache();
        var bundle = broker.getNamespaceService().getNamespaceBundleFactory()
                .getFullBundle(NamespaceName.get("public/shutdown-ownership"));
        ownershipCache.tryAcquiringOwnership(bundle).get(10, TimeUnit.SECONDS);
        var lock = ownershipCache.getLocallyAcquiredLocks().get(bundle);
        assertThat(lock).isNotNull();

        @Cleanup
        TestLogAppender logAppender = TestLogAppender.create(OwnershipCache.class);

        if (shuttingDown) {
            // Failing broker deregistration skips graceful bundle unloading. The real coordination-service
            // shutdown must then release the still-registered ownership lock directly through LockManager.
            AtomicBoolean failureInjected = new AtomicBoolean();
            String brokerPath = LoadManager.LOADBALANCE_BROKERS_ROOT + "/" + broker.getBrokerId();
            faultStore.failConditional(new MetadataStoreException("Broker deregistration failed"),
                    (operation, path) -> {
                        if (operation == OperationType.DELETE && path.equals(brokerPath)) {
                            failureInjected.set(true);
                            return true;
                        }
                        return false;
                    });
            broker.closeAsync().get(30, TimeUnit.SECONDS);

            assertThat(failureInjected).isTrue();
            assertThat(broker.isRunning()).isFalse();
            assertThat(store.get(lock.getPath()).get(10, TimeUnit.SECONDS)).isEmpty();
        } else {
            // Replace the ephemeral lock atomically so revalidation sees a persistent node and expires
            // the lock. This exercises the real metadata notification and revalidation path, not release().
            byte[] data = store.get(lock.getPath()).get(10, TimeUnit.SECONDS).orElseThrow().getValue();
            store.getZkClient().multi(List.of(Op.delete(lock.getPath(), -1),
                    Op.create(lock.getPath(), data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT)));
            lock.getLockExpiredFuture().get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertThat(ownershipCache.getOwnedBundle(bundle)).isNull());
            assertThat(broker.isRunning()).isTrue();
        }
        assertThat(lock.getLockExpiredFuture()).isDone().isNotCompletedExceptionally();
        assertThat(ownershipCache.getLocallyAcquiredLocks()).doesNotContainKey(bundle);
        assertThat(ownershipCache.getOwnedBundle(bundle)).isNull();
        boolean expiryLogged = logAppender.getEvents().stream().anyMatch(event -> event.getLevel() == Level.INFO
                && event.getLoggerName().equals(OwnershipCache.class.getName())
                && event.getMessage().getFormattedMessage().contains("Resource lock has expired"));
        assertThat(expiryLogged).as("INFO expiry while shuttingDown=%s", shuttingDown).isEqualTo(!shuttingDown);
    }

    @Test
    public void testWebSocketServiceSharesBrokerConfigurationStore() throws Exception {
        // Only the broker's own (here mocked) client reaches the configuration store, as with a TLS store set up
        // through configurationStoreConfigPath; a WebSocket service opening its own client fails the startup.
        conf.setWebSocketServiceEnabled(true);
        setup();
        assertThat(pulsar.getWebSocketService()).as("embedded WebSocket service").isNotNull();
    }

    @Test
    public void testCreateManagedLedgerOffloaderUsesBrokerOffloadersDirectoryWhenPolicyHasNone() throws Exception {
        final var config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setOffloadersDirectory("/probe/broker-offloaders");
        config.setNarExtractionDirectory("/probe/nar");
        @Cleanup final var pulsar = new PulsarService(config);
        final var offloadersCache = mock(OffloadersCache.class);
        when(offloadersCache.getOrLoadOffloaders(any(), any())).thenReturn(new Offloaders());
        FieldUtils.writeField(pulsar, "offloadersCache", offloadersCache, true);

        // The loaded offloaders hold no driver, so the creation fails after the directory has been resolved.
        final var withoutDirectory = new OffloadPoliciesImpl();
        withoutDirectory.setManagedLedgerOffloadDriver("probe-driver");
        assertThatThrownBy(() -> pulsar.createManagedLedgerOffloader(withoutDirectory))
                .isInstanceOf(PulsarServerException.class);
        verify(offloadersCache).getOrLoadOffloaders(eq("/probe/broker-offloaders"), eq("/probe/nar"));

        final var withDirectory = new OffloadPoliciesImpl();
        withDirectory.setManagedLedgerOffloadDriver("probe-driver");
        withDirectory.setOffloadersDirectory("/probe/policy-offloaders");
        assertThatThrownBy(() -> pulsar.createManagedLedgerOffloader(withDirectory))
                .isInstanceOf(PulsarServerException.class);
        verify(offloadersCache).getOrLoadOffloaders(eq("/probe/policy-offloaders"), eq("/probe/nar"));
    }

    @Test
    public void testCreateManagedLedgerOffloaderFailsWithoutAnyOffloadersDirectory() throws Exception {
        final var config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setOffloadersDirectory(null);
        @Cleanup final var pulsar = new PulsarService(config);

        final var offloadPolicies = new OffloadPoliciesImpl();
        offloadPolicies.setManagedLedgerOffloadDriver("probe-driver");
        assertThatThrownBy(() -> pulsar.createManagedLedgerOffloader(offloadPolicies))
                .isInstanceOf(PulsarServerException.class)
                .hasRootCauseMessage("Offloader driver is configured to be 'probe-driver'"
                        + " but no offloaders directory is configured.");
    }

    @Test
    public void testMetadataSerDesThreads() throws Exception {
        final var numSerDesThreads = 5;
        final var config = new ServiceConfiguration();
        config.setMetadataStoreSerDesThreads(numSerDesThreads);
        config.setClusterName("test");
        config.setMetadataStoreUrl("memory:local");
        config.setConfigurationMetadataStoreUrl("memory:local");

        @Cleanup final var pulsar = new PulsarService(config);
        pulsar.start();

        BiConsumer<MetadataStore, String> verifier = (store, prefix) -> {
            final var serDes = new CustomMetadataSerDes();
            final var cache = store.getMetadataCache(prefix, serDes, MetadataCacheConfig.builder().build());
            for (int i = 0; i < 100 && serDes.threadNameToSerializedPaths.size() < numSerDesThreads; i++) {
                cache.create(prefix + i, "value-" + i).join();
                final var value = cache.get(prefix + i).join();
                assertEquals(value.orElseThrow(), "value-" + i);
                final var newValue = cache.readModifyUpdate(prefix + i, s -> s + "-updated").join();
                assertEquals(newValue, "value-" + i + "-updated");
                // Verify the serialization and deserialization are handled by the same thread
                assertEquals(serDes.threadNameToSerializedPaths, serDes.threadNameToDeserializedPaths);
            }
            log.info().attr("threadMapping", serDes.threadNameToSerializedPaths)
                    .log("SerDes thread mapping");
            assertEquals(serDes.threadNameToSerializedPaths.keySet().size(), numSerDesThreads);
            // Verify a path cannot be handled by multiple threads
            final var paths = serDes.threadNameToSerializedPaths.values().stream()
                .flatMap(Set::stream).sorted().toList();
            assertEquals(paths.stream().distinct().toList(), paths);
        };

        verifier.accept(pulsar.getLocalMetadataStore(), "/test-local/");
        verifier.accept(pulsar.getConfigurationMetadataStore(), "/test-config/");
    }

    private static class CustomMetadataSerDes implements MetadataSerde<String> {

        final Map<String, Set<String>> threadNameToSerializedPaths = new ConcurrentHashMap<>();
        final Map<String, Set<String>> threadNameToDeserializedPaths = new ConcurrentHashMap<>();

        @Override
        public byte[] serialize(String path, String value) throws IOException{
            threadNameToSerializedPaths.computeIfAbsent(Thread.currentThread().getName(),
                    __ -> ConcurrentHashMap.newKeySet()).add(path);
            return value.getBytes();
        }

        @Override
        public String deserialize(String path, byte[] data, Stat stat) throws IOException {
            threadNameToDeserializedPaths.computeIfAbsent(Thread.currentThread().getName(),
                    __ -> ConcurrentHashMap.newKeySet()).add(path);
            return new String(data);
        }
    }
}
