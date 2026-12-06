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
package org.apache.pulsar.broker.service;

import static org.apache.bookkeeper.client.RackawareEnsemblePlacementPolicyImpl.REPP_DNS_RESOLVER_CLASS;
import static org.apache.pulsar.bookie.rackawareness.BookieRackAffinityMapping.BOOKIE_INFO_ROOT_PATH;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import io.opentelemetry.api.OpenTelemetry;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.GarbageCollectorThread;
import org.apache.bookkeeper.bookie.ScanAndCompareGarbageCollector;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.bookie.storage.ldb.SingleDirectoryDbLedgerStorage;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.bookie.rackawareness.BookieRackAffinityMapping;
import org.apache.pulsar.broker.ManagedLedgerClientFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.common.policies.data.BookieAffinityGroupData;
import org.apache.pulsar.common.policies.data.BookieInfo;
import org.apache.pulsar.common.policies.data.BookiesRackConfiguration;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class BrokerBookieIsolationTest {

    private LocalBookkeeperEnsemble bkEnsemble;
    private PulsarService pulsarService;

    private static final List<ACL> Acl = ZooDefs.Ids.OPEN_ACL_UNSAFE;

    private final ObjectMapper jsonMapper = ObjectMapperFactory.create();

    @BeforeMethod
    protected void setup() throws Exception {
        // Start local bookkeeper ensemble
        bkEnsemble = new LocalBookkeeperEnsemble(4, 0);
        bkEnsemble.start();
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        if (pulsarService != null) {
            pulsarService.close();
            pulsarService = null;
        }
        if (bkEnsemble != null) {
            bkEnsemble.stop();
            bkEnsemble = null;
        }
    }

    @DataProvider
    public Object[][] rackEnforcement() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "rackEnforcement", timeOut = 60_000)
    public void testPlacementDuringBookieRackMetadataOutage(boolean enforceRacks) throws Exception {
        String cluster = "use";
        String isolatedGroup = "isolated";
        String plainTopic = "persistent://tenant/plain/topic";
        String isolatedTopic = "persistent://tenant/isolated/topic";
        BookieServer[] bookies = bkEnsemble.getBookies();
        Set<BookieId> isolatedBookies = Set.of(bookies[0].getBookieId(), bookies[1].getBookieId());
        Set<BookieId> otherBookies = Set.of(bookies[2].getBookieId(), bookies[3].getBookieId());
        setDefaultIsolationGroup(isolatedGroup, bkEnsemble.getZkClient(), isolatedBookies);

        CompletableFuture<Void> initialReadStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseInitialRead = new CompletableFuture<>();
        CompletableFuture<Void> refreshStarted = new CompletableFuture<>();
        CompletableFuture<Void> refreshRetried = new CompletableFuture<>();
        var refresh = new CompletableFuture<Optional<GetResult>>();
        AtomicBoolean holdRefresh = new AtomicBoolean();
        AtomicInteger initialReads = new AtomicInteger();

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setAdvertisedAddress("localhost");
        config.setTopicLevelPoliciesEnabled(false);
        config.setSystemTopicEnabled(false);
        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);
        config.setManagedLedgerDefaultEnsembleSize(2);
        // The local ensemble advertises all bookies on the same host. With a one-bookie write quorum, hard rack
        // placement permits their shared configured rack and rejects the default rack used before the first read.
        config.setBookkeeperClientEnforceMinNumRacksPerWriteQuorum(enforceRacks);
        config.setManagedLedgerDefaultWriteQuorum(enforceRacks ? 1 : 2);
        config.setManagedLedgerDefaultAckQuorum(enforceRacks ? 1 : 2);
        config.setManagedLedgerMaxEntriesPerLedger(2);
        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        pulsarService = new PulsarService(config) {
            @Override
            public MetadataStoreExtended createLocalMetadataStore(PulsarMetadataEventSynchronizer synchronizer,
                                                                  OpenTelemetry openTelemetry)
                    throws MetadataStoreException {
                MetadataStoreConfig storeConfig = MetadataStoreConfig.builder().synchronizer(synchronizer)
                        .openTelemetry(openTelemetry).build();
                return new ZKMetadataStore(config.getMetadataStoreUrl(), storeConfig, true) {
                    @Override
                    public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> options) {
                        if (!BOOKIE_INFO_ROOT_PATH.equals(path)) {
                            return super.get(path, options);
                        }
                        if (holdRefresh.get()) {
                            if (refresh.isCompletedExceptionally()) {
                                refreshRetried.complete(null);
                            } else {
                                refreshStarted.complete(null);
                            }
                            return refresh;
                        }
                        initialReads.incrementAndGet();
                        initialReadStarted.complete(null);
                        return releaseInitialRead.thenCompose(__ -> super.get(path, options));
                    }
                };
            }
        };

        CompletableFuture<Void> startup = CompletableFuture.runAsync(() -> {
            try {
                pulsarService.start();
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        try {
            initialReadStarted.get(10, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> startup.get(250, TimeUnit.MILLISECONDS));
            assertEquals(initialReads.get(), 1);
            releaseInitialRead.complete(null);
            startup.get(10, TimeUnit.SECONDS);
            @Cleanup
            PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();
            admin.clusters().createCluster(cluster,
                    ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build());
            admin.tenants().createTenant("tenant", new TenantInfoImpl(null, Set.of(cluster)));
            admin.namespaces().createNamespace("tenant/plain");
            admin.namespaces().createNamespace("tenant/isolated");
            admin.namespaces().setBookieAffinityGroup("tenant/isolated", BookieAffinityGroupData.builder()
                    .bookkeeperAffinityGroupPrimary(isolatedGroup).build());

            @Cleanup
            PulsarClient client = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                    .operationTimeout(10, TimeUnit.SECONDS).build();
            try (Producer<byte[]> producer = client.newProducer().topic(plainTopic).create()) {
                producer.send(new byte[] {1});
            }

            LedgerManager ledgerManager = pulsarService.getBookKeeperClient().getLedgerManager();
            try (Producer<byte[]> producer = client.newProducer().topic(isolatedTopic)
                    .enableBatching(false).sendTimeout(10, TimeUnit.SECONDS).create()) {
                MessageIdAdv first = (MessageIdAdv) producer.send(new byte[] {1});
                LedgerMetadata firstLedger = ledgerManager.readLedgerMetadata(first.getLedgerId())
                        .get(10, TimeUnit.SECONDS).getValue();
                assertEquals(Set.copyOf(firstLedger.getEnsembleAt(0)), isolatedBookies);

                holdRefresh.set(true);
                setDefaultIsolationGroup(isolatedGroup, bkEnsemble.getZkClient(), otherBookies);
                refreshStarted.get(10, TimeUnit.SECONDS);

                producer.send(new byte[] {2});
                MessageIdAdv rolled = (MessageIdAdv) producer.send(new byte[] {3});
                assertNotEquals(rolled.getLedgerId(), first.getLedgerId());
                LedgerMetadata nextLedger = ledgerManager.readLedgerMetadata(rolled.getLedgerId())
                        .get(10, TimeUnit.SECONDS).getValue();
                assertEquals(Set.copyOf(nextLedger.getEnsembleAt(0)), isolatedBookies);

                refresh.completeExceptionally(new MetadataStoreException("Unavailable /bookies"));
                refreshRetried.get(10, TimeUnit.SECONDS);
                producer.send(new byte[] {4});
                MessageIdAdv afterFailure = (MessageIdAdv) producer.send(new byte[] {5});
                assertNotEquals(afterFailure.getLedgerId(), rolled.getLedgerId());
                LedgerMetadata afterFailureLedger = ledgerManager.readLedgerMetadata(afterFailure.getLedgerId())
                        .get(10, TimeUnit.SECONDS).getValue();
                assertEquals(Set.copyOf(afterFailureLedger.getEnsembleAt(0)), isolatedBookies);

                // Let a scheduled retry read the new group without sending another metadata notification.
                holdRefresh.set(false);
                Awaitility.await("placement switches after /bookies recovers")
                        .atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
                            // Two entries trigger a rollover with the configured two-entry ledger limit.
                            producer.sendAsync(new byte[] {6}).get(5, TimeUnit.SECONDS);
                            MessageIdAdv afterRecovery = (MessageIdAdv) producer.sendAsync(new byte[] {7})
                                    .get(5, TimeUnit.SECONDS);
                            assertNotEquals(afterRecovery.getLedgerId(), afterFailure.getLedgerId());
                            LedgerMetadata recoveredLedger = ledgerManager
                                    .readLedgerMetadata(afterRecovery.getLedgerId())
                                    .get(5, TimeUnit.SECONDS).getValue();
                            assertEquals(Set.copyOf(recoveredLedger.getEnsembleAt(0)), otherBookies);
                        });
            }
        } finally {
            holdRefresh.set(false);
            releaseInitialRead.complete(null);
            refresh.completeExceptionally(new MetadataStoreException("Test ended"));
        }
    }

    /**
     * Validate that broker can support tenant based bookie isolation.
     *
     * <pre>
     * 1. create two bookie-info group : default-group and isolated-group
     * 2. namespace ns1 : uses default-group
     *    validate: bookie-ensemble for ns1-topics's ledger will be from default-group
     * 3. namespace ns2,ns3,ns4: uses isolated-group
     *    validate: bookie-ensemble for above namespace-topics's ledger will be from isolated-group
     * </pre>
     *
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testBookieIsolation() throws Exception {
        final String tenant1 = "tenant1";
        final String cluster = "use";
        final String ns1 = String.format("%s/%s", tenant1, "ns1");
        final String ns2 = String.format("%s/%s", tenant1, "ns2");
        final String ns3 = String.format("%s/%s", tenant1, "ns3");
        final String ns4 = String.format("%s/%s", tenant1, "ns4");
        final int totalPublish = 100;

        final String brokerBookkeeperClientIsolationGroups = "default-group";
        final String tenantNamespaceIsolationGroups = "tenant1-isolation";

        BookieServer[] bookies = bkEnsemble.getBookies();
        ZooKeeper zkClient = bkEnsemble.getZkClient();

        Set<BookieId> defaultBookies = Sets.newHashSet(bookies[0].getBookieId(),
                bookies[1].getBookieId());
        Set<BookieId> isolatedBookies = Sets.newHashSet(bookies[2].getBookieId(),
                bookies[3].getBookieId());

        setDefaultIsolationGroup(brokerBookkeeperClientIsolationGroups, zkClient, defaultBookies);
        setDefaultIsolationGroup(tenantNamespaceIsolationGroups, zkClient, isolatedBookies);

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setAdvertisedAddress("localhost");
        config.setBookkeeperClientIsolationGroups(brokerBookkeeperClientIsolationGroups);
        config.setDefaultNumberOfNamespaceBundles(8);

        config.setManagedLedgerDefaultEnsembleSize(2);
        config.setManagedLedgerDefaultWriteQuorum(2);
        config.setManagedLedgerDefaultAckQuorum(2);

        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);

        int totalEntriesPerLedger = 20;
        int totalLedgers = totalPublish / totalEntriesPerLedger;
        config.setManagedLedgerMaxEntriesPerLedger(totalEntriesPerLedger);
        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        pulsarService = new PulsarService(config);
        pulsarService.start();

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();

        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build();
        admin.clusters().createCluster(cluster, clusterData);
        TenantInfoImpl tenantInfo = new TenantInfoImpl(null, Sets.newHashSet(cluster));
        admin.tenants().createTenant(tenant1, tenantInfo);
        admin.namespaces().createNamespace(ns1);
        admin.namespaces().createNamespace(ns2);
        admin.namespaces().createNamespace(ns3);
        admin.namespaces().createNamespace(ns4);
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns3,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns4,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());

        assertEquals(admin.namespaces().getBookieAffinityGroup(ns2),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns3),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns4),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());

        //Checks the namespace bundles after setting the bookie affinity
        assertEquals(admin.namespaces().getBundles(ns2).getNumBundles(), config.getDefaultNumberOfNamespaceBundles());

        try {
            admin.namespaces().getBookieAffinityGroup(ns1);
            fail("ns1 should have no bookie affinity group set");
        } catch (PulsarAdminException.NotFoundException e) {
            // Ok
        }

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                .statsInterval(-1, TimeUnit.SECONDS).build();

        PersistentTopic topic1 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns1, "topic1", totalPublish);
        PersistentTopic topic2 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns2, "topic1", totalPublish);
        PersistentTopic topic3 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns3, "topic1", totalPublish);
        PersistentTopic topic4 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns4, "topic1", totalPublish);

        BookieImpl bookie1 = (BookieImpl) bookies[0].getBookie();
        LedgerManager ledgerManager = getLedgerManager(bookie1);

        // namespace: ns1
        ManagedLedgerImpl ml1 = (ManagedLedgerImpl) topic1.getManagedLedger();
        // totalLedgers = totalPublish / totalEntriesPerLedger. (totalPublish = 100, totalEntriesPerLedger = 20.)
        // The last ledger is full, a new empty ledger will be created.
        // The ledger is created async, so adding a wait is needed.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml1.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml1.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml1.getLedgersInfoAsList(), defaultBookies);

        // namespace: ns2
        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) topic2.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml2.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml2.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml2.getLedgersInfoAsList(), isolatedBookies);

        // namespace: ns3
        ManagedLedgerImpl ml3 = (ManagedLedgerImpl) topic3.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml3.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml3.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml3.getLedgersInfoAsList(), isolatedBookies);

        // namespace: ns4
        ManagedLedgerImpl ml4 = (ManagedLedgerImpl) topic4.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml4.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml4.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml4.getLedgersInfoAsList(), isolatedBookies);

        ManagedLedgerClientFactory mlFactory =
            (ManagedLedgerClientFactory) pulsarService.getManagedLedgerStorage();
        Map<EnsemblePlacementPolicyConfig, BookKeeper> bkPlacementPolicyToBkClientMap = mlFactory
                .getBkEnsemblePolicyToBookKeeperMap();

        // broker should create only 1 bk-client and factory per isolation-group
        assertEquals(bkPlacementPolicyToBkClientMap.size(), 1);

        // make sure bk-isolation group also configure REPP_DNS_RESOLVER_CLASS as ZkBookieRackAffinityMapping to
        // configure rack-aware policy with in isolated group
        Map<EnsemblePlacementPolicyConfig, BookKeeper> bkMap = mlFactory.getBkEnsemblePolicyToBookKeeperMap();
        BookKeeper bk = bkMap.values().iterator().next();
        Method getConf = BookKeeper.class.getDeclaredMethod("getConf");
        getConf.setAccessible(true);
        ClientConfiguration clientConf = (ClientConfiguration) getConf.invoke(bk);
        assertEquals(clientConf.getProperty(REPP_DNS_RESOLVER_CLASS), BookieRackAffinityMapping.class.getName());
    }

    @SuppressWarnings("unchecked")
    private LedgerManager getLedgerManager(BookieImpl bookie1) throws IllegalAccessException {
        DbLedgerStorage ledgerStorage =
                (DbLedgerStorage) FieldUtils.readDeclaredField(bookie1, "ledgerStorage", true);
        SingleDirectoryDbLedgerStorage singleDirectoryDbLedgerStorage =
                ((List<SingleDirectoryDbLedgerStorage>) FieldUtils
                        .readDeclaredField(ledgerStorage, "ledgerStorageList", true)).get(0);
        GarbageCollectorThread gcThread =
                (GarbageCollectorThread) FieldUtils.readDeclaredField(singleDirectoryDbLedgerStorage, "gcThread", true);
        ScanAndCompareGarbageCollector garbageCollector =
                (ScanAndCompareGarbageCollector) FieldUtils.readDeclaredField(gcThread, "garbageCollector", true);
        LedgerManager ledgerManager =
                (LedgerManager) FieldUtils.readDeclaredField(garbageCollector, "ledgerManager", true);
        return ledgerManager;
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetRackInfoAndAffinityGroupDuringProduce() throws Exception {
        final String tenant1 = "tenant1";
        final String cluster = "use";
        final String ns2 = String.format("%s/%s", tenant1, "ns2");
        final int totalPublish = 100;

        final String brokerBookkeeperClientIsolationGroups = "default-group";
        final String tenantNamespaceIsolationGroups = "tenant1-isolation";

        BookieServer[] bookies = bkEnsemble.getBookies();
        ZooKeeper zkClient = bkEnsemble.getZkClient();

        Set<BookieId> isolatedBookies = Sets.newHashSet(bookies[2].getBookieId(),
                bookies[3].getBookieId());

        ServiceConfiguration config = new ServiceConfiguration();
        config.setTopicLevelPoliciesEnabled(false);
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setAdvertisedAddress("localhost");
        config.setStrictBookieAffinityEnabled(true);
        config.setBookkeeperClientIsolationGroups(brokerBookkeeperClientIsolationGroups);

        config.setManagedLedgerDefaultEnsembleSize(2);
        config.setManagedLedgerDefaultWriteQuorum(2);
        config.setManagedLedgerDefaultAckQuorum(2);

        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);

        int totalEntriesPerLedger = 20;
        int totalLedgers = totalPublish / totalEntriesPerLedger;
        config.setManagedLedgerMaxEntriesPerLedger(totalEntriesPerLedger);
        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        pulsarService = new PulsarService(config);
        pulsarService.start();

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();

        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build();
        admin.clusters().createCluster(cluster, clusterData);
        TenantInfoImpl tenantInfo = new TenantInfoImpl(null, Sets.newHashSet(cluster));
        admin.tenants().createTenant(tenant1, tenantInfo);
        admin.namespaces().createNamespace(ns2);

        try {
            admin.namespaces().getBookieAffinityGroup(ns2);
            fail("ns2 should have no bookie affinity group set");
        } catch (PulsarAdminException.NotFoundException e) {
            // Ok
        }

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                .statsInterval(-1, TimeUnit.SECONDS).build();

        final String topicName = String.format("persistent://%s/%s", ns2, "topic1");

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("my-subscriber-name")
                .subscribe();
        consumer.close();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topicName)
                .sendTimeout(5, TimeUnit.SECONDS);

        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < 20; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        setDefaultIsolationGroup(tenantNamespaceIsolationGroups, zkClient, isolatedBookies);
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns2),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());

        PersistentTopic topic2 = (PersistentTopic) pulsarService.getBrokerService().getTopicReference(topicName).get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) topic2.getManagedLedger();
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ml.getConfig().getBookKeeperEnsemblePlacementPolicyProperties().size() > 0));

        for (int i = 0; i < 80; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        producer.close();

        BookieImpl bookie1 = (BookieImpl) bookies[0].getBookie();
        LedgerManager ledgerManager = getLedgerManager(bookie1);

        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) topic2.getManagedLedger();
        // namespace: ns2
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml2.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml2.getCurrentLedgerEntries(), 0);
        });
        List<LedgerInfo> ledgers = ml2.getLedgersInfoAsList();
        // validate ledgers' ensemble with affinity bookies
        // The second ledger will be created after the first ledger is full and the isolationGroup has not been set.
        for (int i = 2; i < ledgers.size(); i++) {
            LedgerInfo lInfo = ledgers.get(i);
            long ledgerId = lInfo.getLedgerId();
            CompletableFuture<Versioned<LedgerMetadata>> ledgerMetaFuture = ledgerManager.readLedgerMetadata(ledgerId);
            LedgerMetadata ledgerMetadata = ledgerMetaFuture.get().getValue();
            Set<BookieId> ledgerBookies = new HashSet<>();
            ledgerBookies.addAll(ledgerMetadata.getAllEnsembles().values().iterator().next());
            assertEquals(ledgerBookies.size(), isolatedBookies.size());
            ledgerBookies.removeAll(isolatedBookies);
            assertEquals(ledgerBookies.size(), 0);
        }
    }

    /**
     * Validate that broker can support tenant based strict bookie isolation.
     *
     * <pre>
     * 1. create one bookie-info group : isolated-group
     * 2. namespace ns1 : has none group
     *    validate: bookie-ensemble for ns1-topics's ledger will be from bookies don't belongs to any group
     *    if bookies don't belongs to any group are not enough, then, throw #BKNotEnoughBookiesException
     * 3. namespace ns2,ns3,ns4: uses isolated-group
     *    validate: bookie-ensemble for above namespace-topics's ledger will try to select from isolated-group firstly
     *    if bookies belongs to isolated-group are not enough
     *    then, bookies from secondary isolation group will be selected (if secondary isolation group set)
     *    if bookies still are not enough, then, bookies don't belongs to any group will be selected.
     * </pre>
     *
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testStrictBookieIsolation() throws Exception {
        final String tenant1 = "tenant1";
        final String cluster = "use";
        final String ns1 = String.format("%s/%s", tenant1, "ns1");
        final String ns2 = String.format("%s/%s", tenant1, "ns2");
        final String ns3 = String.format("%s/%s", tenant1, "ns3");
        final String ns4 = String.format("%s/%s", tenant1, "ns4");
        final int totalPublish = 100;

        final String brokerBookkeeperClientIsolationGroups = "default-group";
        final String tenantNamespaceIsolationGroups = "tenant1-isolation";

        BookieServer[] bookies = bkEnsemble.getBookies();
        ZooKeeper zkClient = bkEnsemble.getZkClient();

        Set<BookieId> defaultBookies = Sets.newHashSet(bookies[0].getBookieId(),
                bookies[1].getBookieId());
        Set<BookieId> isolatedBookies = Sets.newHashSet(bookies[2].getBookieId(),
                bookies[3].getBookieId());

        setDefaultIsolationGroup(tenantNamespaceIsolationGroups, zkClient, isolatedBookies);

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setAdvertisedAddress("localhost");
        config.setStrictBookieAffinityEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        config.setSystemTopicEnabled(false);
        config.setBookkeeperClientIsolationGroups(brokerBookkeeperClientIsolationGroups);

        config.setManagedLedgerDefaultEnsembleSize(2);
        config.setManagedLedgerDefaultWriteQuorum(2);
        config.setManagedLedgerDefaultAckQuorum(2);

        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);

        int totalEntriesPerLedger = 20;
        int totalLedgers = totalPublish / totalEntriesPerLedger;
        config.setManagedLedgerMaxEntriesPerLedger(totalEntriesPerLedger);
        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        pulsarService = new PulsarService(config);
        pulsarService.start();

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();

        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build();
        admin.clusters().createCluster(cluster, clusterData);
        TenantInfoImpl tenantInfo = new TenantInfoImpl(null, Sets.newHashSet(cluster));
        admin.tenants().createTenant(tenant1, tenantInfo);
        admin.namespaces().createNamespace(ns1);
        admin.namespaces().createNamespace(ns2);
        admin.namespaces().createNamespace(ns3);
        admin.namespaces().createNamespace(ns4);
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns3,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns4,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());

        assertEquals(admin.namespaces().getBookieAffinityGroup(ns2),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns3),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns4),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroups)
                        .build());

        try {
            admin.namespaces().getBookieAffinityGroup(ns1);
            fail("ns1 should have no bookie affinity group set");
        } catch (PulsarAdminException.NotFoundException e) {
            // Ok
        }

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                .statsInterval(-1, TimeUnit.SECONDS).build();

        PersistentTopic topic1 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns1, "topic1", totalPublish);
        PersistentTopic topic2 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns2, "topic1", totalPublish);
        PersistentTopic topic3 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns3, "topic1", totalPublish);
        PersistentTopic topic4 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns4, "topic1", totalPublish);

        BookieImpl bookie1 = (BookieImpl) bookies[0].getBookie();
        LedgerManager ledgerManager = getLedgerManager(bookie1);

        // namespace: ns1
        ManagedLedgerImpl ml1 = (ManagedLedgerImpl) topic1.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml1.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml1.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml1.getLedgersInfoAsList(), defaultBookies);

        // namespace: ns2
        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) topic2.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml2.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml2.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml2.getLedgersInfoAsList(), isolatedBookies);

        // namespace: ns3
        ManagedLedgerImpl ml3 = (ManagedLedgerImpl) topic3.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml3.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml3.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml3.getLedgersInfoAsList(), isolatedBookies);

        // namespace: ns4
        ManagedLedgerImpl ml4 = (ManagedLedgerImpl) topic4.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml4.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml4.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml4.getLedgersInfoAsList(), isolatedBookies);

        ManagedLedgerClientFactory mlFactory =
                (ManagedLedgerClientFactory) pulsarService.getManagedLedgerStorage();
        Map<EnsemblePlacementPolicyConfig, BookKeeper> bkPlacementPolicyToBkClientMap = mlFactory
                .getBkEnsemblePolicyToBookKeeperMap();

        // broker should create only 1 bk-client and factory per isolation-group
        assertEquals(bkPlacementPolicyToBkClientMap.size(), 2);

        // make sure bk-isolation group also configure REPP_DNS_RESOLVER_CLASS as ZkBookieRackAffinityMapping to
        // configure rack-aware policy with in isolated group
        Map<EnsemblePlacementPolicyConfig, BookKeeper> bkMap = mlFactory.getBkEnsemblePolicyToBookKeeperMap();
        BookKeeper bk = bkMap.values().iterator().next();
        Method getConf = BookKeeper.class.getDeclaredMethod("getConf");
        getConf.setAccessible(true);
        ClientConfiguration clientConf = (ClientConfiguration) getConf.invoke(bk);
        assertEquals(clientConf.getProperty(REPP_DNS_RESOLVER_CLASS), BookieRackAffinityMapping.class.getName());
    }

    /**
     * It verifies that "ZkIsolatedBookieEnsemblePlacementPolicy" considers secondary affinity-group if primary group
     * doesn't have enough non-faulty bookies.
     *
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testBookieIsolationWithSecondaryGroup() throws Exception {
        final String tenant1 = "tenant1";
        final String cluster = "use";
        final String ns1 = String.format("%s/%s", tenant1, "ns1");
        final String ns2 = String.format("%s/%s", tenant1, "ns2");
        final String ns3 = String.format("%s/%s", tenant1, "ns3");
        final String ns4 = String.format("%s/%s", tenant1, "ns4");
        final int totalPublish = 100;

        final String brokerBookkeeperClientIsolationGroups = "default-group";
        final String tenantNamespaceIsolationGroupsPrimary = "tenant1-isolation-primary";
        final String tenantNamespaceIsolationGroupsSecondary = "tenant1-isolation=secondary";

        BookieServer[] bookies = bkEnsemble.getBookies();
        ZooKeeper zkClient = bkEnsemble.getZkClient();

        Set<BookieId> defaultBookies = Sets.newHashSet(bookies[0].getBookieId(),
                bookies[1].getBookieId());
        Set<BookieId> isolatedBookies = Sets.newHashSet(bookies[2].getBookieId(),
                bookies[3].getBookieId());
        Set<BookieId> downedBookies = Sets.newHashSet(BookieId.parse("1.1.1.1:1111"),
                BookieId.parse("1.1.1.1:1112"));

        setDefaultIsolationGroup(brokerBookkeeperClientIsolationGroups, zkClient, defaultBookies);
        // primary group empty
        setDefaultIsolationGroup(tenantNamespaceIsolationGroupsPrimary, zkClient, downedBookies);
        setDefaultIsolationGroup(tenantNamespaceIsolationGroupsSecondary, zkClient, isolatedBookies);

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setTopicLevelPoliciesEnabled(false);
        config.setAdvertisedAddress("localhost");
        config.setBookkeeperClientIsolationGroups(brokerBookkeeperClientIsolationGroups);
        config.setManagedLedgerDefaultEnsembleSize(2);
        config.setManagedLedgerDefaultWriteQuorum(2);
        config.setManagedLedgerDefaultAckQuorum(2);
        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);

        int totalEntriesPerLedger = 20;
        int totalLedgers = totalPublish / totalEntriesPerLedger;
        config.setManagedLedgerMaxEntriesPerLedger(totalEntriesPerLedger);
        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        pulsarService = new PulsarService(config);
        pulsarService.start();

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();

        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build();
        admin.clusters().createCluster(cluster, clusterData);
        TenantInfoImpl tenantInfo = new TenantInfoImpl(null, Sets.newHashSet(cluster));
        admin.tenants().createTenant(tenant1, tenantInfo);
        admin.namespaces().createNamespace(ns1);
        admin.namespaces().createNamespace(ns2);
        admin.namespaces().createNamespace(ns3);
        admin.namespaces().createNamespace(ns4);
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns3,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns4,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .build());

        assertEquals(admin.namespaces().getBookieAffinityGroup(ns2),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns3),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns4),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .build());

        try {
            admin.namespaces().getBookieAffinityGroup(ns1);
            fail("ns1 should have no bookie affinity group set");
        } catch (PulsarAdminException.NotFoundException e) {
            // Ok
        }

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                .statsInterval(-1, TimeUnit.SECONDS).build();

        PersistentTopic topic1 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns1, "topic1", totalPublish);
        PersistentTopic topic2 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns2, "topic1", totalPublish);
        PersistentTopic topic3 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns3, "topic1", totalPublish);

        BookieImpl bookie1 = (BookieImpl) bookies[0].getBookie();
        LedgerManager ledgerManager = getLedgerManager(bookie1);

        // namespace: ns1
        ManagedLedgerImpl ml1 = (ManagedLedgerImpl) topic1.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml1.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml1.getCurrentLedgerEntries(), 0);
        });

        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml1.getLedgersInfoAsList(), defaultBookies);

        // namespace: ns2
        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) topic2.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml2.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml2.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml2.getLedgersInfoAsList(), isolatedBookies);

        // namespace: ns3
        ManagedLedgerImpl ml3 = (ManagedLedgerImpl) topic3.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml3.getLedgersInfoAsList().size(), totalLedgers + 1);
            assertEquals(ml3.getCurrentLedgerEntries(), 0);
        });
        // validate ledgers' ensemble with affinity bookies
        assertAffinityBookies(ledgerManager, ml3.getLedgersInfoAsList(), isolatedBookies);

        ManagedLedgerClientFactory mlFactory =
            (ManagedLedgerClientFactory) pulsarService.getManagedLedgerStorage();
        Map<EnsemblePlacementPolicyConfig, BookKeeper> bkPlacementPolicyToBkClientMap = mlFactory
                .getBkEnsemblePolicyToBookKeeperMap();

        // broker should create only 1 bk-client and factory per isolation-group
        assertEquals(bkPlacementPolicyToBkClientMap.size(), 1);

        // ns4 doesn't have secondary group so, the topic can't create a ledger and fails to load. Load it on the
        // broker, once the lookup has assigned its bundle: a client retries the persistence error until its
        // operation timeout.
        final String topic4 = String.format("persistent://%s/topic1", ns4);
        admin.lookups().lookupTopic(topic4);
        try {
            pulsarService.getBrokerService().getOrCreateTopic(topic4).get();
            fail("should have failed due to not enough non-faulty bookie");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.PersistenceException, e.toString());
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testDeleteIsolationGroup() throws Exception {

        final String tenant1 = "tenant1";
        final String cluster = "use";
        final String ns2 = String.format("%s/%s", tenant1, "ns2");
        final String ns3 = String.format("%s/%s", tenant1, "ns3");

        final String brokerBookkeeperClientIsolationGroups = "default-group";
        final String tenantNamespaceIsolationGroupsPrimary = "tenant1-isolation-primary";
        final String tenantNamespaceIsolationGroupsSecondary = "tenant1-isolation=secondary";

        BookieServer[] bookies = bkEnsemble.getBookies();
        ZooKeeper zkClient = bkEnsemble.getZkClient();

        Set<BookieId> defaultBookies = Sets.newHashSet(bookies[0].getBookieId(),
                bookies[1].getBookieId());
        Set<BookieId> isolatedBookies = Sets.newHashSet(bookies[2].getBookieId(),
                bookies[3].getBookieId());

        setDefaultIsolationGroup(brokerBookkeeperClientIsolationGroups, zkClient, defaultBookies);
        // primary group empty
        setDefaultIsolationGroup(tenantNamespaceIsolationGroupsPrimary, zkClient, new HashSet<>());
        setDefaultIsolationGroup(tenantNamespaceIsolationGroupsSecondary, zkClient, isolatedBookies);

        ServiceConfiguration config = new ServiceConfiguration();
        config.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
        config.setClusterName(cluster);
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        config.setBrokerServicePort(Optional.of(0));
        config.setAdvertisedAddress("localhost");
        config.setBookkeeperClientIsolationGroups(brokerBookkeeperClientIsolationGroups);

        config.setManagedLedgerDefaultEnsembleSize(2);
        config.setManagedLedgerDefaultWriteQuorum(2);
        config.setManagedLedgerDefaultAckQuorum(2);
        config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);

        config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        config.setManagedLedgerMaxEntriesPerLedger(1);
        pulsarService = new PulsarService(config);
        pulsarService.start();

        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(pulsarService.getWebServiceAddress()).build();

        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsarService.getWebServiceAddress()).build();
        admin.clusters().createCluster(cluster, clusterData);
        TenantInfoImpl tenantInfo = new TenantInfoImpl(null, Sets.newHashSet(cluster));
        admin.tenants().createTenant(tenant1, tenantInfo);
        admin.namespaces().createNamespace(ns2);
        admin.namespaces().createNamespace(ns3);

        // (1) set affinity-group
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        admin.namespaces().setBookieAffinityGroup(ns3,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());

        // (2) get affinity-group
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns2),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());
        assertEquals(admin.namespaces().getBookieAffinityGroup(ns3),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());

        // (3) delete affinity-group
        admin.namespaces().deleteBookieAffinityGroup(ns2);

        assertNull(admin.namespaces().getBookieAffinityGroup(ns2));

        assertEquals(admin.namespaces().getBookieAffinityGroup(ns3),
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());

        // (4) the bookie affinity group must not become the default isolation groups of the bookkeeper client
        // created for it: once it is removed, new ledgers fall back to the broker's isolation groups.
        admin.namespaces().setBookieAffinityGroup(ns2,
                BookieAffinityGroupData.builder()
                        .bookkeeperAffinityGroupPrimary(tenantNamespaceIsolationGroupsPrimary)
                        .bookkeeperAffinityGroupSecondary(tenantNamespaceIsolationGroupsSecondary)
                        .build());

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl(pulsarService.getBrokerServiceUrl())
                .statsInterval(-1, TimeUnit.SECONDS).build();

        BookieImpl bookie1 = (BookieImpl) bookies[0].getBookie();
        LedgerManager ledgerManager = getLedgerManager(bookie1);

        PersistentTopic topic1 = (PersistentTopic) createTopicAndPublish(pulsarClient, ns2, "topic1", 1);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) topic1.getManagedLedger();
        assertAffinityBookies(ledgerManager, ml.getLedgersInfoAsList(), isolatedBookies);

        admin.namespaces().deleteBookieAffinityGroup(ns2);
        // Wait for the topic to apply the removal, with no ledger creation in flight that could still use the
        // bookie affinity group
        Awaitility.await().untilAsserted(() -> {
            assertNull(ml.getConfig().getBookKeeperEnsemblePlacementPolicyClassName());
            assertEquals(ml.getState(), ManagedLedgerImpl.State.LedgerOpened);
        });
        long lastLedgerBeforeRemoval = ml.getLedgersInfoAsList().get(ml.getLedgersInfoAsList().size() - 1)
                .getLedgerId();

        // Each entry fills a ledger, so publishing rolls over to ledgers created after the removal
        createTopicAndPublish(pulsarClient, ns2, "topic1", 1);
        Awaitility.await().untilAsserted(() -> assertTrue(ml.getLedgersInfoAsList().stream()
                .anyMatch(ledgerInfo -> ledgerInfo.getLedgerId() > lastLedgerBeforeRemoval)));
        assertAffinityBookies(ledgerManager, ml.getLedgersInfoAsList().stream()
                .filter(ledgerInfo -> ledgerInfo.getLedgerId() > lastLedgerBeforeRemoval)
                .toList(), defaultBookies);
    }

    private void assertAffinityBookies(LedgerManager ledgerManager, List<LedgerInfo> ledgers1,
            Set<BookieId> defaultBookies) throws Exception {
        for (LedgerInfo lInfo : ledgers1) {
            long ledgerId = lInfo.getLedgerId();
            CompletableFuture<Versioned<LedgerMetadata>> ledgerMetaFuture = ledgerManager.readLedgerMetadata(ledgerId);
            LedgerMetadata ledgerMetadata = ledgerMetaFuture.get().getValue();
            Set<BookieId> ledgerBookies = new HashSet<>();
            ledgerBookies.addAll(ledgerMetadata.getAllEnsembles().values().iterator().next());
            assertEquals(ledgerBookies.size(), defaultBookies.size());
            ledgerBookies.removeAll(defaultBookies);
            assertEquals(ledgerBookies.size(), 0);
        }
    }

    private Topic createTopicAndPublish(PulsarClient pulsarClient, String ns, String topicLocalName, int totalPublish)
            throws Exception {
        final String topicName = String.format("persistent://%s/%s", ns, topicLocalName);
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("my-subscriber-name")
                .subscribe();
        consumer.close();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topicName)
                .sendTimeout(5, TimeUnit.SECONDS);

        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < totalPublish; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        producer.close();

        return pulsarService.getBrokerService().getTopicReference(topicName).get();
    }

    private void setDefaultIsolationGroup(String brokerBookkeeperClientIsolationGroups, ZooKeeper zkClient,
            Set<BookieId> bookieAddresses) throws Exception {
        BookiesRackConfiguration bookies = null;
        try {
            byte[] data = zkClient.getData(BookieRackAffinityMapping.BOOKIE_INFO_ROOT_PATH, false, null);
            System.out.println(new String(data));
            bookies = jsonMapper.readValue(data, BookiesRackConfiguration.class);
        } catch (KeeperException.NoNodeException e) {
            // Ok.. create new bookie znode
            zkClient.create(BookieRackAffinityMapping.BOOKIE_INFO_ROOT_PATH, "".getBytes(), Acl,
                    CreateMode.PERSISTENT);
        }
        if (bookies == null) {
            bookies = new BookiesRackConfiguration();
        }

        Map<String, BookieInfo> bookieInfoMap = new HashMap<>();
        for (BookieId bkSocket : bookieAddresses) {
            BookieInfo info = BookieInfo.builder().rack("use").hostname(bkSocket.toString()).build();
            bookieInfoMap.put(bkSocket.toString(), info);
        }
        bookies.put(brokerBookkeeperClientIsolationGroups, bookieInfoMap);

        zkClient.setData(BookieRackAffinityMapping.BOOKIE_INFO_ROOT_PATH, jsonMapper.writeValueAsBytes(bookies), -1);
    }
}
