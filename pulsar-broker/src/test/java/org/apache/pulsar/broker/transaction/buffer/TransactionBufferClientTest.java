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
package org.apache.pulsar.broker.transaction.buffer;

import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.HashedWheelTimer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferClientImpl;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferClientStatsImpl;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferHandlerImpl;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TransactionBufferClient;
import org.apache.pulsar.client.api.transaction.TransactionBufferClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.transaction.TransactionBufferHandler;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
@CustomLog
public class TransactionBufferClientTest extends TransactionTestBase {

    private TransactionBufferClient tbClient;
    TopicName partitionedTopicName = TopicName.get("persistent", "public", "test", "tb-client");
    int partitions = 10;
    private static final String namespace = "public/test";

    @Override
    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setBrokerCount(3);
        internalSetup();
        String[] brokerServiceUrlArr = getPulsarServiceList().get(0).getBrokerServiceUrl().split(":");
        String webServicePort = brokerServiceUrlArr[brokerServiceUrlArr.length - 1];
        admin.clusters().createCluster(CLUSTER_NAME, ClusterData.builder().serviceUrl("http://localhost:"
                + webServicePort).build());
        admin.tenants().createTenant("public",
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet(CLUSTER_NAME)));
        admin.namespaces().createNamespace(namespace, 10);
        admin.topics().createPartitionedTopic(partitionedTopicName.getPartitionedTopicName(), partitions);
        tbClient = TransactionBufferClientImpl.create(pulsarServiceList.get(0),
                new HashedWheelTimer(new DefaultThreadFactory("transaction-buffer")), 1000, 3000);
    }

    @Override
    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        tbClient.close();
        super.internalCleanup();
    }

    @Test
    public void testCommitOnTopic() throws ExecutionException, InterruptedException {
        List<CompletableFuture<TxnID>> futures = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            futures.add(tbClient.commitTxnOnTopic(topic, 1L, i, Long.MIN_VALUE));
        }
        for (int i = 0; i < futures.size(); i++) {
            assertEquals(futures.get(i).get().getMostSigBits(), 1L);
            assertEquals(futures.get(i).get().getLeastSigBits(), i);
        }
    }

    @Test
    public void testCommitOnTopicTimeoutReturnsServiceNotReady() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/tp");
        admin.topics().createNonPartitionedTopic(topicName);
        String ownerUrl = admin.lookups().lookupTopic(topicName);
        PulsarService topicOwner = pulsarServiceList.stream()
                .filter(pulsarService -> pulsarService.getBrokerServiceUrl().equals(ownerUrl))
                .findFirst()
                .orElseThrow();

        Topic topic = mock(Topic.class);
        CompletableFuture<Void> endTxnFuture = new CompletableFuture<>();
        when(topic.endTxn(any(TxnID.class), anyInt(), anyLong()))
                .thenReturn(endTxnFuture.orTimeout(100, TimeUnit.MILLISECONDS));
        CompletableFuture<Optional<Topic>> originalTopicFuture = topicOwner.getBrokerService().getTopics()
                .put(topicName, CompletableFuture.completedFuture(Optional.of(topic)));
        try {
            CompletableFuture<TxnID> commitFuture = tbClient.commitTxnOnTopic(topicName, 12L, 1L, 1L);

            try {
                commitFuture.get();
                fail("Commit should fail when the topic transaction buffer times out");
            } catch (Exception e) {
                Throwable actEx = FutureUtil.unwrapCompletionException(e);
                assertTrue(actEx instanceof PulsarClientException.ServiceNotReadyException,
                        actEx.getClass().getName());
            }
        } finally {
            topicOwner.getBrokerService().getTopics().put(topicName, originalTopicFuture);
        }
    }

    @Test
    public void testRecoveryTransactionBufferWhenCommonTopicAndSystemTopicAtDifferentBroker() throws Exception {
        for (int i = 0; i < getPulsarServiceList().size(); i++) {
            getPulsarServiceList().get(i).getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);
        }
        // The brokers share one configuration, which outlives their restarts: turn segmented snapshots off again for
        // the later tests.
        @Cleanup
        AutoCloseable restoreSnapshotConfig = () -> {
            for (int i = 0; i < getPulsarServiceList().size(); i++) {
                getPulsarServiceList().get(i).getConfig().setTransactionBufferSegmentedSnapshotEnabled(false);
            }
        };
        String topic1 = NAMESPACE1 + "/testRecoveryTransactionBufferWhenCommonTopicAndSystemTopicAtDifferentBroker";
        admin.tenants().createTenant(TENANT,
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet(CLUSTER_NAME)));
        admin.namespaces().createNamespace(NAMESPACE1, 4);
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet(CLUSTER_NAME)));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsarServiceList.get(0).getPulsarResources()
                .getNamespaceResources()
                .getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(3));
        PulsarService topicBroker = pulsarServiceList.get(0);
        PulsarService snapshotBroker = pulsarServiceList.get(1);
        NamespaceBundle topicBundle = topicBroker.getNamespaceService().getBundle(TopicName.get(topic1));
        // Assign ownership before any lookup can place all bundles on the same broker.
        topicBroker.getNamespaceService().getOwnershipCache().tryAcquiringOwnership(topicBundle)
                .get(10, TimeUnit.SECONDS);
        for (String snapshotTopic : List.of(SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT,
                SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS,
                SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT_INDEXES)) {
            String snapshotTopicName = NAMESPACE1 + "/" + snapshotTopic;
            NamespaceBundle snapshotBundle = snapshotBroker.getNamespaceService()
                    .getBundle(TopicName.get(snapshotTopicName));
            assertThat(snapshotBundle).as("Snapshot topic %s must be in a different bundle", snapshotTopicName)
                    .isNotEqualTo(topicBundle);
            if (!snapshotBroker.getNamespaceService().getOwnershipCache().isNamespaceBundleOwned(snapshotBundle)) {
                snapshotBroker.getNamespaceService().getOwnershipCache().tryAcquiringOwnership(snapshotBundle)
                        .get(10, TimeUnit.SECONDS);
            }
            assertThat(admin.lookups().lookupTopic(snapshotTopicName)).isEqualTo(snapshotBroker.getBrokerServiceUrl());
        }
        // Exercise the existence check for a snapshot topic owned by another broker.
        admin.topics().createNonPartitionedTopic(NAMESPACE1 + "/" + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT);
        admin.topics().createNonPartitionedTopic(topic1);
        assertThat(admin.lookups().lookupTopic(topic1)).isEqualTo(topicBroker.getBrokerServiceUrl());
        @Cleanup
        PulsarClient localPulsarClient = PulsarClient.builder()
                .serviceUrl(pulsarServiceList.get(0).getBrokerServiceUrl())
                .enableTransaction(true).build();
        @Cleanup
        Producer<byte[]> producer = localPulsarClient.newProducer(Schema.BYTES).topic(topic1).create();
        Transaction transaction = localPulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.HOURS)
                .build().get();
        producer.newMessage(transaction).send();
    }

    @Test
    public void testAbortOnTopic() throws ExecutionException, InterruptedException {
        List<CompletableFuture<TxnID>> futures = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            futures.add(tbClient.abortTxnOnTopic(topic, 1L, i, Long.MIN_VALUE));
        }
        for (int i = 0; i < futures.size(); i++) {
            assertEquals(futures.get(i).get().getMostSigBits(), 1L);
            assertEquals(futures.get(i).get().getLeastSigBits(), i);
        }
    }

    @Test
    public void testCommitOnSubscription() throws ExecutionException, InterruptedException {
        List<CompletableFuture<TxnID>> futures = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            futures.add(tbClient.commitTxnOnSubscription(topic, "test", 1L, i, -1L));
        }
        for (int i = 0; i < futures.size(); i++) {
            assertEquals(futures.get(i).get().getMostSigBits(), 1L);
            assertEquals(futures.get(i).get().getLeastSigBits(), i);
        }
    }

    @Test
    public void testAbortOnSubscription() throws ExecutionException, InterruptedException {
        List<CompletableFuture<TxnID>> futures = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            futures.add(tbClient.abortTxnOnSubscription(topic, "test", 1L, i, -1L));
        }
        for (int i = 0; i < futures.size(); i++) {
            assertEquals(futures.get(i).get().getMostSigBits(), 1L);
            assertEquals(futures.get(i).get().getLeastSigBits(), i);
        }
    }

    @Test
    public void testTransactionBufferMetrics() throws Exception {
        this.cleanup();
        this.setup();
        //Test commit
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            tbClient.commitTxnOnSubscription(topic, "test", 1L, i, -1L).get();
        }

        //test abort
        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            tbClient.abortTxnOnSubscription(topic, "test", 1L, i, -1L).get();
        }

        // A topic whose transaction buffer times out fails the request, so both failure counters record it once.
        String failingTopic = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/tb-client-failing");
        admin.topics().createNonPartitionedTopic(failingTopic);
        String ownerUrl = admin.lookups().lookupTopic(failingTopic);
        PulsarService topicOwner = pulsarServiceList.stream()
                .filter(pulsarService -> pulsarService.getBrokerServiceUrl().equals(ownerUrl))
                .findFirst()
                .orElseThrow();
        Topic timingOutTopic = mock(Topic.class);
        when(timingOutTopic.endTxn(any(TxnID.class), anyInt(), anyLong()))
                .thenReturn(new CompletableFuture<Void>().orTimeout(100, TimeUnit.MILLISECONDS));
        CompletableFuture<Optional<Topic>> originalTopicFuture = topicOwner.getBrokerService().getTopics()
                .put(failingTopic, CompletableFuture.completedFuture(Optional.of(timingOutTopic)));
        try {
            assertThat(tbClient.commitTxnOnTopic(failingTopic, 1L, 1L, -1L))
                    .failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.ServiceNotReadyException.class);
            assertThat(tbClient.abortTxnOnTopic(failingTopic, 1L, 1L, -1L))
                    .failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.ServiceNotReadyException.class);
        } finally {
            topicOwner.getBrokerService().getTopics().put(failingTopic, originalTopicFuture);
        }

        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsarServiceList.get(0), true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metricsMap = parseMetrics(metricsStr);

        Collection<Metric> abortFailed = metricsMap.get("pulsar_txn_tb_client_abort_failed_total");
        Collection<Metric> commitFailed = metricsMap.get("pulsar_txn_tb_client_commit_failed_total");
        Collection<Metric> abortLatencyCount =
                metricsMap.get("pulsar_txn_tb_client_abort_latency_count");
        Collection<Metric> commitLatencyCount =
                metricsMap.get("pulsar_txn_tb_client_commit_latency_count");
        Collection<Metric> pending = metricsMap.get("pulsar_txn_tb_client_pending_requests");

        for (Collection<Metric> failed : List.of(abortFailed, commitFailed)) {
            List<Metric> series = failed.stream()
                    .filter(metric -> failingTopic.equals(metric.tags.get("topic")))
                    .toList();
            assertEquals(series.size(), 1);
            assertEquals(series.get(0).value, 1D);
            assertEquals(failed.stream().mapToDouble(metric -> metric.value).sum(), 1D);
        }
        // The partition topics only ever succeeded, so no latency series exists for the failed topic.
        assertFalse(abortLatencyCount.stream().anyMatch(m -> failingTopic.equals(m.tags.get("topic"))));
        assertFalse(commitLatencyCount.stream().anyMatch(m -> failingTopic.equals(m.tags.get("topic"))));

        for (int i = 0; i < partitions; i++) {
            String topic = partitionedTopicName.getPartition(i).toString();
            Optional<Metric> optional = abortLatencyCount.stream()
                    .filter(metric -> metric.tags.get("topic").equals(topic)).findFirst();

            assertTrue(optional.isPresent());
            assertEquals(optional.get().value, 1D);

            Optional<Metric> optional1 = commitLatencyCount.stream()
                    .filter(metric -> metric.tags.get("topic").equals(topic)).findFirst();
            assertTrue(optional1.isPresent());
            assertEquals(optional1.get().value, 1D);
        }

        assertEquals(pending.size(), 1);
    }

    /**
     * This is a flaky test.
     */
    @Test
    public void testTransactionBufferClientTimeout() throws Exception {
        PulsarClientImpl mockClient = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(mockClient.getCnxPool()).thenReturn(connectionPool);
        CompletableFuture<ClientCnx> completableFuture = new CompletableFuture<>();
        ClientCnx clientCnx = mock(ClientCnx.class);
        completableFuture.complete(clientCnx);
        when(mockClient.getConnection(anyString())).thenReturn(completableFuture);
        when(mockClient.getConnection(anyString(), anyInt())).thenReturn(
                CompletableFuture.completedFuture(Pair.of(clientCnx, false)));
        when(mockClient.getConnection(any(), any(), anyInt())).thenReturn(completableFuture);
        ChannelHandlerContext cnx = mock(ChannelHandlerContext.class);
        when(clientCnx.ctx()).thenReturn(cnx);
        Channel channel = mock(Channel.class);
        when(cnx.channel()).thenReturn(channel);

        when(channel.isActive()).thenReturn(true);

        @Cleanup("stop")
        HashedWheelTimer hashedWheelTimer = new HashedWheelTimer();
        TransactionBufferHandlerImpl transactionBufferHandler =
                new TransactionBufferHandlerImpl(mockPulsarService(mockClient), hashedWheelTimer, 1000, 3000);
        CompletableFuture<TxnID> endFuture =
                transactionBufferHandler.endTxnOnTopic("test", 1, 1, TxnAction.ABORT, 1);

        Field field = TransactionBufferHandlerImpl.class.getDeclaredField("outstandingRequests");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        ConcurrentSkipListMap<Long, Object> outstandingRequests =
                (ConcurrentSkipListMap<Long, Object>) field.get(transactionBufferHandler);

        Awaitility.await().atMost(1, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(outstandingRequests.size(), 1);
        });

        Awaitility.await().atLeast(2, TimeUnit.SECONDS).until(() -> {
            if (outstandingRequests.size() == 0) {
                return true;
            }
            return false;
        });

        try {
            endFuture.get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof TransactionBufferClientException.RequestTimeoutException);
        }
    }

    @Test
    public void testTransactionBufferChannelUnActive() throws PulsarServerException {
        PulsarClientImpl mockClient = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(mockClient.getCnxPool()).thenReturn(connectionPool);
        ClientCnx clientCnx = mock(ClientCnx.class);
        when(mockClient.getConnection(anyString(), anyInt())).thenReturn(
                CompletableFuture.completedFuture(Pair.of(clientCnx, false)));
        ChannelHandlerContext cnx = mock(ChannelHandlerContext.class);
        when(clientCnx.ctx()).thenReturn(cnx);
        Channel channel = mock(Channel.class);
        when(cnx.channel()).thenReturn(channel);

        when(channel.isActive()).thenReturn(false);

        @Cleanup("stop")
        HashedWheelTimer hashedWheelTimer = new HashedWheelTimer();
        TransactionBufferHandlerImpl transactionBufferHandler =
                new TransactionBufferHandlerImpl(mockPulsarService(mockClient), hashedWheelTimer, 1000, 3000);
        try {
            transactionBufferHandler.endTxnOnTopic("test", 1, 1, TxnAction.ABORT, 1).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof PulsarClientException.LookupException);
        }

        when(channel.isActive()).thenReturn(true);

        try {
            transactionBufferHandler.endTxnOnTopic("test", 1, 1, TxnAction.ABORT, 1).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof TransactionBufferClientException.RequestTimeoutException);
        }
    }

    @Test
    public void testTransactionBufferConnectionClosedBeforeHandshake() throws PulsarServerException {
        PulsarClientImpl mockClient = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(mockClient.getCnxPool()).thenReturn(connectionPool);
        // Simulate ClientCnx#channelInactive completing the connection future with
        // ConnectException("Connection already closed") before the handshake finishes.
        when(mockClient.getConnection(anyString(), anyInt())).thenReturn(
                CompletableFuture.failedFuture(
                        new PulsarClientException.ConnectException("Connection already closed")));

        @Cleanup("stop")
        HashedWheelTimer hashedWheelTimer = new HashedWheelTimer();
        TransactionBufferHandlerImpl transactionBufferHandler =
                new TransactionBufferHandlerImpl(mockPulsarService(mockClient), hashedWheelTimer, 1000, 3000);
        try {
            transactionBufferHandler.endTxnOnTopic("test", 1, 1, TxnAction.ABORT, 1).get();
            fail();
        } catch (Exception e) {
            // The connection-close failure must surface as LookupException so that
            // TransactionMetadataStoreService#isRetryableException keeps retrying the
            // end-txn instead of leaving the transaction stuck in COMMITTING/ABORTING.
            assertTrue(e.getCause() instanceof PulsarClientException.LookupException,
                    "expected LookupException but was " + e.getCause());
            assertTrue(e.getCause().getMessage().equals("Connection already closed"));
        }
    }

    @Test
    public void testTransactionBufferLookUp() throws Exception {
        String topic = "persistent://" + namespace + "/testTransactionBufferLookUp";
        String subName = "test";

        String abortTopic = topic + "_abort_sub";
        String commitTopic = topic + "_commit_sub";
        admin.topics().createNonPartitionedTopic(abortTopic);
        admin.topics().createSubscription(abortTopic, subName, MessageId.earliest);

        admin.topics().createNonPartitionedTopic(commitTopic);
        admin.topics().createSubscription(commitTopic, subName, MessageId.earliest);

        tbClient.abortTxnOnSubscription(abortTopic, "test", 1L, 1L, -1L).get();

        tbClient.commitTxnOnSubscription(commitTopic, "test", 1L, 1L, -1L).get();

        tbClient.abortTxnOnTopic(abortTopic, 1L, 1L, -1L).get();
        tbClient.commitTxnOnTopic(commitTopic, 1L, 1L, -1L).get();
    }

    @Test
    public void testTransactionBufferRequestCredits() throws Exception {
        String topic = "persistent://" + namespace + "/testTransactionBufferRequestCredits";
        String subName = "test";

        String abortTopic = topic + "_abort_sub";
        String commitTopic = topic + "_commit_sub";

        admin.topics().createNonPartitionedTopic(abortTopic);
        admin.topics().createSubscription(abortTopic, subName, MessageId.earliest);

        admin.topics().createNonPartitionedTopic(commitTopic);
        admin.topics().createSubscription(commitTopic, subName, MessageId.earliest);

        tbClient.abortTxnOnSubscription(abortTopic, "test", 1L, 1L, -1L).get();
        tbClient.commitTxnOnSubscription(commitTopic, "test", 1L, 1L, -1L).get();

        tbClient.abortTxnOnTopic(abortTopic, 1L, 1L, -1L).get();
        tbClient.commitTxnOnTopic(commitTopic, 1L, 1L, -1L).get();

        assertEquals(tbClient.getAvailableRequestCredits(), 1000);
    }

    @Test
    public void testTransactionBufferPendingRequests() throws Exception {
        // The pending requests gauge asks the handler on every scrape. The Prometheus collectors are shared by
        // every client in the process and bound to the first client's handler, so close the live ones and create
        // a client bound to a handler the test controls, then check that the scraped value follows it. The live
        // clients keep the collectors that were closed, so the brokers are started again at the end.
        PulsarService pulsar = pulsarServiceList.get(0);
        TransactionBufferHandler handler = mock(TransactionBufferHandler.class);
        AtomicInteger pendingCount = new AtomicInteger(3);
        when(handler.getPendingRequestsCount()).thenAnswer(invocation -> pendingCount.get());
        new TransactionBufferClientStatsImpl(pulsar, true, handler).close();
        TransactionBufferClientStats stats = new TransactionBufferClientStatsImpl(pulsar, true, handler);
        try {
            assertEquals(scrapePendingRequests(pulsar), 3D);
            pendingCount.set(0);
            assertEquals(scrapePendingRequests(pulsar), 0D);
        } finally {
            stats.close();
        }
        // If this test fails, TestRetrySupport starts the brokers again before the next test.
        this.cleanup();
        this.setup();
    }

    private static double scrapePendingRequests(PulsarService pulsar) throws Exception {
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        List<Metric> pending =
                new ArrayList<>(parseMetrics(statsOut.toString()).get("pulsar_txn_tb_client_pending_requests"));
        assertEquals(pending.size(), 1);
        return pending.get(0).value;
    }

    @Test
    public void testEndTopicNotExist() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/missing-topic");
        String sub = "test";
        assertThat(admin.topics().getList(namespace)).doesNotContain(topic);

        assertThat(tbClient.abortTxnOnTopic(topic, 1L, 2L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 2L));
        assertThat(tbClient.commitTxnOnTopic(topic, 1L, 3L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 3L));
        assertThat(tbClient.abortTxnOnSubscription(topic, sub, 1L, 2L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 2L));
        assertThat(tbClient.commitTxnOnSubscription(topic, sub, 1L, 3L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 3L));

        assertThat(admin.topics().getList(namespace)).doesNotContain(topic);
    }

    @Test
    public void testEndSubNotExist() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/missing-subscription");
        String sub = "test";
        admin.topics().createNonPartitionedTopic(topic);
        assertThat(admin.topics().getSubscriptions(topic)).doesNotContain(sub);

        assertThat(tbClient.abortTxnOnSubscription(topic, sub, 1L, 2L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 2L));
        assertThat(tbClient.commitTxnOnSubscription(topic, sub, 1L, 3L, -1L).get(10, TimeUnit.SECONDS))
                .isEqualTo(new TxnID(1L, 3L));

        assertThat(admin.topics().getSubscriptions(topic)).doesNotContain(sub);
    }

    /**
     * Returns a {@link PulsarService} that hands the given client to a {@link TransactionBufferHandlerImpl}. Stubbing
     * getClient() on one of the brokers instead would leave the mock in that broker for the later tests.
     */
    private PulsarService mockPulsarService(PulsarClientImpl client) throws PulsarServerException {
        NamespaceService namespaceService = pulsarServiceList.get(0).getNamespaceService();
        PulsarService pulsarService = mock(PulsarService.class);
        when(pulsarService.getNamespaceService()).thenReturn(namespaceService);
        when(pulsarService.getClient()).thenReturn(client);
        return pulsarService;
    }
}
