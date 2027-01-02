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

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl.TOPIC;
import static org.apache.pulsar.common.naming.SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN;
import static org.apache.pulsar.common.naming.SystemTopicNames.TRANSACTION_COORDINATOR_LOG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedCursorTestUtil;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.impl.NonAppendableLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.NullLedgerOffloader;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.http.HttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.PulsarMetadataEventSynchronizer.State;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentReplicator;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilterDefinition;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.plugin.EntryFilterTest;
import org.apache.pulsar.broker.stats.BrokerOperabilityMetrics.TopicLoadFailureReason;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsServlet;
import org.apache.pulsar.broker.stats.prometheus.PrometheusRawMetricsProvider;
import org.apache.pulsar.broker.testcontext.MockEntryFilterProvider;
import org.apache.pulsar.broker.testinterceptor.BrokerTestInterceptor;
import org.apache.pulsar.client.admin.BrokerStats;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.PartitionedProducerImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.PulsarServiceNameResolver;
import org.apache.pulsar.client.impl.auth.AuthenticationTls;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.glassfish.jersey.client.JerseyClient;
import org.glassfish.jersey.client.JerseyClientBuilder;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class BrokerServiceTest extends BrokerTestBase {

    private volatile PulsarResources migrationTestResources;
    private final Map<TopicName, Answer<?>> bundleLookupAnswers = new ConcurrentHashMap<>();
    private final Map<TopicName, Answer<?>> ownershipCheckerAnswers = new ConcurrentHashMap<>();

    @Test
    public void testTopicLoadTimeoutReason() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        assertEquals(context.getTopicLoadTimeoutReason(), TopicLoadFailureReason.TIMEOUT);

        assertTimeoutReason(context, TopicLoadingTracePoints.NAMESPACE_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_NAMESPACE_POLICIES);
        assertTimeoutReason(context, TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_TOPIC_POLICIES);
        assertTimeoutReason(context, TopicLoadingTracePoints.GLOBAL_TOPIC_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_TOPIC_POLICIES);
        assertTimeoutReason(context, TopicLoadingTracePoints.LOCAL_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_NAMESPACE_POLICIES);
        assertTimeoutReason(context, TopicLoadingTracePoints.OPEN_ML, TopicLoadFailureReason.TIMEOUT_LOAD_ML);
        assertTimeoutReason(context, TopicLoadingTracePoints.INIT, TopicLoadFailureReason.TIMEOUT_INIT);
        assertTimeoutReason(context, TopicLoadingTracePoints.PRE_CREATE_COMPACTED_SUB,
                TopicLoadFailureReason.TIMEOUT_INIT);
        assertTimeoutReason(context, TopicLoadingTracePoints.REPLICATION, TopicLoadFailureReason.TIMEOUT_INIT);
        assertTimeoutReason(context, TopicLoadingTracePoints.DEDUPLICATION, TopicLoadFailureReason.TIMEOUT_DEDUP);

        assertTimeoutReasonWithPendingInit(TopicLoadingTracePoints.NAMESPACE_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_NAMESPACE_POLICIES);
        assertTimeoutReasonWithPendingInit(TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES,
                TopicLoadFailureReason.TIMEOUT_LOAD_TOPIC_POLICIES);
    }

    @Test
    public void testTopicLoadFailureReasonIsTraced() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Void> future = new CompletableFuture<>();

        context.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES, future);
        future.completeExceptionally(new RuntimeException());

        assertEquals(context.getTopicLoadFailureReason(), TopicLoadFailureReason.FAILED_LOAD_NAMESPACE_POLICIES);
    }

    @Test
    public void testCloseRecordsTimeoutTime() {
        TopicLoadingContext timeoutContext = new TopicLoadingContext(
                TopicName.get("persistent://public/default/test-timeout"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        timeoutContext.close(true);
        assertTrue(timeoutContext.isClosed());
        assertNotNull(timeoutContext.getTimeoutTimeInMillis());
        assertFalse(timeoutContext.getSnapshot().success());
        assertTrue(timeoutContext.getSnapshot().description().contains("state: failure"));
        assertTrue(timeoutContext.getSnapshot().description().contains("timeout timestamp:"));

        TopicLoadingContext successfulContext = new TopicLoadingContext(
                TopicName.get("persistent://public/default/test-success"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        successfulContext.close(false);
        assertTrue(successfulContext.isClosed());
        assertNull(successfulContext.getTimeoutTimeInMillis());
    }

    @Test
    public void testTimeoutSnapshotIncludesFailureStateAndPendingSteps() {
        TopicLoadingContext context = new TopicLoadingContext(
                TopicName.get("persistent://public/default/test-timeout"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Void> pendingFuture = new CompletableFuture<>();
        context.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES, pendingFuture);

        // This is the same order used by the topic-future completion observer before it emits the timeout log.
        context.close(true);
        var snapshot = context.getSnapshot();

        assertFalse(snapshot.completed());
        assertFalse(snapshot.success());
        assertTrue(snapshot.description().contains("state: failure"));
        assertTrue(snapshot.description().contains("pending steps: " + TopicLoadingTracePoints.NAMESPACE_POLICIES));
        assertTrue(snapshot.description().contains("timeout timestamp:"));

        pendingFuture.complete(null);
    }

    @Test
    public void testConcurrentPolicyLoadFailureReasonUsesFirstPendingReason() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Void> namespacePolicies = new CompletableFuture<>();
        CompletableFuture<Void> topicPolicies = new CompletableFuture<>();

        context.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES, namespacePolicies);
        context.trace(TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES, topicPolicies);
        namespacePolicies.completeExceptionally(new RuntimeException("failure"));

        assertEquals(context.getTopicLoadFailureReason(), TopicLoadFailureReason.FAILED_LOAD_NAMESPACE_POLICIES);
    }

    @Test
    public void testCompletedFailureIsAttributedToItsTracePoint() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Void> namespacePolicies = new CompletableFuture<>();

        context.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES, namespacePolicies);
        context.trace(TopicLoadingTracePoints.OWNERSHIP,
                CompletableFuture.failedFuture(new RuntimeException("failure")));

        assertEquals(context.getTopicLoadFailureReason(), TopicLoadFailureReason.FAILED_CHECK_OWNERSHIP);
    }

    @Test
    public void testFailedOwnershipCheckBeforeOpeningTheManagedLedgerIsAnOwnershipFailure() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));

        context.trace(TopicLoadingTracePoints.OWNERSHIP, CompletableFuture.completedFuture(null));
        context.trace(TopicLoadingTracePoints.OWNERSHIP_BEFORE_OPEN_ML,
                CompletableFuture.failedFuture(new RuntimeException("failure")));

        assertEquals(context.getTopicLoadFailureReason(), TopicLoadFailureReason.FAILED_CHECK_OWNERSHIP);
    }

    @Test
    public void testOwnershipValidationStartsAfterTopicCacheInsertion() throws Exception {
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/ownership-after-insertion-" + UUID.randomUUID());
        BrokerService brokerService = pulsar.getBrokerService();
        admin.lookups().lookupTopic(topicName.toString());
        CompletableFuture<Void> ownershipCheckStarted = new CompletableFuture<>();
        ownershipCheckerAnswers.put(topicName, invocation -> {
            Supplier<CompletableFuture<Boolean>> captured =
                    (Supplier<CompletableFuture<Boolean>>) invocation.callRealMethod();
            return (Supplier<CompletableFuture<Boolean>>) () -> {
                // The mapping function has returned before validation can enter the namespace resource lock.
                assertThat(brokerService.getTopics().get(topicName.toString()))
                        .as("the pending topic future is published before ownership validation")
                        .isNotNull();
                ownershipCheckStarted.complete(null);
                return captured.get();
            };
        });
        try {
            assertThat(brokerService.getTopic(topicName, true, null).get(10, TimeUnit.SECONDS)).isPresent();
            ownershipCheckStarted.get(10, TimeUnit.SECONDS);
        } finally {
            ownershipCheckerAnswers.remove(topicName);
            if (brokerService.getTopicReference(topicName.toString()).isPresent()) {
                admin.topics().delete(topicName.toString(), true);
            }
        }
    }

    @Test
    public void testTopicLoadDoesNotOpenTheManagedLedgerOfABundleNoLongerServed() throws Exception {
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/no-longer-served-" + UUID.randomUUID());
        BrokerService brokerService = spy(pulsar.getBrokerService());
        admin.lookups().lookupTopic(topicName.toString());
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(topicName);
        var ownershipChecker = pulsar.getNamespaceService().newTopicOwnershipChecker(topicName);
        CompletableFuture<Void> ownershipCheckStarted = new CompletableFuture<>();
        CompletableFuture<Void> continueOwnershipCheck = new CompletableFuture<>();
        TopicLoadingContext context = new TopicLoadingContext(topicName, true, new CompletableFuture<>(),
                mock(PulsarStats.class));
        context.setOwnershipChecker(() -> {
            ownershipCheckStarted.complete(null);
            return continueOwnershipCheck.thenCompose(__ -> ownershipChecker.get());
        });

        try {
            brokerService.createPersistentTopic0(context);
            ownershipCheckStarted.get(10, TimeUnit.SECONDS);
            // The real captured generation stops being served before its pre-open ownership check completes.
            pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, false).get();
            continueOwnershipCheck.complete(null);

            ExecutionException e = expectThrows(ExecutionException.class,
                    () -> context.getTopicFuture().get(10, TimeUnit.SECONDS));
            assertTrue(e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException, e.toString());
            assertEquals(context.getTopicLoadFailureReason(), TopicLoadFailureReason.FAILED_CHECK_OWNERSHIP);
            assertFalse(pulsar.getDefaultManagedLedgerFactory().getManagedLedgers()
                    .containsKey(topicName.getPersistenceNamingEncoding()));
        } finally {
            continueOwnershipCheck.complete(null);
            pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, true).get();
        }
    }

    @Test
    public void testPersistentTopicReloadPropagatesMigrationPolicyFailure() throws Exception {
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().unload(topicName);

        var pulsarResources = spy(pulsar.getPulsarResources());
        var clusterResources = spy(pulsarResources.getClusterResources());
        var clusterPoliciesResources = spy(clusterResources.getClusterPoliciesResources());
        doReturn(clusterResources).when(pulsarResources).getClusterResources();
        doReturn(clusterPoliciesResources).when(clusterResources).getClusterPoliciesResources();
        var policyReadFailure = new MetadataStoreException("Failed to read cluster migration policy");
        doReturn(CompletableFuture.failedFuture(policyReadFailure))
                .when(clusterPoliciesResources).getClusterPoliciesAsync(conf.getClusterName());

        migrationTestResources = pulsarResources;
        try {
            var topicLoadFuture = pulsar.getBrokerService().getTopic(topicName, false);
            long topicLoadTimeoutSeconds = pulsar.getConfiguration().getTopicLoadTimeoutSeconds();
            ExecutionException topicLoadException = expectThrows(ExecutionException.class,
                    () -> topicLoadFuture.get(topicLoadTimeoutSeconds + 5, TimeUnit.SECONDS));
            assertThat(topicLoadException.getCause())
                    .as("cause of persistent topic reload failure")
                    .isSameAs(policyReadFailure);
        } finally {
            migrationTestResources = null;
        }
    }

    @Test
    public void testTimedOutTopicLoadDoesNotOpenTheManagedLedger() throws Exception {
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/timed-out-load-" + UUID.randomUUID());
        BrokerService brokerService = spy(pulsar.getBrokerService());
        admin.lookups().lookupTopic(topicName.toString());
        var ownershipChecker = pulsar.getNamespaceService().newTopicOwnershipChecker(topicName);
        CompletableFuture<Void> ownershipCheckStarted = new CompletableFuture<>();
        CompletableFuture<Void> ownershipCheck = new CompletableFuture<>();
        ManagedLedgerFactory managedLedgerFactory = mock(ManagedLedgerFactory.class);
        doReturn(managedLedgerFactory).when(brokerService).getManagedLedgerFactoryForTopic(eq(topicName), any());
        TopicLoadingContext context = new TopicLoadingContext(topicName, true, new CompletableFuture<>(),
                mock(PulsarStats.class));
        context.setOwnershipChecker(() -> {
            ownershipCheckStarted.complete(null);
            return ownershipCheck.thenCompose(__ -> ownershipChecker.get());
        });
        CompletableFuture<Optional<Topic>> topicFuture = context.getTopicFuture();
        brokerService.getTopics().put(topicName.toString(), topicFuture);

        brokerService.createPersistentTopic0(context);
        ownershipCheckStarted.get(10, TimeUnit.SECONDS);
        // the load times out while it waits for the ownership check before opening the managed ledger
        topicFuture.completeExceptionally(new TimeoutException("Failed to load topic within timeout"));
        ownershipCheck.complete(null);

        // the timed-out future no longer blocks a new load of the topic
        Awaitility.await().untilAsserted(() -> assertNull(brokerService.getTopics().get(topicName.toString())));
        verify(managedLedgerFactory, never()).asyncOpen(anyString(), any(), any(), any(), any());
    }

    @Test
    public void testPendingTopicLoadThatTimedOutIsNotStarted() throws Exception {
        BrokerService brokerService = spy(pulsar.getBrokerService());
        Semaphore topicLoadSemaphore = brokerService.topicLoadRequestSemaphore.get();
        TopicName queuedTopicName = TopicName.get("persistent://prop/ns-abc/queued-load-" + UUID.randomUUID());
        TopicName otherTopicName = TopicName.get("persistent://prop/ns-abc/other-load-" + UUID.randomUUID());
        TopicLoadingContext queuedContext = new TopicLoadingContext(queuedTopicName, true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        TopicLoadingContext otherContext = new TopicLoadingContext(otherTopicName, true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Optional<Topic>> queuedFuture = queuedContext.getTopicFuture();
        brokerService.getTopics().put(queuedTopicName.toString(), queuedFuture);
        brokerService.getTopics().put(otherTopicName.toString(), otherContext.getTopicFuture());
        // Both loads bind to real owned generations before the permit queue is exercised.
        admin.lookups().lookupTopic(queuedTopicName.toString());
        admin.lookups().lookupTopic(otherTopicName.toString());
        try {
            // no permits are left, so the load is queued
            brokerService.topicLoadRequestSemaphore.set(new Semaphore(0));
            brokerService.loadOrCreatePersistentTopic(queuedContext);
            // the queued load times out while it waits for a permit
            queuedFuture.completeExceptionally(new TimeoutException("Failed to load topic within timeout"));

            // the next load to finish processes the queue
            brokerService.topicLoadRequestSemaphore.set(new Semaphore(1));
            brokerService.loadOrCreatePersistentTopic(otherContext).get(10, TimeUnit.SECONDS);

            Awaitility.await().untilAsserted(
                    () -> assertNull(brokerService.getTopics().get(queuedTopicName.toString())));
            verify(brokerService, never()).createPersistentTopic0(argThat(c -> c == queuedContext));
            admin.topics().delete(otherTopicName.toString(), true);
        } finally {
            brokerService.topicLoadRequestSemaphore.set(topicLoadSemaphore);
        }
    }

    @Test
    public void testPendingTopicLoadCanRetryAfterBundleSplit() throws Exception {
        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceService namespaceService = pulsar.getNamespaceService();
        String namespace = "prop/queued-split-" + UUID.randomUUID();
        TopicName topicName = TopicName.get("persistent://" + namespace + "/topic");
        String followingTopic = "persistent://prop/ns-abc/following-load-" + UUID.randomUUID();
        String triggeringTopic = "persistent://prop/ns-abc/triggering-load-" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace, 1);
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);
        admin.lookups().lookupTopic(topicName.toString());
        admin.lookups().lookupTopic(followingTopic);
        admin.lookups().lookupTopic(triggeringTopic);
        NamespaceBundle parentBundle = namespaceService.getBundle(topicName);
        Semaphore semaphore = brokerService.topicLoadRequestSemaphore.get();
        int permits = semaphore.availablePermits();
        assertThat(permits).isPositive();
        assertTrue(semaphore.tryAcquire(permits, 10, TimeUnit.SECONDS));
        boolean permitsHeld = true;
        Throwable testFailure = null;
        try {
            // Use the normal cache insertion and ownership checks, then wait until both loads really are queued.
            CompletableFuture<Optional<Topic>> queuedFuture = brokerService.getTopic(topicName, true, null);
            Awaitility.await().untilAsserted(() -> assertEquals(brokerService.getPendingTopicLoadCount(), 1));
            CompletableFuture<Optional<Topic>> followingFuture = brokerService.getTopic(followingTopic, true);
            Awaitility.await().untilAsserted(() -> assertEquals(brokerService.getPendingTopicLoadCount(), 2));

            // Splitting without unload leaves the child on this broker, but invalidates the queued parent's check.
            admin.namespaces().splitNamespaceBundle(namespace, parentBundle.getBundleRange(), false, null);
            NamespaceBundle childBundle = namespaceService.getBundle(topicName);
            assertThat(childBundle).isNotEqualTo(parentBundle);
            assertTrue(namespaceService.newTopicOwnershipChecker(topicName).get().get(10, TimeUnit.SECONDS));
            assertFalse(queuedFuture.isDone());

            semaphore.release(permits);
            permitsHeld = false;
            // Completion of a normal load drains the pending queue.
            brokerService.getTopic(triggeringTopic, true).get(10, TimeUnit.SECONDS);
            assertThatThrownBy(() -> queuedFuture.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            assertTrue(followingFuture.get(10, TimeUnit.SECONDS).isPresent());
            Awaitility.await().untilAsserted(() -> {
                assertNull(brokerService.getTopics().get(topicName.toString()));
                assertEquals(brokerService.getPendingTopicLoadCount(), 0);
                assertEquals(semaphore.availablePermits(), permits);
            });
            assertFalse(pulsar.getDefaultManagedLedgerFactory().getManagedLedgers()
                    .containsKey(topicName.getPersistenceNamingEncoding()));

            CompletableFuture<Optional<Topic>> retryFuture = brokerService.getTopic(topicName, true, null);
            assertNotSame(retryFuture, queuedFuture);
            assertTrue(retryFuture.get(10, TimeUnit.SECONDS).isPresent());
        } catch (Exception | AssertionError e) {
            testFailure = e;
            throw e;
        } finally {
            try {
                if (permitsHeld) {
                    semaphore.release(permits);
                    brokerService.getTopic(triggeringTopic, true).get(10, TimeUnit.SECONDS);
                }
                for (String topic : List.of(topicName.toString(), followingTopic, triggeringTopic)) {
                    if (brokerService.getTopicReference(topic).isPresent()
                            || pulsar.getDefaultManagedLedgerFactory().getManagedLedgers()
                            .containsKey(TopicName.get(topic).getPersistenceNamingEncoding())) {
                        admin.topics().delete(topic, true);
                    }
                }
                admin.namespaces().deleteNamespace(namespace);
            } catch (Exception | AssertionError cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    @Test
    public void testPendingTopicLoadsFailWhenTheBrokerShutsDown() throws Exception {
        BrokerService brokerService = spy(pulsar.getBrokerService());
        Semaphore topicLoadSemaphore = brokerService.topicLoadRequestSemaphore.get();
        long namespaceBundleUnloadingTimeoutMs = conf.getNamespaceBundleUnloadingTimeoutMs();
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/shutdown-load-" + UUID.randomUUID());
        TopicLoadingContext context = new TopicLoadingContext(topicName, true, new CompletableFuture<>(),
                mock(PulsarStats.class));
        CompletableFuture<Optional<Topic>> topicFuture = context.getTopicFuture();
        brokerService.getTopics().put(topicName.toString(), topicFuture);
        // acquire the ownership of the bundle so that the graceful unload unloads it
        admin.lookups().lookupTopic(topicName.toString());
        try {
            // no permits are left, so the load is queued
            brokerService.topicLoadRequestSemaphore.set(new Semaphore(0));
            brokerService.loadOrCreatePersistentTopic(context);
            assertFalse(topicFuture.isDone());

            // without failing the queued load first, unloading the bundle would wait for this timeout
            conf.setNamespaceBundleUnloadingTimeoutMs(TimeUnit.SECONDS.toMillis(60));
            long startNanos = System.nanoTime();
            pulsar.getBrokerService().unloadNamespaceBundlesGracefully();
            assertThat(System.nanoTime() - startNanos).isLessThan(TimeUnit.SECONDS.toNanos(30));

            assertTrue(topicFuture.isDone());
            assertThatThrownBy(topicFuture::get)
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class)
                    .hasMessageContaining("Broker is shutting down");
        } finally {
            brokerService.topicLoadRequestSemaphore.set(topicLoadSemaphore);
            conf.setNamespaceBundleUnloadingTimeoutMs(namespaceBundleUnloadingTimeoutMs);
            resetState();
        }
    }

    @Test
    public void testStaleFencedTopicCannotGateCurrentTopic() throws Exception {
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/stale-fence-" + UUID.randomUUID());
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName.toString()).create()) {
            Topic current = pulsar.getBrokerService().getTopicReference(topicName.toString()).orElseThrow();
            PersistentTopic stale = mock(PersistentTopic.class);
            doReturn(topicName.toString()).when(stale).getName();

            pulsar.getBrokerService().requireFreshOwnershipBeforeTopicReadmission(stale);

            assertTrue(pulsar.getNamespaceService().newTopicOwnershipChecker(topicName)
                    .get().get(10, TimeUnit.SECONDS));
            assertSame(pulsar.getBrokerService().getTopicReference(topicName.toString()).orElseThrow(), current);
        } finally {
            admin.topics().delete(topicName.toString(), true);
        }
    }

    @Test
    public void testNonStageTraceIsPending() {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        CompletableFuture<Void> future = new CompletableFuture<>();

        context.trace(TopicLoadingTracePoints.OWNERSHIP, future);
        assertTrue(context.isTracePending(TopicLoadingTracePoints.OWNERSHIP));

        future.complete(null);
        assertFalse(context.isTracePending(TopicLoadingTracePoints.OWNERSHIP));
    }

    private void assertTimeoutReason(TopicLoadingContext context, String stage,
                                     TopicLoadFailureReason expected) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        context.trace(stage, future);
        assertEquals(context.getTopicLoadTimeoutReason(), expected);
        future.complete(null);
    }

    private void assertTimeoutReasonWithPendingInit(String stage, TopicLoadFailureReason expected) {
        TopicLoadingContext context = new TopicLoadingContext(TopicName.get("persistent://public/default/test"), true,
                new CompletableFuture<>(), mock(PulsarStats.class));
        final var initTracePoint = context.startTrace(TopicLoadingTracePoints.INIT);
        CompletableFuture<Void> future = new CompletableFuture<>();
        context.trace(stage, future);

        context.close(true);
        assertEquals(context.getTopicLoadTimeoutReason(), expected);

        future.complete(null);
        context.finishTrace(initTracePoint, null);
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setSystemTopicEnabled(false);
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setTopicPoliciesServiceClassName(MockTopicPoliciesService.class.getName());
        super.baseSetup();
    }

    @Override
    protected void beforePulsarStart(PulsarService pulsar) throws Exception {
        super.beforePulsarStart(pulsar);
        // Install the stub before publishing the NamespaceService spy. The broker still calls getBundleAsync
        // to update topic stats after getTopic completes.
        var provider = pulsar.getNamespaceServiceProvider();
        Supplier<NamespaceService> namespaceServiceProvider = () -> {
            NamespaceService service = provider.get();
            doAnswer(invocation -> {
                TopicName topic = invocation.getArgument(0);
                Answer<?> answer = ownershipCheckerAnswers.get(topic);
                return answer != null ? answer.answer(invocation) : invocation.callRealMethod();
            }).when(service).newTopicOwnershipChecker(any(TopicName.class));
            doAnswer(invocation -> {
                TopicName topic = invocation.getArgument(0);
                Answer<?> answer = bundleLookupAnswers.get(topic);
                return answer != null ? answer.answer(invocation) : invocation.callRealMethod();
            }).when(service).getBundleAsync(any(TopicName.class));
            return service;
        };
        doReturn(namespaceServiceProvider).when(pulsar).getNamespaceServiceProvider();

        // Install the stubs before broker threads can call the shared PulsarService spy.
        PolicyFailureTestServices overrides = policyFailureTestServices;
        if (overrides != null) {
            doAnswer(invocation -> {
                SystemTopicBasedTopicPoliciesService policies = overrides.policies;
                return policies != null ? policies : invocation.callRealMethod();
            }).when(pulsar).getTopicPoliciesService();
        }
        doAnswer(invocation -> {
            if (overrides != null) {
                PulsarResources resources = overrides.initializingResources.get();
                if (resources != null) {
                    return resources;
                }
            }
            PulsarResources pulsarResources = migrationTestResources;
            return pulsarResources != null ? pulsarResources : invocation.callRealMethod();
        }).when(pulsar).getPulsarResources();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    // method for resetting state explicitly
    // this is required since setup & cleanup are using BeforeClass & AfterClass
    private void resetState() throws Exception {
        cleanup();
        setup();
    }

    @Test
    public void testShutDownWithMaxConcurrentUnload() throws Exception {
        int bundleNum = 3;
        int partitionCount = 12;
        cleanup();
        conf.setDefaultNumberOfNamespaceBundles(bundleNum);
        setup();
        final String topic = "persistent://prop/ns-abc/successTopic";
        admin.topics().createPartitionedTopic(topic, partitionCount);
        try (Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES).topic(topic).create();
             Producer<byte[]> timeoutProducer = pulsarClient.newProducer(Schema.BYTES).topic(topic)
                     .sendTimeout(1, TimeUnit.SECONDS).create()) {
            BundlesData bundlesData = admin.namespaces().getBundles("prop/ns-abc");
            assertEquals(bundlesData.getNumBundles(), bundleNum);
            List<String> list = admin.brokers().getActiveBrokers("test");
            assertEquals(list.size(), 1);
            BrokerService brokerService = pulsar.getBrokerService();
            List<ProducerImpl<byte[]>> partitionProducers = new ArrayList<>();
            for (Producer<byte[]> topicProducer : List.of(producer, timeoutProducer)) {
                List<ProducerImpl<byte[]>> partitions =
                        ((PartitionedProducerImpl<byte[]>) topicProducer).getProducers();
                assertEquals(partitions.size(), partitionCount);
                partitionProducers.addAll(partitions);
            }
            Set<Channel> producerChannels = new HashSet<>();
            partitionProducers.forEach(partitionProducer -> {
                assertTrue(partitionProducer.isConnected());
                ClientCnx cnx = partitionProducer.getClientCnx();
                assertNotNull(cnx);
                producerChannels.add(cnx.ctx().channel());
            });
            List<Channel> listenChannels = List.copyOf(brokerService.getListenChannels());
            assertFalse(listenChannels.isEmpty());
            EventLoopGroup acceptorGroup = brokerService.getAcceptorGroup();
            EventLoopGroup workerGroup = brokerService.executor();
            admin.brokers().shutDownBrokerGracefully(1, false);
            // We can only unload one bundle per second, so it takes at least 2 seconds.
            Awaitility.await().atLeast(bundleNum - 1, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(brokerService.getTopics().size(), 0);
            });
            Awaitility.await().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
                assertNull(pulsar.getBrokerService());
                assertEquals(pulsar.getState(), PulsarService.State.Closed);
                partitionProducers.forEach(partitionProducer ->
                        assertFalse(partitionProducer.isConnected(), "Every partition producer must be disconnected"));
                producerChannels.forEach(channel ->
                        assertTrue(channel.closeFuture().isDone(), "Every producer connection must be closed"));
                listenChannels.forEach(channel ->
                        assertFalse(channel.isOpen(), "Every broker listener must be closed"));
                assertTrue(acceptorGroup.isTerminated(), "Broker acceptor threads must terminate");
                assertTrue(workerGroup.isTerminated(), "Broker worker threads must terminate");
            });
            try {
                timeoutProducer.send("1".getBytes(StandardCharsets.UTF_8));
                fail("sending msg should timeout, because broker is down and there is only one broker");
            } catch (Exception e) {
                assertTrue(e instanceof PulsarClientException.TimeoutException);
            }
        }
        resetState();
    }

    @Test
    public void testOwnedNsCheck() throws Exception {
        final String namespace = BrokerTestUtil.newUniqueName("prop/owned-ns-check");
        admin.namespaces().createNamespace(namespace);
        final String topic = "persistent://" + namespace + "/successTopic";
        BrokerService service = pulsar.getBrokerService();

        assertThatThrownBy(() -> service.getOrCreateTopic(topic).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ServiceUnitNotReadyException.class);

        admin.lookups().lookupTopic(topic);

        assertThat(service.getOrCreateTopic(topic).get(10, TimeUnit.SECONDS)).isNotNull();
        assertThat(service.getTopicReference(topic)).isPresent();
    }

    @Test
    public void testBrokerServicePersistentTopicStats() throws Exception {
        // this test might fail if there are stats from other tests
        resetState();

        final String topicName = "persistent://prop/ns-abc/successTopic";
        final String subName = "successSub";

        TopicStats stats;
        SubscriptionStats subStats;

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();

        // subscription stats
        assertEquals(stats.getSubscriptions().keySet().size(), 1);
        assertEquals(subStats.getMsgBacklog(), 0);
        assertEquals(subStats.getConsumers().size(), 1);

        // storage stats
        assertEquals(stats.getOffloadedStorageSize(), 0);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();

        // publisher stats
        assertEquals(subStats.getMsgBacklog(), 10);
        assertEquals(stats.getPublishers().size(), 1);
        assertTrue(stats.getPublishers().get(0).getMsgRateIn() > 0.0);
        assertTrue(stats.getPublishers().get(0).getMsgThroughputIn() > 0.0);
        assertTrue(stats.getPublishers().get(0).getAverageMsgSize() > 0.0);
        assertNotNull(stats.getPublishers().get(0).getClientVersion());

        // aggregated publish stats
        assertEquals(stats.getMsgRateIn(), stats.getPublishers().get(0).getMsgRateIn());
        assertEquals(stats.getMsgThroughputIn(), stats.getPublishers().get(0).getMsgThroughputIn());
        double diff = stats.getAverageMsgSize() - stats.getPublishers().get(0).getAverageMsgSize();
        assertTrue(Math.abs(diff) < 0.000001);

        // consumer stats
        assertTrue(subStats.getConsumers().get(0).getMsgRateOut() > 0.0);
        assertTrue(subStats.getConsumers().get(0).getMsgThroughputOut() > 0.0);

        // aggregated consumer stats
        assertEquals(subStats.getMsgRateOut(), subStats.getConsumers().get(0).getMsgRateOut());
        assertEquals(subStats.getMsgThroughputOut(), subStats.getConsumers().get(0).getMsgThroughputOut());
        assertEquals(stats.getMsgRateOut(), subStats.getConsumers().get(0).getMsgRateOut());
        assertEquals(stats.getMsgThroughputOut(), subStats.getConsumers().get(0).getMsgThroughputOut());
        assertNotNull(subStats.getConsumers().get(0).getClientVersion());
        assertEquals(stats.getOffloadedStorageSize(), 0);

        Message<byte[]> msg;
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive();
            consumer.acknowledge(msg);
        }
        consumer.close();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();
        assertEquals(stats.getOffloadedStorageSize(), 0);

        assertEquals(subStats.getMsgBacklog(), 0);
    }

    @Test
    public void testConnectionController() throws Exception {
        cleanup();
        conf.setBrokerMaxConnections(3);
        conf.setBrokerMaxConnectionsPerIp(2);
        setup();
        final String topicName = "persistent://prop/ns-abc/connection" + UUID.randomUUID();
        List<PulsarClient> clients = new ArrayList<>();
        ClientBuilder clientBuilder =
                PulsarClient.builder().operationTimeout(1, TimeUnit.DAYS)
                        .connectionTimeout(1, TimeUnit.DAYS)
                        .serviceUrl(brokerUrl.toString());
        long startTime = System.currentTimeMillis();
        clients.add(createNewConnection(topicName, clientBuilder));
        clients.add(createNewConnection(topicName, clientBuilder));
        createNewConnectionAndCheckFail(topicName, clientBuilder);
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

        cleanup();
        conf.setBrokerMaxConnections(2);
        conf.setBrokerMaxConnectionsPerIp(3);
        setup();
        startTime = System.currentTimeMillis();
        clientBuilder.serviceUrl(brokerUrl.toString());
        clients.add(createNewConnection(topicName, clientBuilder));
        clients.add(createNewConnection(topicName, clientBuilder));
        createNewConnectionAndCheckFail(topicName, clientBuilder);
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

        resetState();
    }

    @Test
    public void testConnectionController2() throws Exception {
        cleanup();
        conf.setBrokerMaxConnections(0);
        conf.setBrokerMaxConnectionsPerIp(1);
        setup();
        final String topicName = "persistent://prop/ns-abc/connection" + UUID.randomUUID();
        List<PulsarClient> clients = new ArrayList<>();
        ClientBuilder clientBuilder =
                PulsarClient.builder().operationTimeout(1, TimeUnit.DAYS)
                        .connectionTimeout(1, TimeUnit.DAYS)
                        .serviceUrl(brokerUrl.toString());
        long startTime = System.currentTimeMillis();
        clients.add(createNewConnection(topicName, clientBuilder));
        createNewConnectionAndCheckFail(topicName, clientBuilder);
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

        cleanup();
        conf.setBrokerMaxConnections(1);
        conf.setBrokerMaxConnectionsPerIp(0);
        setup();
        startTime = System.currentTimeMillis();
        clientBuilder.serviceUrl(brokerUrl.toString());
        clients.add(createNewConnection(topicName, clientBuilder));
        createNewConnectionAndCheckFail(topicName, clientBuilder);
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

        cleanup();
        conf.setBrokerMaxConnections(1);
        conf.setBrokerMaxConnectionsPerIp(1);
        setup();
        startTime = System.currentTimeMillis();
        clientBuilder.serviceUrl(brokerUrl.toString());
        clients.add(createNewConnection(topicName, clientBuilder));
        createNewConnectionAndCheckFail(topicName, clientBuilder);
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

        cleanup();
        conf.setBrokerMaxConnections(0);
        conf.setBrokerMaxConnectionsPerIp(0);
        setup();
        clientBuilder.serviceUrl(brokerUrl.toString());
        startTime = System.currentTimeMillis();
        for (int i = 0; i < 10; i++) {
            clients.add(createNewConnection(topicName, clientBuilder));
        }
        assertTrue(System.currentTimeMillis() - startTime < 20 * 1000);
        cleanClient(clients);
        clients.clear();

    }

    private void createNewConnectionAndCheckFail(String topicName, ClientBuilder builder) throws Exception {
        PulsarClient client = null;
        try {
            client = createNewConnection(topicName, builder);
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Reached the maximum number of connections"));
        } finally {
            if (client != null) {
                client.close();
            }
        }
    }

    private PulsarClient createNewConnection(String topicName, ClientBuilder clientBuilder)
            throws PulsarClientException {
        PulsarClient client1 = clientBuilder.build();
        try {
            client1.newProducer().topic(topicName).create().close();
            return client1;
        } catch (PulsarClientException e) {
            client1.close();
            throw e;
        }
    }

    private void cleanClient(List<PulsarClient> clients) throws Exception {
        for (PulsarClient client : clients) {
            if (client != null) {
                client.close();
            }
        }
    }

    @Test
    public void testStatsOfStorageSizeWithSubscription() throws Exception {
        final String topicName = "persistent://prop/ns-abc/no-subscription";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();

        assertNotNull(topicRef);
        assertEquals(topicRef.getStats(false, false, false).storageSize, 0);

        for (int i = 0; i < 10; i++) {
            producer.send(new byte[10]);
        }

        assertTrue(topicRef.getStats(false, false, false).storageSize > 0);
    }

    @Test
    public void testBrokerServicePersistentRedeliverTopicStats() throws Exception {
        // this test might fail if there are stats from other tests
        resetState();

        final String topicName = "persistent://prop/ns-abc/successSharedTopic";
        final String subName = "successSharedSub";

        TopicStats stats;
        SubscriptionStats subStats;

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared).acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();

        // subscription stats
        assertEquals(stats.getSubscriptions().keySet().size(), 1);
        assertEquals(subStats.getMsgBacklog(), 0);
        assertEquals(subStats.getConsumers().size(), 1);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();

        // publisher stats
        assertEquals(subStats.getMsgBacklog(), 10);
        assertEquals(stats.getPublishers().size(), 1);
        assertTrue(stats.getPublishers().get(0).getMsgRateIn() > 0.0);
        assertTrue(stats.getPublishers().get(0).getMsgThroughputIn() > 0.0);
        assertTrue(stats.getPublishers().get(0).getAverageMsgSize() > 0.0);

        // aggregated publish stats
        assertEquals(stats.getMsgRateIn(), stats.getPublishers().get(0).getMsgRateIn());
        assertEquals(stats.getMsgThroughputIn(), stats.getPublishers().get(0).getMsgThroughputIn());
        double diff = stats.getAverageMsgSize() - stats.getPublishers().get(0).getAverageMsgSize();
        assertTrue(Math.abs(diff) < 0.000001);

        // consumer stats
        assertTrue(subStats.getConsumers().get(0).getMsgRateOut() > 0.0);
        assertTrue(subStats.getConsumers().get(0).getMsgThroughputOut() > 0.0);
        assertEquals(subStats.getMsgRateRedeliver(), 0.0);
        assertEquals(subStats.getConsumers().get(0).getUnackedMessages(), 10);

        // aggregated consumer stats
        assertEquals(subStats.getMsgRateOut(), subStats.getConsumers().get(0).getMsgRateOut());
        assertEquals(subStats.getMsgThroughputOut(), subStats.getConsumers().get(0).getMsgThroughputOut());
        assertEquals(subStats.getMsgRateRedeliver(), subStats.getConsumers().get(0).getMsgRateRedeliver());
        assertEquals(stats.getMsgRateOut(), subStats.getConsumers().get(0).getMsgRateOut());
        assertEquals(stats.getMsgThroughputOut(), subStats.getConsumers().get(0).getMsgThroughputOut());
        assertEquals(subStats.getMsgRateRedeliver(), subStats.getConsumers().get(0).getMsgRateRedeliver());
        assertEquals(subStats.getUnackedMessages(), subStats.getConsumers().get(0).getUnackedMessages());

        consumer.redeliverUnacknowledgedMessages();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();
        assertTrue(subStats.getMsgRateRedeliver() > 0.0);
        assertEquals(subStats.getMsgRateRedeliver(), subStats.getConsumers().get(0).getMsgRateRedeliver());

        Message<byte[]> msg;
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive();
            consumer.acknowledge(msg);
        }
        consumer.close();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        rolloverPerIntervalStats();
        stats = topicRef.getStats(false, false, false);
        subStats = stats.getSubscriptions().values().iterator().next();

        assertEquals(subStats.getMsgBacklog(), 0);
    }

    @Test
    public void testBrokerStatsMetrics() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";
        BrokerStats brokerStatsClient = admin.brokerStats();

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName).subscribe();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);
        Message<byte[]> msg = null;
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive();
            consumer.acknowledge(msg);
        }
        consumer.close();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);
        String json = brokerStatsClient.getMetrics();
        JsonArray metrics = new Gson().fromJson(json, JsonArray.class);

        // these metrics seem to be arriving in different order at different times...
        // is the order really relevant here?
        boolean namespaceDimensionFound = false;
        boolean topicLoadTimesDimensionFound = false;
        for (int i = 0; i < metrics.size(); i++) {
            try {
                String data = metrics.get(i).getAsJsonObject().get("dimensions").toString();
                if (!namespaceDimensionFound && data.contains("prop/ns-abc")) {
                    namespaceDimensionFound = true;
                }
                if (!topicLoadTimesDimensionFound && data.contains("prop/ns-abc")) {
                    topicLoadTimesDimensionFound = true;
                }
            } catch (Exception e) {
                /* it's possible there's no dimensions */
            }
        }

        assertTrue(namespaceDimensionFound && topicLoadTimesDimensionFound);

        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);
    }

    @Test
    public void testBrokerServiceNamespaceStats() throws Exception {
        // this test fails if there is state from other tests
        resetState();

        final int numBundles = 4;
        final String ns1 = "prop/stats1";
        final String ns2 = "prop/stats2";

        List<String> nsList = List.of(ns1, ns2);
        List<Producer<byte[]>> producerList = new ArrayList<>();

        BrokerStats brokerStatsClient = admin.brokerStats();

        for (String ns : nsList) {
            admin.namespaces().createNamespace(ns, numBundles);
            admin.namespaces().setNamespaceReplicationClusters(ns, Sets.newHashSet("test"), false);
            String topic1 = String.format("persistent://%s/topic1", ns);
            producerList.add(pulsarClient.newProducer().topic(topic1).create());
            String topic2 = String.format("persistent://%s/topic2", ns);
            producerList.add(pulsarClient.newProducer().topic(topic2).create());
        }

        rolloverPerIntervalStats();
        String json = brokerStatsClient.getTopics();
        JsonObject topicStats = new Gson().fromJson(json, JsonObject.class);
        assertEquals(topicStats.size(), 2, topicStats.toString());

        for (String ns : nsList) {
            JsonObject nsObject = topicStats.getAsJsonObject(ns);
            List<String> topicList = admin.namespaces().getTopics(ns);
            for (String topic : topicList) {
                NamespaceBundle bundle = (NamespaceBundle) pulsar.getNamespaceService().getBundle(TopicName.get(topic));
                JsonObject bundleObject = nsObject.getAsJsonObject(bundle.getBundleRange());
                JsonObject topicObject = bundleObject.getAsJsonObject("persistent");
                AtomicBoolean topicPresent = new AtomicBoolean();
                topicObject.entrySet().iterator().forEachRemaining(persistentTopic -> {
                    if (persistentTopic.getKey().equals(topic)) {
                        topicPresent.set(true);
                    }
                });
                assertTrue(topicPresent.get());
            }
        }

        for (Producer<?> producer : producerList) {
            producer.close();
        }

        for (String ns : nsList) {
            List<String> topics = admin.namespaces().getTopics(ns);
            for (String dest : topics) {
                admin.topics().delete(dest);
            }
            admin.namespaces().deleteNamespace(ns);
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testTlsDisabled() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";
        PulsarClient pulsarClient = null;

        conf.setAuthenticationEnabled(false);
        restartBroker();
        assertNull(brokerUrlTls);

        // Case 1: Access without TLS
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrl.toString()).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();
            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        // Case 2: Access with TLS
        try {
            pulsarClient = PulsarClient.builder().serviceUrl("https://" + brokerUrl.getAuthority()).enableTls(true)
                    .statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

            fail("TLS connection should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("ConnectException"));
        } finally {
            pulsarClient.close();
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testTlsEnabled() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";

        conf.setAuthenticationEnabled(false);
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setNumExecutorThreadPoolSize(5);
        restartBroker();

        // Case 1: Access without TLS
        PulsarClient pulsarClient = null;
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrl.toString()).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();
            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        // Case 2: Access with TLS (Allow insecure TLS connection)
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        // Case 3: Access with TLS (Disallow insecure TLS connection)
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(false).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

            fail("should fail");
        } catch (Exception e) {
            // The PKIX failure is reported by the JDK trust manager the TLS engine delegates to, so it always
            // appears in the cause chain. Which engine surfaces it, and therefore what the top-level message
            // says, depends on the configured TLS provider: the JDK engine says "General SSLEngine problem"
            // and the OpenSSL engine says "General OpenSslEngine problem". Assert on the chain, not the tip.
            assertThat(e).hasStackTraceContaining("unable to find valid certification path to requested target");
        } finally {
            pulsarClient.close();
        }

        // Case 4: Access with TLS (Use trusted certificates)
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(false).tlsTrustCertsFilePath(BROKER_CERT_FILE_PATH)
                    .statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        resetState();
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testTlsEnabledWithoutNonTlsServicePorts() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";

        conf.setAuthenticationEnabled(false);
        conf.setBrokerServicePort(Optional.empty());
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePort(Optional.empty());
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setNumExecutorThreadPoolSize(5);
        restartBroker();

        PulsarClient pulsarClient = null;

        // Access with TLS (Allow insecure TLS connection)
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }
        resetState();
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testTlsAuthAllowInsecure() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";
        Authentication auth;

        Set<String> providers = new HashSet<>();
        providers.add("org.apache.pulsar.broker.authentication.AuthenticationProviderTls");

        conf.setAuthenticationEnabled(true);
        conf.setAuthenticationProviders(providers);
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setTlsAllowInsecureConnection(true);
        conf.setNumExecutorThreadPoolSize(5);
        restartBroker();

        Map<String, String> authParams = new HashMap<>();
        authParams.put("tlsCertFile", getTlsFileForClient("admin.cert"));
        authParams.put("tlsKeyFile", getTlsFileForClient("admin.key-pk8"));

        PulsarClient pulsarClient = null;

        // Case 1: Access without client certificate
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Authentication required"));
        } finally {
            pulsarClient.close();
        }

        // Case 2: Access with client certificate
        try {
            auth = new AuthenticationTls();
            auth.configure(authParams);

            pulsarClient = PulsarClient.builder().authentication(auth).serviceUrl(brokerUrlTls.toString())
                    .enableTls(true).allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        resetState();
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testTlsAuthDisallowInsecure() throws Exception {
        final String topicName = "persistent://prop/my-ns/newTopic";
        final String subName = "newSub";
        Authentication auth;

        Set<String> providers = new HashSet<>();
        providers.add("org.apache.pulsar.broker.authentication.AuthenticationProviderTls");

        conf.setAuthenticationEnabled(true);
        conf.setAuthenticationProviders(providers);
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setTlsAllowInsecureConnection(false);
        conf.setNumExecutorThreadPoolSize(5);
        restartBroker();

        Map<String, String> authParams = new HashMap<>();
        authParams.put("tlsCertFile", getTlsFileForClient("admin.cert"));
        authParams.put("tlsKeyFile", getTlsFileForClient("admin.key-pk8"));

        PulsarClient pulsarClient = null;

        // Case 1: Access without client certificate
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();

            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Authentication required"));
        } finally {
            pulsarClient.close();
        }

        // Case 2: Access with client certificate
        try {
            auth = new AuthenticationTls();
            auth.configure(authParams);
            pulsarClient = PulsarClient.builder().authentication(auth).serviceUrl(brokerUrlTls.toString())
                    .enableTls(true).allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Authentication required"));
        } finally {
            pulsarClient.close();
        }

        resetState();
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testTlsAuthUseTrustCert() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";
        Authentication auth;

        Set<String> providers = new HashSet<>();
        providers.add("org.apache.pulsar.broker.authentication.AuthenticationProviderTls");

        conf.setAuthenticationEnabled(true);
        conf.setAuthenticationProviders(providers);
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setTlsAllowInsecureConnection(false);
        conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        conf.setNumExecutorThreadPoolSize(5);
        restartBroker();

        Map<String, String> authParams = new HashMap<>();
        authParams.put("tlsCertFile", getTlsFileForClient("admin.cert"));
        authParams.put("tlsKeyFile", getTlsFileForClient("admin.key-pk8"));

        PulsarClient pulsarClient = null;

        // Case 1: Access without client certificate
        try {
            pulsarClient = PulsarClient.builder().serviceUrl(brokerUrlTls.toString()).enableTls(true)
                    .allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Authentication required"));
        } finally {
            pulsarClient.close();
        }

        // Case 2: Access with client certificate
        try {
            auth = new AuthenticationTls();
            auth.configure(authParams);
            pulsarClient = PulsarClient.builder().authentication(auth).serviceUrl(brokerUrlTls.toString())
                    .enableTls(true).allowTlsInsecureConnection(true).statsInterval(0, TimeUnit.SECONDS)
                    .operationTimeout(1000, TimeUnit.MILLISECONDS).build();

            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                    .subscribe();
        } catch (Exception e) {
            fail("should not fail");
        } finally {
            pulsarClient.close();
        }

        resetState();
    }

    /**
     * Verifies: client side throttling.
     *
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testLookupThrottlingForClientByClient() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";

        PulsarServiceNameResolver resolver = new PulsarServiceNameResolver();
        resolver.updateServiceUrl(pulsar.getBrokerServiceUrl());
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setConcurrentLookupRequest(1);
        conf.setMaxLookupRequest(2);

        @Cleanup("shutdownNow")
        EventLoopGroup eventLoop = EventLoopUtil.newEventLoopGroup(20, false,
                new DefaultThreadFactory("test-pool", Thread.currentThread().isDaemon()));
        long reqId = 0xdeadbeef;
        // Using an AtomicReference in order to reset a new CountDownLatch
        AtomicReference<CountDownLatch> latchRef = new AtomicReference<>();
        latchRef.set(new CountDownLatch(1));
        try (ConnectionPool pool = new ConnectionPool(InstrumentProvider.NOOP, conf, eventLoop,
                () -> new ClientCnx(InstrumentProvider.NOOP, conf, eventLoop) {
            @Override
            protected void handleLookupResponse(CommandLookupTopicResponse lookupResult) {
                try {
                    latchRef.get().await();
                } catch (InterruptedException e) {
                    // ignore
                }
                super.handleLookupResponse(lookupResult);
            }

            @Override
            protected void handlePartitionResponse(CommandPartitionedTopicMetadataResponse lookupResult) {
                try {
                    latchRef.get().await();
                } catch (InterruptedException e) {
                    // ignore
                }
                super.handlePartitionResponse(lookupResult);
            }
        }, null)) {
            // for PMR
            // 2 lookup will succeed
            long reqId1 = reqId++;
            ByteBuf request1 = Commands.newPartitionMetadataRequest(topicName, reqId1, true);
            CompletableFuture<?> f1 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request1, reqId1));

            long reqId2 = reqId++;
            ByteBuf request2 = Commands.newPartitionMetadataRequest(topicName, reqId2, true);
            CompletableFuture<?> f2 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> {
                    CompletableFuture<?> future = clientCnx.newLookup(request2, reqId2);
                    // pending other responses in `ClientCnx` until now
                    latchRef.get().countDown();
                    return future;
                });

            f1.get();
            f2.get();

            // 3 lookup will fail
            latchRef.set(new CountDownLatch(1));
            long reqId3 = reqId++;
            ByteBuf request3 = Commands.newPartitionMetadataRequest(topicName, reqId3, true);
            f1 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request3, reqId3));

            long reqId4 = reqId++;
            ByteBuf request4 = Commands.newPartitionMetadataRequest(topicName, reqId4, true);
            f2 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request4, reqId4));

            long reqId5 = reqId++;
            ByteBuf request5 = Commands.newPartitionMetadataRequest(topicName, reqId5, true);
            CompletableFuture<?> f3 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> {
                    CompletableFuture<?> future = clientCnx.newLookup(request5, reqId5);
                    // pending other responses in `ClientCnx` until now
                    latchRef.get().countDown();
                    return future;
                    });

            f1.get();
            f2.get();
            try {
                f3.get();
                fail("At least one should fail");
            } catch (ExecutionException e) {
                Throwable rootCause = e;
                while (rootCause instanceof ExecutionException) {
                    rootCause = rootCause.getCause();
                }
                if (!(rootCause
                        instanceof org.apache.pulsar.client.api.PulsarClientException.TooManyRequestsException)) {
                    throw e;
                }
            }

            // for Lookup
            // 2 lookup will succeed
            latchRef.set(new CountDownLatch(1));
            long reqId6 = reqId++;
            ByteBuf request6 = Commands.newLookup(topicName, true, reqId6);
            f1 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request6, reqId6));

            long reqId7 = reqId++;
            ByteBuf request7 = Commands.newLookup(topicName, true, reqId7);
            f2 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> {
                    CompletableFuture<?> future = clientCnx.newLookup(request7, reqId7);
                    // pending other responses in `ClientCnx` until now
                    latchRef.get().countDown();
                    return future;
                });

            f1.get();
            f2.get();

            // 3 lookup will fail
            latchRef.set(new CountDownLatch(1));
            long reqId8 = reqId++;
            ByteBuf request8 = Commands.newLookup(topicName, true, reqId8);
            f1 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request8, reqId8));

            long reqId9 = reqId++;
            ByteBuf request9 = Commands.newLookup(topicName, true, reqId9);
            f2 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> clientCnx.newLookup(request9, reqId9));

            long reqId10 = reqId++;
            ByteBuf request10 = Commands.newLookup(topicName, true, reqId10);
            f3 = pool.getConnection(resolver.resolveHost())
                .thenCompose(clientCnx -> {
                    CompletableFuture<?> future = clientCnx.newLookup(request10, reqId10);
                    // pending other responses in `ClientCnx` until now
                    latchRef.get().countDown();
                    return future;
                });

            f1.get();
            f2.get();
            try {
                f3.get();
                fail("At least one should fail");
            } catch (ExecutionException e) {
                Throwable rootCause = e;
                while (rootCause instanceof ExecutionException) {
                    rootCause = rootCause.getCause();
                }
                if (!(rootCause
                        instanceof org.apache.pulsar.client.api.PulsarClientException.TooManyRequestsException)) {
                    throw e;
                }
            }
        }
    }

    @Test
    public void testTopicLoadingOnDisableNamespaceBundle() throws Exception {
        final String namespace = "prop/disableBundle";
        try {
            admin.namespaces().createNamespace(namespace);
        } catch (PulsarAdminException.ConflictException e) {
            // Ok.. (if test fails intermittently and namespace is already created)
        }
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);

        // own namespace bundle
        final String topicName = "persistent://" + namespace + "/my-topic";
        TopicName topic = TopicName.get(topicName);
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();

        // disable namespace-bundle
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(topic);
        pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, false).join();

        // try to create topic which should fail as bundle is disable
        CompletableFuture<Optional<Topic>> futureResult = pulsar.getBrokerService()
                .loadOrCreatePersistentTopic(new TopicLoadingContext(topic, true,
                new CompletableFuture<>(), mock(PulsarStats.class)));

        try {
            futureResult.get();
            fail("Topic creation should fail due to disable bundle");
        } catch (Exception e) {
            if (!(e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException)) {
                fail("Topic creation should fail with ServiceUnitNotReadyException");
            }

        }
    }

    @Test
    public void testTopicLoadMetricsWhenOwnershipCheckFails() throws Exception {
        String namespace = "prop/disabledBundleMetrics" + UUID.randomUUID().toString().replace("-", "");
        String topic = "persistent://" + namespace + "/topic";
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);

        TopicName topicName = TopicName.get(topic);
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(topicName);
        pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, false).join();

        try (JerseyClient httpClient = JerseyClientBuilder.createClient()) {
            double bundleUnloadingBefore = getTopicLoadFailureMetric(httpClient, "bundle_unloading");
            double ownershipCheckBefore = getTopicLoadFailureMetric(httpClient, "failed_check_ownership");

            CompletableFuture<Optional<Topic>> topicFuture = pulsar.getBrokerService().getTopic(topicName, true, null);
            try {
                topicFuture.get();
                fail("Topic creation should fail when the namespace bundle is disabled");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException);
            }

            Awaitility.await().untilAsserted(() -> {
                assertEquals(getTopicLoadFailureMetric(httpClient, "bundle_unloading"), bundleUnloadingBefore + 1);
                assertEquals(getTopicLoadFailureMetric(httpClient, "failed_check_ownership"), ownershipCheckBefore);
            });
        } finally {
            pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, true).join();
            admin.namespaces().deleteNamespace(namespace);
        }
    }

    private double getTopicLoadFailureMetric(JerseyClient httpClient, String reason) {
        String response = httpClient.target(pulsar.getWebServiceAddress()).path("/metrics/")
                .request().get(String.class);
        Multimap<String, PrometheusMetricsClient.Metric> metrics = PrometheusMetricsClient.parseMetrics(response);
        return metrics.get("topic_load_failed_total").stream()
                .filter(metric -> reason.equals(metric.tags.get("reason")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing topic load failure metric for " + reason)).value;
    }

    @Test
    public void testConcurrentLoadTopicExceedLimitShouldNotBeAutoCreated() throws Exception {
        boolean needDeleteTopic = false;
        final String namespace = "prop/concurrentLoad";
        try {
            // set up broker disable auto create and set concurrent load to 1 qps.
            cleanup();
            conf.setMaxConcurrentTopicLoadRequest(1);
            conf.setAllowAutoTopicCreation(false);
            setup();

            try {
                admin.namespaces().createNamespace(namespace);
            } catch (PulsarAdminException.ConflictException e) {
                // Ok.. (if test fails intermittently and namespace is already created)
            }

            // create 3 topic
            String topicName = "persistent://" + namespace + "/my-topic";

            for (int i = 0; i < 3; i++) {
                admin.topics().createNonPartitionedTopic(topicName + "_" + i);
            }

            needDeleteTopic = true;

            // try to load 10 topic
            ArrayList<CompletableFuture<Optional<Topic>>> loadFutures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                // try to create topic which should fail as bundle is disable
                CompletableFuture<Optional<Topic>> futureResult = pulsar.getBrokerService().loadOrCreatePersistentTopic(
                        new TopicLoadingContext(TopicName.get(topicName + "_" + i), false, new CompletableFuture<>(),
                                mock(PulsarStats.class)));
                loadFutures.add(futureResult);
            }

            CompletableFuture<?>[] o = (CompletableFuture<?>[]) Array.newInstance(CompletableFuture.class, 10);
            CompletableFuture<?>[] completableFutures = loadFutures.toArray(o);
            CompletableFuture.allOf(completableFutures).get();

            // check topic load CompletableFuture. only first three topic should be success.
            for (int i = 0; i < 10; i++) {
                CompletableFuture<Optional<Topic>> load = loadFutures.get(i);
                if (i < 3) {
                    Assert.assertTrue(load.isDone());
                    Assert.assertFalse(load.isCompletedExceptionally());
                } else {
                    // check topic should not be created if disable autoCreateTopic.
                    Assert.assertTrue(load.isDone());
                    Assert.assertTrue(load.get().isEmpty());
                }
            }
        } finally {
            if (needDeleteTopic) {
                String topicName = "persistent://" + namespace + "/my-topic";

                for (int i = 0; i < 3; i++) {
                    admin.topics().delete(topicName + "_" + i);
                }
            }
        }

        resetState();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCheckInactiveSubscriptionsShouldNotDeleteCompactionCursor() throws Exception {
        String namespace = "prop/test";

        // set up broker set compaction threshold.
        cleanup();
        conf.setBrokerServiceCompactionThresholdInBytes(8);
        setup();

        try {
            admin.namespaces().createNamespace(namespace);
        } catch (PulsarAdminException.ConflictException e) {
            // Ok.. (if test fails intermittently and namespace is already created)
        }

        // set enable subscription expiration.
        admin.namespaces().setSubscriptionExpirationTime(namespace, 1);

        String compactionInactiveTestTopic = "persistent://prop/test/testCompactionCursorShouldNotDelete";

        admin.topics().createNonPartitionedTopic(compactionInactiveTestTopic);

        CompletableFuture<Optional<Topic>> topicCf =
                pulsar.getBrokerService().getTopic(compactionInactiveTestTopic, true);

        Optional<Topic> topicOptional = topicCf.get();
        assertTrue(topicOptional.isPresent());

        PersistentTopic topic = (PersistentTopic) topicOptional.get();

        PersistentSubscription sub = (PersistentSubscription) topic.getSubscription(Compactor.COMPACTION_SUBSCRIPTION);
        assertNotNull(sub);

        topic.checkCompaction();

        Field currentCompaction = PersistentTopic.class.getDeclaredField("currentCompaction");
        currentCompaction.setAccessible(true);
        CompletableFuture<Long> compactionFuture = (CompletableFuture<Long>) currentCompaction.get(topic);

        compactionFuture.get();

        ManagedCursorImpl cursor = (ManagedCursorImpl) sub.getCursor();

        // make cursor last active time to very small to check if it will be deleted
        ManagedCursorTestUtil.setLastActive(cursor, 0);

        // replace origin object. so we can check if subscription is deleted.
        PersistentSubscription spySubscription = Mockito.spy(sub);
        topic.getSubscriptions().put(Compactor.COMPACTION_SUBSCRIPTION, spySubscription);

        // trigger inactive check.
        topic.checkInactiveSubscriptions();

        // Compaction subscription should not call delete method.
        Mockito.verify(spySubscription, Mockito.never()).delete();

        // check if the subscription exist.
        assertNotNull(topic.getSubscription(Compactor.COMPACTION_SUBSCRIPTION));

        resetState();
    }

    @Test
    public void testCleanUnloadedTopicFromCacheDoesNotRemoveNewTopicFuture() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/cleanUnloadedTopicFromCache-"
                + UUID.randomUUID();
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        Topic topic = brokerService.getTopicReference(topicName).orElseThrow();
        CompletableFuture<Optional<Topic>> originalTopicFuture = brokerService.getTopics().get(topicName);
        assertNotNull(originalTopicFuture);
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        BlockingCompletedFuture<Optional<Topic>> oldTopicFuture =
                new BlockingCompletedFuture<>(Optional.of(topic));
        brokerService.getTopics().put(topicName, oldTopicFuture);
        ((AbstractTopic) topic).isFenced = true;

        CompletableFuture<Optional<Topic>> newTopicFuture =
                CompletableFuture.completedFuture(Optional.of(mock(Topic.class)));
        List<TopicEventsListener.EventStage> unloadEvents = new ArrayList<>();
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name) && event == TopicEventsListener.TopicEvent.UNLOAD) {
                unloadEvents.add(stage);
            }
        };
        brokerService.addTopicEventListener(listener);
        try {
            Map<String, CompletableFuture<Optional<Topic>>> topicFutures = Map.of(topicName, oldTopicFuture);
            // The cleanup blocks on the old future, so it doesn't run on the common pool
            @Cleanup("shutdownNow")
            ExecutorService cleanupExecutor = Executors.newSingleThreadExecutor();
            CompletableFuture<Void> cleanupFuture = CompletableFuture.runAsync(
                    () -> brokerService.cleanUnloadedTopicFromCache(bundle, topicFutures), cleanupExecutor);
            assertTrue(oldTopicFuture.awaitIsDone(5, TimeUnit.SECONDS),
                    "cleanup should capture the old future before it is replaced");

            // Simulate a reload racing after the bundle cleanup has captured the old future.
            brokerService.getTopics().put(topicName, newTopicFuture);
            oldTopicFuture.allowIsDone();
            cleanupFuture.get(5, TimeUnit.SECONDS);

            assertTrue(brokerService.getTopics().get(topicName) == newTopicFuture,
                    "A stale bundle unload cleanup must not remove a newer topic future");
            assertTrue(unloadEvents.isEmpty(),
                    "A stale bundle unload cleanup must not dispatch unload events");
        } finally {
            oldTopicFuture.allowIsDone();
            brokerService.removeTopicEventListener(listener);
            brokerService.getTopics().put(topicName, originalTopicFuture);
            topic.close(false, true).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testUnloadBeforeDoesNotStartTopicReload() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/unloadBeforeDoesNotStartTopicReload-"
                + UUID.randomUUID();
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        Topic topic = brokerService.getTopicReference(topicName).orElseThrow();
        CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(topicName);
        assertNotNull(topicFuture);

        AtomicReference<CompletableFuture<Optional<Topic>>> futureAtUnloadBefore = new AtomicReference<>();
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name) && event == TopicEventsListener.TopicEvent.UNLOAD) {
                if (stage == TopicEventsListener.EventStage.BEFORE) {
                    futureAtUnloadBefore.set(brokerService.getTopic(TopicName.get(topicName), true, null));
                }
            }
        };
        brokerService.addTopicEventListener(listener);
        try {
            topic.close(true, true).get(5, TimeUnit.SECONDS);

            assertTrue(futureAtUnloadBefore.get() == topicFuture,
                    "UNLOAD BEFORE must return the existing topic future instead of starting a reload");
            assertNull(brokerService.getTopics().get(topicName),
                    "UNLOAD SUCCESS must observe the topic cache entry removed");
        } finally {
            brokerService.removeTopicEventListener(listener);
        }
    }

    @Test
    public void testRemoveTopicFromCacheIgnoresReentrantUnloadCallback() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/removeTopicFromCacheReentrant-"
                + UUID.randomUUID();
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        Topic topic = brokerService.getTopicReference(topicName).orElseThrow();

        List<TopicEventsListener.EventStage> unloadEvents = new ArrayList<>();
        AtomicReference<Throwable> reentrantCallbackError = new AtomicReference<>();
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name) && event == TopicEventsListener.TopicEvent.UNLOAD) {
                unloadEvents.add(stage);
                if (stage == TopicEventsListener.EventStage.BEFORE) {
                    try {
                        brokerService.removeTopicFromCache((AbstractTopic) topic).get(5, TimeUnit.SECONDS);
                    } catch (Throwable e) {
                        reentrantCallbackError.set(e);
                    }
                }
            }
        };
        brokerService.addTopicEventListener(listener);
        try {
            brokerService.removeTopicFromCache((AbstractTopic) topic).get(5, TimeUnit.SECONDS);

            assertNull(reentrantCallbackError.get(), "A reentrant cache cleanup should complete without error");
            assertEquals(unloadEvents, List.of(TopicEventsListener.EventStage.BEFORE,
                    TopicEventsListener.EventStage.SUCCESS));
        } finally {
            brokerService.removeTopicEventListener(listener);
            topic.close(false, true).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRemoveTopicFromCacheDoesNotRemoveSupersededTopicFuture() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/removeSupersededTopicFromCache-"
                + UUID.randomUUID();
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        Topic topic = brokerService.getTopicReference(topicName).orElseThrow();
        CompletableFuture<Optional<Topic>> oldTopicFuture = brokerService.getTopics().get(topicName);
        assertNotNull(oldTopicFuture);

        List<TopicEventsListener.EventStage> unloadEvents = new ArrayList<>();
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name) && event == TopicEventsListener.TopicEvent.UNLOAD) {
                unloadEvents.add(stage);
            }
        };
        brokerService.addTopicEventListener(listener);

        CompletableFuture<Optional<Topic>> newTopicFuture =
                CompletableFuture.completedFuture(Optional.of(topic));
        // Simulate the same topic being reloaded before the old topic close callback removes it.
        brokerService.getTopics().put(topicName, newTopicFuture);
        try {
            brokerService.removeTopicFromCache((AbstractTopic) topic).get(5, TimeUnit.SECONDS);

            assertTrue(brokerService.getTopics().get(topicName) == newTopicFuture,
                    "A stale topic close callback must not remove a newer topic future");
            assertTrue(unloadEvents.isEmpty(),
                    "A stale topic close callback must not dispatch unload events");
        } finally {
            brokerService.removeTopicEventListener(listener);
            brokerService.getTopics().put(topicName, oldTopicFuture);
            brokerService.removeTopicFromCache((AbstractTopic) topic).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCleanUnloadedTopicFromCacheRemovesInactiveBundleTopicFuture() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/cleanInactiveUnloadedTopicFromCache-"
                + UUID.randomUUID();
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        Topic topic = brokerService.getTopicReference(topicName).orElseThrow();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));

        pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, false).get(5, TimeUnit.SECONDS);
        ((AbstractTopic) topic).isFenced = true;
        try {
            brokerService.cleanUnloadedTopicFromCache(bundle, brokerService.getTopicFuturesInBundle(bundle));

            assertFalse(brokerService.getTopics().containsKey(topicName),
                    "Inactive bundle cleanup should remove the matching topic future");
        } finally {
            pulsar.getNamespaceService().getOwnershipCache().updateBundleState(bundle, true).get(5, TimeUnit.SECONDS);
            topic.close(false, true).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCheckInactiveSubscriptionWhenNoMessageToAck() throws Exception {
        String namespace = "prop/testInactiveSubscriptionWhenNoMessageToAck";

        try {
            admin.namespaces().createNamespace(namespace);
        } catch (PulsarAdminException.ConflictException e) {
            // Ok.. (if test fails intermittently and namespace is already created)
        }

        String topic = "persistent://" + namespace + "/my-topic";
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        producer.send("test".getBytes());
        producer.close();

        // create consumer to consume all messages
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        consumer.acknowledge(consumer.receive());

        Optional<Topic> topicOptional = pulsar.getBrokerService().getTopic(topic, true).get();
        assertTrue(topicOptional.isPresent());
        PersistentTopic persistentTopic = (PersistentTopic) topicOptional.get();

        // wait for 1s, but consumer is still connected all the time.
        // so subscription should not be deleted.
        Thread.sleep(1000);
        persistentTopic.checkInactiveSubscriptions(1000);
        // The check decides at once: a subscription it deletes is gone within milliseconds
        PersistentTopic finalPersistentTopic = persistentTopic;
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).until(() ->
                finalPersistentTopic.getSubscriptions().containsKey("sub1"));
        PersistentSubscription sub = persistentTopic.getSubscription("sub1");

        // shutdown pulsar ungracefully
        // disable the updateLastActive method to simulate the ungraceful shutdown
        ManagedCursorImpl cursor = (ManagedCursorImpl) sub.getCursor();
        ManagedCursorImpl spyCursor = Mockito.spy(cursor);
        doNothing().when(spyCursor).updateLastActive();
        Field cursorField = PersistentSubscription.class.getDeclaredField("cursor");
        cursorField.setAccessible(true);
        cursorField.set(sub, spyCursor);

        // restart pulsar
        consumer.close();
        restartBroker();

        admin.lookups().lookupTopic(topic);
        topicOptional = pulsar.getBrokerService().getTopic(topic, true).get();
        assertTrue(topicOptional.isPresent());
        persistentTopic = (PersistentTopic) topicOptional.get();
        persistentTopic.checkInactiveSubscriptions(1000);

        // check if subscription is still present
        PersistentTopic finalPersistentTopic1 = persistentTopic;
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).until(() ->
                finalPersistentTopic1.getSubscriptions().containsKey("sub1"));
        sub = persistentTopic.getSubscription("sub1");
        assertNotNull(sub);
    }


    /**
     * Verifies brokerService should not have deadlock and successfully remove topic from topicMap on topic-failure and
     * it should not introduce deadlock while performing it.
     *
     */
    @Test(timeOut = 3000)
    public void testTopicFailureShouldNotHaveDeadLock() {
        final String namespace = "prop/ns-abc";
        final String deadLockTestTopic = "persistent://" + namespace + "/deadLockTestTopic";

        // let this broker own this namespace bundle by creating a topic
        try {
            final String successfulTopic = "persistent://" + namespace + "/ownBundleTopic";
            Producer<byte[]> producer = pulsarClient.newProducer().topic(successfulTopic).create();
            producer.close();
        } catch (Exception e) {
            fail(e.getMessage());
        }

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        BrokerService service = spy(pulsar.getBrokerService());
        // create topic will fail to get managedLedgerConfig
        CompletableFuture<ManagedLedgerConfig> failedManagedLedgerConfig = new CompletableFuture<>();
        failedManagedLedgerConfig.completeExceptionally(new NullPointerException("failed to persistent policy"));
        doReturn(failedManagedLedgerConfig).when(service).getManagedLedgerConfig(any());

        CompletableFuture<Void> topicCreation = new CompletableFuture<Void>();

        // create topic async and wait on the future completion
        executor.submit(() -> {
            service.getOrCreateTopic(deadLockTestTopic).thenAccept(topic -> topicCreation.complete(null))
                    .exceptionally(e -> {
                topicCreation.completeExceptionally(e.getCause());
                return null;
            });
        });

        // future-result should be completed with exception
        try {
            topicCreation.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException | InterruptedException e) {
            fail("there is a dead-lock and it should have been prevented");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof NullPointerException);
        }
    }

    @Test
    public void testLedgerOpenFailureShouldNotHaveDeadLock() throws Exception {
        final String namespace = "prop/ns-abc";
        final String deadLockTestTopic = "persistent://" + namespace + "/deadLockTestTopic";

        // let this broker own this namespace bundle by creating a topic
        try {
            final String successfulTopic = "persistent://" + namespace + "/ownBundleTopic";
            Producer<byte[]> producer = pulsarClient.newProducer().topic(successfulTopic).create();
            producer.close();
        } catch (Exception e) {
            fail(e.getMessage());
        }

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        BrokerService service = spy(pulsar.getBrokerService());
        // create topic will fail to get managedLedgerConfig
        CompletableFuture<ManagedLedgerConfig> failedManagedLedgerConfig = new CompletableFuture<>();
        failedManagedLedgerConfig.complete(new ManagedLedgerConfig());
        doReturn(failedManagedLedgerConfig).when(service).getManagedLedgerConfig(any());

        CompletableFuture<Void> topicCreation = new CompletableFuture<Void>();
        // fail managed-ledger future
        Field ledgerField = ManagedLedgerFactoryImpl.class.getDeclaredField("ledgers");
        ledgerField.setAccessible(true);
        @SuppressWarnings("unchecked")
        ConcurrentHashMap<String, CompletableFuture<ManagedLedgerImpl>> ledgers =
                (ConcurrentHashMap<String, CompletableFuture<ManagedLedgerImpl>>) ledgerField
                .get(pulsar.getDefaultManagedLedgerFactory());
        CompletableFuture<ManagedLedgerImpl> future = new CompletableFuture<>();
        future.completeExceptionally(new ManagedLedgerException("ledger opening failed"));
        ledgers.put(namespace + "/persistent/deadLockTestTopic", future);

        // create topic async and wait on the future completion
        executor.submit(() -> {
            service.getOrCreateTopic(deadLockTestTopic).thenAccept(topic -> topicCreation.complete(null))
                    .exceptionally(e -> {
                topicCreation.completeExceptionally(e.getCause());
                return null;
            });
        });

        // future-result should be completed with exception
        try {
            topicCreation.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException | InterruptedException e) {
            fail("there is a dead-lock and it should have been prevented");
        } catch (ExecutionException e) {
            assertEquals(e.getCause().getClass(), PersistenceException.class);
        } finally {
            ledgers.clear();
        }
    }

    /**
     * It verifies that policiesCache() copies global-policy data into local-policy data and returns combined result.
     *
     * @throws Exception
     */
    @Test
    public void testCreateNamespacePolicy() throws Exception {
        final String namespace = "prop/testPolicy";
        final int totalBundle = 3;
        System.err.println("----------------");
        admin.namespaces().createNamespace(namespace, BundlesData.builder().numBundles(totalBundle).build());
        admin.topics().createNonPartitionedTopic(namespace + "/test");

        Optional<LocalPolicies> policy = pulsar.getPulsarResources().getLocalPolicies().getLocalPolicies(
                NamespaceName.get(namespace));
        assertTrue(policy.isPresent());
        assertEquals(policy.get().bundles.getNumBundles(), totalBundle);
    }

    /**
     * It verifies that unloading bundle gracefully closes managed-ledger before removing ownership to avoid bad-zk
     * version.
     *
     * @throws Exception
     */
    @Test
    public void testStuckTopicUnloading() throws Exception {
        final String namespace = "prop/ns-abc";
        final String topicName = "persistent://" + namespace + "/unoadTopic";
        final String topicMlName = namespace + "/persistent/unoadTopic";
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("my-subscriber-name")
                .subscribe();
        consumer.close();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topicName).sendTimeout(5,
                TimeUnit.SECONDS);

        @Cleanup
        Producer<byte[]> producer = producerBuilder.create();

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();

        ManagedLedgerFactory mlFactory = pulsar.getDefaultManagedLedgerFactory();
        assertNotNull(mlFactory.getManagedLedgers().get(topicMlName));

        org.apache.pulsar.broker.service.Producer prod =
                (org.apache.pulsar.broker.service.Producer) spy(topic.producers.values().toArray()[0]);
        topic.producers.clear();
        topic.producers.put(prod.getProducerName(), prod);
        CompletableFuture<Void> disconnectRequested = new CompletableFuture<>();
        CompletableFuture<Void> waitFuture = new CompletableFuture<>();
        doAnswer(invocation -> {
            disconnectRequested.complete(null);
            return waitFuture;
        }).when(prod).disconnect(any());
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        try {
            CompletableFuture<Void> unloadFuture =
                    pulsar.getNamespaceService().unloadNamespaceBundle(bundle, 2, TimeUnit.SECONDS);
            disconnectRequested.get(10, TimeUnit.SECONDS);
            topic.getCloseFuture().get(10, TimeUnit.SECONDS);
            unloadFuture.get(10, TimeUnit.SECONDS);

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertNull(mlFactory.getManagedLedgers().get(topicMlName));
                assertTrue(pulsar.getBrokerService()
                        .getTopicReference(topicName).isEmpty());
            });
        } finally {
            waitFuture.complete(null);
        }
    }

    @Test
    public void testMetricsProvider() throws Exception {
        PrometheusRawMetricsProvider rawMetricsProvider = stream -> stream.write("test_metrics{label1=\"xyz\"} 10 \n");
        getPulsar().addPrometheusRawMetricsProvider(rawMetricsProvider);
        try (CloseableHttpClient httpClient = HttpClientBuilder.create().build()) {
            final String metricsEndPoint = getPulsar().getWebServiceAddress() + "/metrics";
            HttpResponse response = httpClient.execute(new HttpGet(metricsEndPoint));
            assertEquals(response.getEntity().getContentType().getValue(),
                    PrometheusMetricsServlet.PROMETHEUS_CONTENT_TYPE_004);
            InputStream inputStream = response.getEntity().getContent();
            InputStreamReader isReader = new InputStreamReader(inputStream);
            BufferedReader reader = new BufferedReader(isReader);
            StringBuffer sb = new StringBuffer();
            String str;
            while ((str = reader.readLine()) != null) {
                sb.append(str);
            }
            Assert.assertTrue(sb.toString().contains("test_metrics"));
        }

        resetState();
    }

    @Test
    public void shouldNotPreventCreatingTopicWhenNonexistingTopicIsCached() throws Exception {
        // run multiple iterations to increase the chance of reproducing a race condition in the topic cache
        for (int i = 0; i < 100; i++) {
            final String topicName = "persistent://prop/ns-abc/topic-caching-test-topic" + i;
            CountDownLatch latch = new CountDownLatch(1);
            Thread getStatsThread = new Thread(() -> {
                try {
                    latch.countDown();
                    // create race condition with a short delay
                    // the bug might not reproduce in all environments, this works at least on i7-10750H CPU
                    Thread.sleep(1);
                    admin.topics().getStats(topicName);
                    fail("The topic should not exist yet.");
                } catch (PulsarAdminException.NotFoundException e) {
                    // expected exception
                } catch (PulsarAdminException | InterruptedException e) {
                    log.error().attr("thread", Thread.currentThread().getName())
                            .exception(e).log("Exception in thread");
                }
            }, "getStatsThread#" + i);
            getStatsThread.start();
            latch.await();
            @Cleanup
            Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
            assertNotNull(producer);
            getStatsThread.join();
        }
    }

    @Test
    public void testIsSystemTopic() {
        BrokerService brokerService = pulsar.getBrokerService();
        assertFalse(brokerService.isSystemTopic(TopicName.get("test")));
        assertFalse(brokerService.isSystemTopic(TopicName.get("public/default/test")));
        assertFalse(brokerService.isSystemTopic(TopicName.get("healthcheck")));
        assertFalse(brokerService.isSystemTopic(TopicName.get("public/default/healthcheck")));
        assertFalse(brokerService.isSystemTopic(TopicName.get("persistent://public/default/test")));
        assertFalse(brokerService.isSystemTopic(TopicName.get("non-persistent://public/default/test")));

        assertTrue(brokerService.isSystemTopic(TopicName.get("__change_events")));
        assertTrue(brokerService.isSystemTopic(TopicName.get("__change_events-partition-0")));
        assertTrue(brokerService.isSystemTopic(TopicName.get("__change_events-partition-1")));
        assertTrue(brokerService.isSystemTopic(TopicName.get("__transaction_buffer_snapshot")));
        assertTrue(brokerService.isSystemTopic(TopicName.get("__transaction_buffer_snapshot-partition-0")));
        assertTrue(brokerService.isSystemTopic(TopicName.get("__transaction_buffer_snapshot-partition-1")));
        assertTrue(brokerService.isSystemTopic(TopicName
                .get("topicxxx-partition-0-multiTopicsReader-f433329d68__transaction_pending_ack")));
        assertTrue(brokerService.isSystemTopic(
                TopicName.get("topicxxx-multiTopicsReader-f433329d68__transaction_pending_ack")));

        assertTrue(brokerService.isSystemTopic(TRANSACTION_COORDINATOR_ASSIGN));
        assertTrue(brokerService.isSystemTopic(TRANSACTION_COORDINATOR_LOG));
        NamespaceName heartbeatNamespace = NamespaceService
                .getHeartbeatNamespace(pulsar.getBrokerId(), pulsar.getConfig());
        assertTrue(brokerService.isSystemTopic("persistent://" + heartbeatNamespace.toString() + "/healthcheck"));
    }

    @Test
    public void testGetTopic() throws Exception {
        final String ns = "prop/ns-test";
        admin.namespaces().createNamespace(ns, 2);
        final String topicName = ns + "/topic-1";
        admin.topics().createNonPartitionedTopic(String.format("persistent://%s", topicName));
        Producer<String> producer1 = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        producer1.close();
        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName.toString(), false).get().get();
        persistentTopic.close().join();
        List<String> topics = new ArrayList<>(pulsar.getBrokerService().getTopics().keySet());
        topics.removeIf(item -> item.contains(SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME));
        Assert.assertEquals(topics.size(), 0);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName("sub-1")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
    }

    @Test
    public void testDynamicConfigurationsForceDeleteNamespaceAllowed() throws Exception {
        cleanup();
        conf.setForceDeleteNamespaceAllowed(false);
        setup();
        admin.brokers()
                .updateDynamicConfiguration("forceDeleteNamespaceAllowed", "true");
        Awaitility.await().untilAsserted(()->{
            assertTrue(conf.isForceDeleteNamespaceAllowed());
        });

        resetState();
    }

    @Test
    public void testDynamicConfigurationsForceDeleteTenantAllowed() throws Exception {
        cleanup();
        conf.setForceDeleteTenantAllowed(false);
        setup();
        admin.brokers()
                .updateDynamicConfiguration("forceDeleteTenantAllowed", "true");
        Awaitility.await().untilAsserted(()->{
            assertTrue(conf.isForceDeleteTenantAllowed());
        });

        resetState();
    }

    @Test
    public void testMetricsPersistentTopicLoadFails() throws Exception {
        final String namespace = "prop/" + UUID.randomUUID().toString().replaceAll("-", "");
        String topic = "persistent://" + namespace + "/topic1_" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace);
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().unload(topic);

        // Inject an error that makes the topic load fails.
        AtomicBoolean failMarker = new AtomicBoolean(true);
        mockZooKeeper.failConditional(KeeperException.Code.NODEEXISTS, (op, path) -> {
            if (failMarker.get() && op.equals(MockZooKeeper.Op.SET)
                    && path.endsWith(TopicName.get(topic).getPersistenceNamingEncoding())) {
                return true;
            }
            return false;
        });

        // Do test
        CompletableFuture<Producer<byte[]>> producer = pulsarClient.newProducer().topic(topic).createAsync();
        JerseyClient httpClient = JerseyClientBuilder.createClient();
        Awaitility.await().until(() -> {
            String response = httpClient.target(pulsar.getWebServiceAddress()).path("/metrics/")
                    .request().get(String.class);
            Multimap<String, PrometheusMetricsClient.Metric> metricMap = PrometheusMetricsClient.parseMetrics(response);
            if (!metricMap.containsKey("pulsar_topic_load_failed_count")) {
                return false;
            }
            double topicLoadFailedCount = 0;
            for (PrometheusMetricsClient.Metric metric : metricMap.get("pulsar_topic_load_failed_count")) {
                topicLoadFailedCount += metric.value;
            }
            return topicLoadFailedCount >= 1D;
        });

        // Remove the injection.
        failMarker.set(false);
        // cleanup.
        httpClient.close();
        producer.join().close();
        admin.topics().delete(topic);
        admin.namespaces().deleteNamespace(namespace);
    }

    @Test
    public void testMetricsNonPersistentTopicLoadFails() throws Exception {
        final String namespace = "prop/" + UUID.randomUUID().toString().replaceAll("-", "");
        String topic = "non-persistent://" + namespace + "/topic1_" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace);

        // Inject an error that makes the topic load fails.
        // Since we did not set a topic factory name, the "topicFactory" variable is null, inject a mocked
        // "topicFactory".
        Field fieldTopicFactory = BrokerService.class.getDeclaredField("topicFactory");
        fieldTopicFactory.setAccessible(true);
        TopicFactory originalTopicFactory = (TopicFactory) fieldTopicFactory.get(pulsar.getBrokerService());
        assertNull(originalTopicFactory);
        TopicFactory mockedTopicFactory = mock(TopicFactory.class);
        when(mockedTopicFactory.create(anyString(), any(), any(), any()))
                .thenThrow(new RuntimeException("mocked error"));
        fieldTopicFactory.set(pulsar.getBrokerService(), mockedTopicFactory);

        // Do test.
        CompletableFuture<Producer<byte[]>> producer = pulsarClient.newProducer().topic(topic).createAsync();
        JerseyClient httpClient = JerseyClientBuilder.createClient();
        Awaitility.await().until(() -> {
            String response = httpClient.target(pulsar.getWebServiceAddress()).path("/metrics/")
                    .request().get(String.class);
            Multimap<String, PrometheusMetricsClient.Metric> metricMap = PrometheusMetricsClient.parseMetrics(response);
            if (!metricMap.containsKey("pulsar_topic_load_failed_count")) {
                return false;
            }
            double topicLoadFailedCount = 0;
            for (PrometheusMetricsClient.Metric metric : metricMap.get("pulsar_topic_load_failed_count")) {
                topicLoadFailedCount += metric.value;
            }
            return topicLoadFailedCount >= 1D
                    && metricMap.get("topic_load_failed_total").stream()
                    .anyMatch(metric -> "others".equals(metric.tags.get("reason")) && metric.value >= 1D);
        });

        // Remove the injection.
        fieldTopicFactory.set(pulsar.getBrokerService(), null);

        // cleanup.
        httpClient.close();
        producer.join().close();
        admin.topics().delete(topic);
        admin.namespaces().deleteNamespace(namespace);
    }

    @Test
    public void testIsSystemTopicAllowAutoTopicCreationAsync() throws Exception {
        BrokerService brokerService = pulsar.getBrokerService();
        assertFalse(brokerService.isAllowAutoTopicCreationAsync(
                TOPIC).get());
        assertTrue(brokerService.isAllowAutoTopicCreationAsync(
                "persistent://pulsar/system/my-system-topic").get());
    }

    @Test
    public void testDuplicateAcknowledgement() throws Exception {
        final String ns = "prop/ns-test";

        admin.namespaces().createNamespace(ns, 2);
        final String topicName = "persistent://prop/ns-test/duplicated-acknowledgement-test";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();
        @Cleanup
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("sub-1")
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS)
                .subscriptionType(SubscriptionType.Shared)
                .isAckReceiptEnabled(true)
                .subscribe();
        producer.send("1".getBytes(StandardCharsets.UTF_8));
        Message<byte[]> message = consumer1.receive();
        consumer1.acknowledge(message);
        consumer1.acknowledge(message);
        assertEquals(admin.topics().getStats(topicName).getSubscriptions()
                .get("sub-1").getUnackedMessages(), 0);
    }

    @Test
    public void testBlockedConsumerOnUnackedMsgs() throws Exception {
        final String ns = "prop/ns-test";
        admin.namespaces().createNamespace(ns, 2);
        admin.namespaces().setMaxUnackedMessagesPerConsumer(ns, 1);

        final String topicName = "persistent://prop/ns-test/testBlockedConsumerOnUnackedMsgs";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("sub-test")
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS)
                .subscriptionType(SubscriptionType.Shared)
                .isAckReceiptEnabled(true)
                .receiverQueueSize(0)
                .subscribe();

        producer.send("1".getBytes(StandardCharsets.UTF_8));
        producer.send("2".getBytes(StandardCharsets.UTF_8));

        // 1. receive message
        Message<byte[]> message = consumer.receive();
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        SubscriptionStats subscriptionStats = admin.topics().getStats(topicName).getSubscriptions().get("sub-test");
        assertEquals(subscriptionStats.getUnackedMessages(), 1);
        assertTrue(subscriptionStats.getConsumers().get(0).isBlockedConsumerOnUnackedMsgs());

        // 2、ack this message
        consumer.acknowledge(message);
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);

        subscriptionStats = admin.topics().getStats(topicName).getSubscriptions().get("sub-test");
        assertEquals(subscriptionStats.getUnackedMessages(), 0);
        assertFalse(subscriptionStats.getConsumers().get(0).isBlockedConsumerOnUnackedMsgs());
    }

    @Test
    public void testUnsubscribeNonDurableSub() throws Exception {
        final String ns = "prop/ns-test";
        final String topic = ns + "/testUnsubscribeNonDurableSub";

        admin.namespaces().createNamespace(ns, 2);
        admin.topics().createPartitionedTopic(String.format("persistent://%s", topic), 1);

        pulsarClient.newProducer(Schema.STRING).topic(topic).create().close();
        @Cleanup
        Consumer<String> consumer = pulsarClient
                .newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionName("sub1")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        try {
            consumer.unsubscribe();
        } catch (Exception ex) {
            fail("Unsubscribe failed");
        }
    }


    @Test
    public void testOffloadConfShouldNotAppliedForSystemTopic() throws PulsarAdminException {
        final String driver = "aws-s3";
        final String region = "test-region";
        final String bucket = "test-bucket";
        final String role = "test-role";
        final String roleSessionName = "test-role-session-name";
        final String credentialId = "test-credential-id";
        final String credentialSecret = "test-credential-secret";
        final String endPoint = "test-endpoint";
        final Integer maxBlockSizeInBytes = 5;
        final Integer readBufferSizeInBytes = 2;
        final Long offloadThresholdInBytes = 10L;
        final Long offloadThresholdInSeconds = 1000L;
        final Long offloadDeletionLagInMillis = 5L;

        final OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(
                driver,
                region,
                bucket,
                endPoint,
                role,
                roleSessionName,
                credentialId,
                credentialSecret,
                maxBlockSizeInBytes,
                readBufferSizeInBytes,
                offloadThresholdInBytes,
                offloadThresholdInSeconds,
                offloadDeletionLagInMillis,
                OffloadedReadPriority.TIERED_STORAGE_FIRST
        );

        // The broker caches an offloader only if its policies equal the merged (applied) policies.
        final OffloadPoliciesImpl appliedOffloadPolicies = OffloadPoliciesImpl.mergeConfiguration(
                null, offloadPolicies, pulsar.getConfig().getProperties());

        var fakeOffloader = new LedgerOffloader() {
            @Override
            public String getOffloadDriverName() {
                return driver;
            }

            @Override
            public CompletableFuture<Void> offload(ReadHandle ledger, UUID uid, Map<String, String> extraMetadata) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uid,
                                                               Map<String, String> offloadDriverMetadata) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uid,
                                                           Map<String, String> offloadDriverMetadata) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public OffloadPolicies getOffloadPolicies() {
                return appliedOffloadPolicies;
            }

            @Override
            public void close() {
            }
        };

        final BrokerService brokerService = pulsar.getBrokerService();
        final String namespace = "prop/" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setOffloadPolicies(namespace, offloadPolicies);
        Awaitility.await().untilAsserted(() -> {
            OffloadPolicies policiesGot = admin.namespaces().getOffloadPolicies(namespace);
            assertNotNull(policiesGot);
        });

        // Inject the cache to avoid real load off-loader jar
        final Map<NamespaceName, LedgerOffloader> ledgerOffloaderMap = pulsar.getLedgerOffloaderMap();
        ledgerOffloaderMap.put(NamespaceName.get(namespace), fakeOffloader);

        // (1) test normal topic
        final String normalTopic = "persistent://" + namespace + "/" + UUID.randomUUID();
        var managedLedgerConfig = brokerService.getManagedLedgerConfig(TopicName.get(normalTopic)).join();

        Assert.assertEquals(managedLedgerConfig.getLedgerOffloader(), fakeOffloader);

        // (2) test system topic
        for (String eventTopicName : SystemTopicNames.EVENTS_TOPIC_NAMES) {
            boolean offloadPoliciesExists = false;
            try {
                OffloadPolicies policiesGot =
                        admin.namespaces().getOffloadPolicies(TopicName.get(eventTopicName).getNamespace());
                offloadPoliciesExists = policiesGot != null;
            } catch (PulsarAdminException.NotFoundException notFoundException) {
                offloadPoliciesExists = false;
            }
            var managedLedgerConfig2 = brokerService.getManagedLedgerConfig(TopicName.get(eventTopicName)).join();
            if (offloadPoliciesExists) {
                Assert.assertTrue(managedLedgerConfig2.getLedgerOffloader() instanceof NonAppendableLedgerOffloader);
            } else {
                Assert.assertEquals(managedLedgerConfig2.getLedgerOffloader(), NullLedgerOffloader.INSTANCE);
            }
        }
    }

    @Test
    public void testManagedLedgerCacheCopyEntriesDynamicUpdate() throws Exception {
        String setting = "managedLedgerCacheCopyEntries";
        var serviceConfiguration = pulsar.getConfiguration();
        boolean originalCopyEntries = serviceConfiguration.isManagedLedgerCacheCopyEntries();
        ManagedLedgerFactoryImpl factory = (ManagedLedgerFactoryImpl) pulsar.getDefaultManagedLedgerFactory();
        assertThat(pulsar.getBrokerService().isDynamicConfiguration(setting)).isTrue();
        assertThat(admin.brokers().getAllDynamicConfigurations()).doesNotContainKey(setting);
        try {
            for (boolean copyEntries : new boolean[]{!originalCopyEntries, originalCopyEntries, !originalCopyEntries}) {
                admin.brokers().updateDynamicConfiguration(setting, Boolean.toString(copyEntries));
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(serviceConfiguration.isManagedLedgerCacheCopyEntries()).isEqualTo(copyEntries);
                    assertThat(factory.getConfig().isCopyEntriesInCache()).isEqualTo(copyEntries);
                });
            }
        } finally {
            admin.brokers().deleteDynamicConfiguration(setting);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(serviceConfiguration.isManagedLedgerCacheCopyEntries()).isEqualTo(originalCopyEntries);
                assertThat(factory.getConfig().isCopyEntriesInCache()).isEqualTo(originalCopyEntries);
            });
        }
    }

    @Test
    public void testManagedLedgerRolloverTimesAboveDefaultMaximum() throws Exception {
        var config = pulsar.getConfiguration();
        int originalMin = config.getManagedLedgerMinLedgerRolloverTimeMinutes();
        int originalMax = config.getManagedLedgerMaxLedgerRolloverTimeMinutes();
        TopicName topic = TopicName.get(newTopicName());
        BrokerService broker = pulsar.getBrokerService();
        try {
            config.setManagedLedgerMinLedgerRolloverTimeMinutes(300);
            config.setManagedLedgerMaxLedgerRolloverTimeMinutes(600);
            ManagedLedgerConfig ledgerConfig = broker.getManagedLedgerConfig(topic).get(10, TimeUnit.SECONDS);
            assertThat(ledgerConfig.getMinimumRolloverTimeMs()).isEqualTo(TimeUnit.MINUTES.toMillis(300));
            assertThat(ledgerConfig.getMaximumRolloverTimeMs()).isEqualTo(TimeUnit.MINUTES.toMillis(600));
            pulsarClient.newProducer().topic(topic.toString()).create().close();

            config.setManagedLedgerMinLedgerRolloverTimeMinutes(601);
            assertThatThrownBy(() -> broker.getManagedLedgerConfig(topic).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ServiceUnitNotReadyException.class)
                    .hasMessageContaining("Minimum rollover time");
        } finally {
            config.setManagedLedgerMinLedgerRolloverTimeMinutes(originalMin);
            config.setManagedLedgerMaxLedgerRolloverTimeMinutes(originalMax);
        }
    }

    @Test
    public void testManagedLedgerReadEntriesCallbackInlineConfiguration() throws Exception {
        var serviceConfiguration = pulsar.getConfiguration();
        boolean originalInline = serviceConfiguration.isManagedLedgerReadEntriesCallbackInline();
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/read-callback-" + UUID.randomUUID());
        try {
            for (boolean inline : new boolean[]{true, false}) {
                serviceConfiguration.setManagedLedgerReadEntriesCallbackInline(inline);
                ManagedLedgerConfig ledgerConfig = pulsar.getBrokerService().getManagedLedgerConfig(topicName)
                        .get(10, TimeUnit.SECONDS);
                assertThat(ledgerConfig.isReadEntriesCallbackInline())
                        .as("broker read callback policy must reach the configuration used to open the ledger")
                        .isEqualTo(inline);
            }
        } finally {
            serviceConfiguration.setManagedLedgerReadEntriesCallbackInline(originalInline);
        }
    }

    @Test
    public void testManagedLedgerContinueCachingAddedEntriesConfiguration() throws Exception {
        var serviceConfiguration = pulsar.getConfiguration();
        Long originalContinueCaching =
                serviceConfiguration.getManagedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis();
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/continue-caching-" + UUID.randomUUID());
        try {
            serviceConfiguration.setManagedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(12345L);
            ManagedLedgerConfig ledgerConfig = pulsar.getBrokerService().getManagedLedgerConfig(topicName)
                    .get(10, TimeUnit.SECONDS);
            assertThat(ledgerConfig.getContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis())
                    .isEqualTo(12345L);

            // unset defaults to 2 * managedLedgerCacheEvictionTimeThresholdMillis
            serviceConfiguration.setManagedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(null);
            ledgerConfig = pulsar.getBrokerService().getManagedLedgerConfig(topicName).get(10, TimeUnit.SECONDS);
            assertThat(ledgerConfig.getContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis())
                    .isEqualTo(2 * serviceConfiguration.getManagedLedgerCacheEvictionTimeThresholdMillis());
        } finally {
            serviceConfiguration.setManagedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(
                    originalContinueCaching);
        }
    }

    @Test
    public void testManagedLedgerAddEntryHandoverMaxBatchItemsConfiguration() throws Exception {
        String setting = "managedLedgerAddEntryHandoverMaxBatchItems";
        var serviceConfiguration = pulsar.getConfiguration();
        int originalBatchSize = serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchItems();
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/add-entry-handover-" + UUID.randomUUID());
        BrokerService brokerService = pulsar.getBrokerService();
        assertThat(brokerService.isDynamicConfiguration(setting)).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "0")).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "256")).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "-1")).isFalse();
        assertThat(brokerService.validateDynamicConfiguration(setting, "abc")).isFalse();
        try {
            for (int batchSize : new int[]{0, 1, 256}) {
                serviceConfiguration.setManagedLedgerAddEntryHandoverMaxBatchItems(batchSize);
                ManagedLedgerConfig ledgerConfig = brokerService.getManagedLedgerConfig(topicName)
                        .get(10, TimeUnit.SECONDS);
                assertThat(ledgerConfig.getAddEntryHandoverMaxBatchItems()).isEqualTo(batchSize);
            }
        } finally {
            serviceConfiguration.setManagedLedgerAddEntryHandoverMaxBatchItems(originalBatchSize);
        }
    }

    @Test
    public void testEntryFilterNamesDynamicConfigRejectsUnknownFilter() throws Exception {
        String setting = "entryFilterNames";
        BrokerService brokerService = pulsar.getBrokerService();
        assertThat(brokerService.isDynamicConfiguration(setting)).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "")).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "nonexistent")).isFalse();
        assertThat(brokerService.validateDynamicConfiguration(setting, "nonexistent1,nonexistent2")).isFalse();
        assertThatThrownBy(() -> admin.brokers().updateDynamicConfiguration(setting, "nonexistent"))
                .isInstanceOf(PulsarAdminException.class);
        assertThat(pulsar.getConfiguration().getEntryFilterNames()).doesNotContain("nonexistent");

        @Cleanup
        MockEntryFilterProvider entryFilterProvider = new MockEntryFilterProvider(conf);
        entryFilterProvider.setMockEntryFilters(
                new EntryFilterDefinition("test1", null, EntryFilterTest.class.getName()),
                new EntryFilterDefinition("test2", null, EntryFilterTest.class.getName()));
        EntryFilterProvider originalProvider = brokerService.getEntryFilterProvider();
        FieldUtils.writeField(brokerService, "entryFilterProvider", entryFilterProvider, true);
        try {
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1")).isTrue();
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1,test2")).isTrue();
            // the broker configuration parser trims the names, so the validator has to accept them too
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1, test2")).isTrue();
            assertThat(brokerService.validateDynamicConfiguration(setting, " test1")).isTrue();
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1 ")).isTrue();
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1,nonexistent")).isFalse();
            assertThat(brokerService.validateDynamicConfiguration(setting, "test1, nonexistent")).isFalse();
            assertThat(brokerService.validateDynamicConfiguration(setting, "nonexistent")).isFalse();
        } finally {
            FieldUtils.writeField(brokerService, "entryFilterProvider", originalProvider, true);
        }
    }

    @Test
    public void testManagedLedgerAddEntryHandoverMaxBatchBytesSizeConfiguration() throws Exception {
        String setting = "managedLedgerAddEntryHandoverMaxBatchBytesSize";
        var serviceConfiguration = pulsar.getConfiguration();
        long originalBytesSize = serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchBytesSize();
        TopicName topicName = TopicName.get("persistent://prop/ns-abc/add-entry-handover-bytes-" + UUID.randomUUID());
        BrokerService brokerService = pulsar.getBrokerService();
        assertThat(brokerService.isDynamicConfiguration(setting)).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "0")).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "10737418240")).isTrue();
        assertThat(brokerService.validateDynamicConfiguration(setting, "-1")).isFalse();
        assertThat(brokerService.validateDynamicConfiguration(setting, "abc")).isFalse();
        try {
            for (long bytesSize : new long[]{0, 1024, 10L * 1024 * 1024 * 1024}) {
                serviceConfiguration.setManagedLedgerAddEntryHandoverMaxBatchBytesSize(bytesSize);
                ManagedLedgerConfig ledgerConfig = brokerService.getManagedLedgerConfig(topicName)
                        .get(10, TimeUnit.SECONDS);
                assertThat(ledgerConfig.getAddEntryHandoverMaxBatchBytesSize()).isEqualTo(bytesSize);
            }
        } finally {
            serviceConfiguration.setManagedLedgerAddEntryHandoverMaxBatchBytesSize(originalBytesSize);
        }
    }

    @Test
    public void testManagedLedgerAddEntryHandoverMaxBatchItemsDynamicUpdate() throws Exception {
        String setting = "managedLedgerAddEntryHandoverMaxBatchItems";
        String bytesSizeSetting = "managedLedgerAddEntryHandoverMaxBatchBytesSize";
        var serviceConfiguration = pulsar.getConfiguration();
        int originalBatchSize = serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchItems();
        long originalBytesSize = serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchBytesSize();
        String topicName = "persistent://prop/ns-abc/add-entry-handover-dynamic-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topicName).get().get();
        try {
            admin.brokers().updateDynamicConfiguration(setting, "16");
            admin.brokers().updateDynamicConfiguration(bytesSizeSetting, "65536");
            Awaitility.await().untilAsserted(() -> {
                assertThat(serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchItems()).isEqualTo(16);
                assertThat(topic.getManagedLedger().getConfig().getAddEntryHandoverMaxBatchItems()).isEqualTo(16);
                assertThat(serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchBytesSize()).isEqualTo(65536);
                assertThat(topic.getManagedLedger().getConfig().getAddEntryHandoverMaxBatchBytesSize())
                        .isEqualTo(65536);
            });
            assertThatThrownBy(() -> admin.brokers().updateDynamicConfiguration(setting, "-1"))
                    .isInstanceOf(PulsarAdminException.class);
            assertThatThrownBy(() -> admin.brokers().updateDynamicConfiguration(bytesSizeSetting, "-1"))
                    .isInstanceOf(PulsarAdminException.class);
        } finally {
            admin.brokers().deleteDynamicConfiguration(setting);
            admin.brokers().deleteDynamicConfiguration(bytesSizeSetting);
            Awaitility.await().untilAsserted(() -> {
                assertThat(serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchItems())
                        .isEqualTo(originalBatchSize);
                assertThat(serviceConfiguration.getManagedLedgerAddEntryHandoverMaxBatchBytesSize())
                        .isEqualTo(originalBytesSize);
            });
        }
    }

    @Test
    public void testTlsWithAuthParams() throws Exception {
        final String topicName = "persistent://prop/ns-abc/newTopic";
        final String subName = "newSub";
        Authentication auth;

        Set<String> providers = new HashSet<>();
        providers.add("org.apache.pulsar.broker.authentication.AuthenticationProviderTls");

        try {
            conf.setAuthenticationEnabled(true);
            conf.setAuthenticationProviders(providers);
            conf.setBrokerServicePortTls(Optional.of(0));
            conf.setWebServicePortTls(Optional.of(0));
            conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
            conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
            conf.setTlsAllowInsecureConnection(false);
            conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
            conf.setNumExecutorThreadPoolSize(5);
            restartBroker();

            String authParam = String.format("tlsCertFile:%s,tlsKeyFile:%s", getTlsFileForClient("admin.cert"),
                    getTlsFileForClient("admin.key-pk8"));
            String authClassName = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl(brokerUrlTls.toString());
            conf.setAuthParams(authParam);
            conf.setAuthPluginClassName(authClassName);
            conf.setTlsAllowInsecureConnection(true);

            try (PulsarClient pulsarClient = new ClientBuilderImpl(conf).build()) {
                @Cleanup
                Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                        .subscribe();
            } catch (Exception e) {
                fail("should not fail", e);
            }
        } finally {
            resetState();
        }
    }

    @Test
    public void testPulsarMetadataEventSyncProducerCreation() throws Exception {
        final String topicName = "persistent://prop/ns-abc/syncTopic";
        pulsar.getConfiguration().setMetadataSyncEventTopic(topicName);
        PulsarMetadataEventSynchronizer sync = new PulsarMetadataEventSynchronizer(pulsar, topicName);
        // set invalid client for retry
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder().serviceUrl("http://invalidhost:8080")
                .operationTimeout(1000, TimeUnit.MILLISECONDS).build();
        sync.client = client;
        sync.STATE_UPDATER.set(sync, State.Starting_Producer);
        sync.startProducer();
        assertNull(sync.getProducer());
        // update valid client which will set the producer
        sync.client = (PulsarClientImpl) pulsarClient;
        retryStrategically((test) -> sync.getProducer() != null, 1000, 10);
        assertNotNull(sync.getProducer());

        sync.closeAsync().get(10, TimeUnit.SECONDS);
        resetState();
    }

    @Test
    public void testGetTopicWhenTopicPoliciesFail() throws Exception {
        final var topicName = TopicName.get("prop/ns-abc/test-get-topic-when-topic-policies-fail");
        MockTopicPoliciesService.FAILED_TOPICS.add(topicName);
        @Cleanup final var producer = pulsarClient.newProducer().topic(topicName.toString()).create();
        assertFalse(MockTopicPoliciesService.FAILED_TOPICS.contains(topicName));
    }

    // beforePulsarStart() installs these getters before start(), while no broker thread can invoke the
    // PulsarService spy.
    private static class PolicyFailureTestServices {
        volatile SystemTopicBasedTopicPoliciesService policies;
        final ThreadLocal<PulsarResources> initializingResources = new ThreadLocal<>();
    }

    private PolicyFailureTestServices policyFailureTestServices;

    @DataProvider
    public Object[][] nonPersistentPolicyFailureTypes() {
        return new Object[][] {{TopicPoliciesService.GetType.LOCAL_ONLY},
                {TopicPoliciesService.GetType.GLOBAL_ONLY}};
    }

    @Test(dataProvider = "nonPersistentPolicyFailureTypes", timeOut = 60000)
    public void testNonPersistentPolicyLoadFailureClosesTopicAndAllowsRetry(TopicPoliciesService.GetType failureType)
            throws Exception {
        PolicyFailureTestServices overrides = new PolicyFailureTestServices();
        policyFailureTestServices = overrides;
        restartBroker(configuration -> {
            configuration.setSystemTopicEnabled(true);
            configuration.setTopicPoliciesServiceClassName(SystemTopicBasedTopicPoliciesService.class.getName());
        });
        String topic = "non-persistent://prop/ns-abc/policy-load-failure-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        SystemTopicBasedTopicPoliciesService policiesService =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        CompletableFuture<Optional<TopicPolicies>> failedRead = new CompletableFuture<>();
        try {
            BrokerService brokerService = pulsar.getBrokerService();
            admin.lookups().lookupTopic(topic);
            Topic initialTopic = brokerService.getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            admin.topicPolicies().setMaxProducers(topic, 1);
            Awaitility.await().untilAsserted(() -> assertThat(policiesService
                    .getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY)
                    .get(10, TimeUnit.SECONDS))
                    .hasValueSatisfying(policies -> assertThat(policies.getMaxProducerPerTopic()).isEqualTo(1)));
            initialTopic.close(false).get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertThat(brokerService.getTopics()).doesNotContainKey(topic));

            SystemTopicBasedTopicPoliciesService failingPoliciesService = spy(policiesService);
            // Fail the read after the real service has registered the listener for the new topic instance.
            AtomicBoolean readStarted = new AtomicBoolean();
            doAnswer(invocation -> {
                readStarted.set(true);
                return failedRead;
            }).when(failingPoliciesService).getTopicPoliciesAsync(topicName, failureType);
            overrides.policies = failingPoliciesService;

            CompletableFuture<Optional<Topic>> load = brokerService.getTopic(topic, true);
            Awaitility.await().untilTrue(readStarted);
            assertThat(policiesService.getListeners().get(topicName)).hasSize(1);
            TopicPolicyListener failedListener = policiesService.getListeners().get(topicName).get(0);
            RuntimeException failure = new RuntimeException("Injected topic policy read failure");
            failedRead.completeExceptionally(failure);
            assertThatThrownBy(() -> load.get(10, TimeUnit.SECONDS)).hasRootCause(failure);
            Awaitility.await().untilAsserted(() -> {
                assertThat(brokerService.getTopics()).doesNotContainKey(topic);
                assertThat(policiesService.getListeners()).doesNotContainKey(topicName);
            });

            overrides.policies = null;
            Topic recoveredTopic = brokerService.getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            assertThat(policiesService.getListeners().get(topicName)).hasSize(1).doesNotContain(failedListener);
            try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
                assertThatThrownBy(() -> pulsarClient.newProducer().topic(topic).createAsync()
                        .get(10, TimeUnit.SECONDS))
                        .hasRootCauseInstanceOf(PulsarClientException.ProducerBusyException.class);
            }
            recoveredTopic.close(false).get(10, TimeUnit.SECONDS);
            assertThat(policiesService.getListeners()).doesNotContainKey(topicName);
        } finally {
            failedRead.completeExceptionally(new RuntimeException("Test cleanup"));
            policyFailureTestServices = null;
            restartBroker(configuration -> {
                configuration.setSystemTopicEnabled(false);
                configuration.setTopicPoliciesServiceClassName(MockTopicPoliciesService.class.getName());
            });
        }
    }

    @DataProvider
    public Object[][] nonPersistentCleanupFailures() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "nonPersistentCleanupFailures", timeOut = 60000)
    public void testNonPersistentNamespacePolicyFailurePreservesOriginalException(boolean failCleanup)
            throws Exception {
        String originalTopicFactory = conf.getTopicFactoryClassName();
        PolicyFailureTestServices overrides = new PolicyFailureTestServices();
        policyFailureTestServices = overrides;
        restartBroker(configuration -> {
            configuration.setSystemTopicEnabled(true);
            configuration.setTopicPoliciesServiceClassName(SystemTopicBasedTopicPoliciesService.class.getName());
            configuration.setTopicFactoryClassName(BrokerTestInterceptor.TestTopicFactory.class.getName());
        });
        String topic = "non-persistent://prop/ns-abc/namespace-policy-load-failure-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        PulsarResources originalResources = pulsar.getPulsarResources();
        SystemTopicBasedTopicPoliciesService originalPoliciesService =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        RuntimeException initializationFailure = new RuntimeException("Injected namespace policy read failure");
        RuntimeException cleanupFailure = new RuntimeException("Injected topic cleanup failure");
        AtomicReference<NonPersistentTopic> failedTopic = new AtomicReference<>();
        try (TestLogAppender logAppender = TestLogAppender.create(BrokerService.class)) {
            admin.lookups().lookupTopic(topic);
            PulsarResources resources = spy(originalResources);
            NamespaceResources namespaceResources = spy(originalResources.getNamespaceResources());
            doReturn(namespaceResources).when(resources).getNamespaceResources();
            doReturn(CompletableFuture.failedFuture(initializationFailure))
                    .when(namespaceResources).getPoliciesAsync(topicName.getNamespaceObject());
            SystemTopicBasedTopicPoliciesService policiesService = spy(originalPoliciesService);
            overrides.policies = policiesService;
            BrokerTestInterceptor.INSTANCE.setNonPersistentTopicDecorator(created -> {
                NonPersistentTopic decorated = spy(created);
                doAnswer(invocation -> {
                    overrides.initializingResources.set(resources);
                    try {
                        return invocation.callRealMethod();
                    } finally {
                        overrides.initializingResources.remove();
                    }
                }).when(decorated).initialize();
                if (failCleanup) {
                    doAnswer(invocation -> {
                        CompletableFuture<Void> closed = (CompletableFuture<Void>) invocation.callRealMethod();
                        return closed.thenCompose(__ -> CompletableFuture.failedFuture(cleanupFailure));
                    }).when(decorated).close(true, true);
                }
                failedTopic.set(decorated);
                return decorated;
            });
            BrokerService brokerService = pulsar.getBrokerService();
            assertThatThrownBy(() -> brokerService.getTopic(topic, true).get(10, TimeUnit.SECONDS))
                    .hasRootCause(initializationFailure);
            assertThat(failedTopic.get()).isNotNull();
            Mockito.verify(policiesService, Mockito.never()).registerListenerAsync(Mockito.eq(topicName), any());
            Mockito.verify(policiesService).unregisterListener(Mockito.eq(topicName), any());
            Awaitility.await().untilAsserted(() -> {
                assertThat(brokerService.getTopics()).doesNotContainKey(topic);
                assertThat(policiesService.getListeners()).doesNotContainKey(topicName);
            });
            assertThat(logAppender.getEvents()).filteredOn(event -> event.getMessage().getFormattedMessage()
                    .contains("Failed to close partially initialized non-persistent topic"))
                    .hasSize(failCleanup ? 1 : 0);

            BrokerTestInterceptor.INSTANCE.reset();
            Topic recoveredTopic = brokerService.getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            assertThat(recoveredTopic).isNotSameAs(failedTopic.get());
            assertThat(policiesService.getListeners().get(topicName)).hasSize(1);
            try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
                producer.send(new byte[0]);
            }
            recoveredTopic.close(false).get(10, TimeUnit.SECONDS);
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
            policyFailureTestServices = null;
            restartBroker(configuration -> {
                configuration.setSystemTopicEnabled(false);
                configuration.setTopicPoliciesServiceClassName(MockTopicPoliciesService.class.getName());
                configuration.setTopicFactoryClassName(originalTopicFactory);
            });
        }
    }

    @Test(dataProvider = "nonPersistentCleanupFailures", timeOut = 60000)
    public void testFailedReplicationWaitsForTerminationBeforeRetry(boolean failTermination) throws Exception {
        String originalTopicFactory = conf.getTopicFactoryClassName();
        restartBroker(c -> c.setTopicFactoryClassName(BrokerTestInterceptor.TestTopicFactory.class.getName()));
        String topic = "non-persistent://prop/ns-abc/replication-start-failure-" + UUID.randomUUID();
        CompletableFuture<Void> terminating = new CompletableFuture<>();
        CompletableFuture<Boolean> terminationSettledAtClose = new CompletableFuture<>();
        CountDownLatch terminationStarted = new CountDownLatch(1);
        try {
            admin.lookups().lookupTopic(topic);
            NonPersistentReplicator existing = mock(NonPersistentReplicator.class);
            when(existing.terminate()).thenAnswer(invocation -> {
                terminationStarted.countDown();
                return terminating;
            });
            BrokerTestInterceptor.INSTANCE.setNonPersistentTopicDecorator(created -> {
                NonPersistentTopic decorated = spy(created);
                doAnswer(invocation -> {
                    // A is already replicating. The real startup for B will fail its cluster lookup.
                    decorated.getReplicators().put("cluster-a", existing);
                    decorated.getHierarchyTopicPolicies().getReplicationClusters()
                            .updateTopicValue(List.of("cluster-a", "missing-cluster-b"), false);
                    return invocation.callRealMethod();
                }).when(decorated).checkReplication();
                doAnswer(invocation -> {
                    terminationSettledAtClose.complete(terminating.isDone());
                    return invocation.callRealMethod();
                }).when(decorated).close(true, true);
                return decorated;
            });

            BrokerService broker = pulsar.getBrokerService();
            CompletableFuture<Optional<Topic>> load = broker.getTopic(topic, true);
            assertTrue(terminationStarted.await(10, TimeUnit.SECONDS));
            assertThat(load).isNotDone();
            assertThat(broker.getTopic(topic, true)).isSameAs(load);
            if (failTermination) {
                terminating.completeExceptionally(new IOException("Injected termination failure"));
            } else {
                terminating.complete(null);
            }
            assertThat(terminationSettledAtClose.get(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> load.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(MetadataStoreException.NotFoundException.class);
            Awaitility.await().untilAsserted(() -> assertThat(broker.getTopics()).doesNotContainKey(topic));
            BrokerTestInterceptor.INSTANCE.reset();
            Topic recovered = broker.getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            recovered.close(false).get(10, TimeUnit.SECONDS);
        } finally {
            terminating.complete(null);
            BrokerTestInterceptor.INSTANCE.reset();
            restartBroker(c -> c.setTopicFactoryClassName(originalTopicFactory));
        }
    }

    @Test
    public void testCleanUnloadedTopicFromCacheIsGenerationSafe() throws Exception {
        final String topicName = "persistent://prop/ns-abc/staleCleanupTest-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));

        // Generation 1: load the topic and capture its future the way a real unload snapshot would.
        Topic staleGenerationTopic = brokerService.getTopic(topicName, true).get().orElseThrow();
        CompletableFuture<Optional<Topic>> staleGenerationFuture =
                CompletableFuture.completedFuture(Optional.of(staleGenerationTopic));

        // Simulate re-acquisition: the topic is closed and reloaded, installing a *new* generation's future/topic
        // under the same name, while this broker still owns and serves the bundle.
        admin.topics().unload(topicName);
        Topic newGenerationTopic = brokerService.getTopic(topicName, true).get().orElseThrow();
        assertNotSame(newGenerationTopic, staleGenerationTopic);

        // A stale cleanup call for the old generation's unload arrives late. It must only ever act on the exact
        // future it captured at unload start, never on a newer generation's entry for the same topic name.
        brokerService.cleanUnloadedTopicFromCache(bundle, Map.of(topicName, staleGenerationFuture));

        assertTrue(brokerService.getTopicReference(topicName).isPresent(),
                "stale cleanup wrongly evicted the newer generation's topic from the cache");
    }

    @Test
    public void testCleanUnloadedTopicFromCacheIsGenerationSafeForBookkeeping() throws Exception {
        final String topicName = "persistent://prop/ns-abc/staleCleanupBookkeepingTest-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));

        // Generation 1: load the topic and capture its future the way a real unload snapshot would.
        Topic staleGenerationTopic = brokerService.getTopic(topicName, true).get().orElseThrow();
        CompletableFuture<Optional<Topic>> staleGenerationFuture =
                CompletableFuture.completedFuture(Optional.of(staleGenerationTopic));

        // Simulate re-acquisition: the topic is closed and reloaded, installing a *new* generation's future/topic
        // under the same name, while this broker still owns and serves the bundle.
        admin.topics().unload(topicName);
        brokerService.getTopic(topicName, true).get().orElseThrow();
        // addTopicToStatsMaps() runs asynchronously off the topic-load future, so wait for it to land.
        Awaitility.await().untilAsserted(() ->
                assertTrue(brokerService.getTopicStats(bundle).containsKey(topicName),
                        "the newer generation should be tracked in the per-bundle stats index after reload"));

        // A stale cleanup call for the old generation's unload arrives late. The topics-map removal is a
        // guarded no-op (proven by testCleanUnloadedTopicFromCacheIsGenerationSafe above), but the surrounding
        // bookkeeping around it must be gated on that same guard too, not run unconditionally.
        brokerService.cleanUnloadedTopicFromCache(bundle, Map.of(topicName, staleGenerationFuture));

        assertTrue(brokerService.getTopicStats(bundle).containsKey(topicName),
                "stale cleanup wrongly stripped the still-live newer generation's topic from the per-bundle "
                        + "stats index (multiLayerTopicsMap), even though the topics-map removal itself was "
                        + "correctly skipped");
    }

    @Test
    public void testCleanUnloadedTopicFromCacheRemovesMatchingSnapshot() throws Exception {
        final String topicName = "persistent://prop/ns-abc/staleCleanupMatchTest-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        Topic topic = brokerService.getTopic(topicName, true).get().orElseThrow();
        // A snapshot that matches exactly what is currently cached must still be cleaned up: this is the
        // legitimate backstop case (a topic whose close() failed to remove itself from the cache).
        Map<String, CompletableFuture<Optional<Topic>>> currentSnapshot = brokerService.getTopicFuturesInBundle(bundle);
        brokerService.cleanUnloadedTopicFromCache(bundle, currentSnapshot);

        assertFalse(brokerService.getTopicReference(topicName).isPresent(),
                "cleanup should still remove a topic future that matches what was captured");
    }

    @Test(dataProvider = "trueFalse")
    public void testInlineNonPersistentTopicStatsUpdate(boolean delayLookupUntilCreated) throws Exception {
        String name = "non-persistent://prop/ns-abc/inline-stats-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(topicName);
        BrokerService broker = spy(pulsar.getBrokerService());
        NonPersistentTopic topic = spy(new NonPersistentTopic(name, broker));
        // Finish the load inline so the stats update can run before getTopic returns.
        doReturn(topic).when(broker).newTopic(name, null, broker, NonPersistentTopic.class);
        doReturn(CompletableFuture.completedFuture(null)).when(broker).checkTopicNsOwnership(name);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()))
                .when(broker).fetchPartitionedTopicMetadataAsync(topicName, false);
        doReturn(CompletableFuture.completedFuture(null)).when(topic).initialize();
        doReturn(CompletableFuture.completedFuture(null)).when(topic).checkReplication();

        CompletableFuture<NamespaceBundle> lookup = new CompletableFuture<>();
        if (!delayLookupUntilCreated) {
            lookup.complete(bundle);
        }
        bundleLookupAnswers.put(topicName, invocation -> lookup);
        TopicEventsListener listener = (topicString, event, stage, error) -> {
            if (name.equals(topicString) && event == TopicEventsListener.TopicEvent.CREATE
                    && stage == TopicEventsListener.EventStage.SUCCESS) {
                // The creation future is already done, but the caller is still inside getTopic.
                lookup.complete(bundle);
            }
        };
        broker.addTopicEventListener(listener);
        try {
            assertThat(broker.getTopic(name, true).get(10, TimeUnit.SECONDS)).containsSame(topic);
            assertThat(broker.getAllTopicsFromNamespaceBundle(topicName.getNamespace(), bundle.toString()))
                    .contains(topic);
        } finally {
            broker.removeTopicEventListener(listener);
            bundleLookupAnswers.remove(topicName);
            topic.close(false).get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testDelayedTopicStatsUpdateAfterBundleSplit() throws Exception {
        final String namespace = "prop/delayedStats" + UUID.randomUUID().toString().replace("-", "");
        admin.namespaces().createNamespace(namespace, Sets.newHashSet("test"));
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);
        final String topicName = "persistent://" + namespace + "/topic";
        final TopicName parsedTopic = TopicName.get(topicName);
        final BrokerService brokerService = pulsar.getBrokerService();
        final NamespaceService namespaceService = pulsar.getNamespaceService();
        final CompletableFuture<NamespaceBundle> capturedLookup = new CompletableFuture<>();
        final CompletableFuture<NamespaceBundle> delayedLookup = new CompletableFuture<>();
        final AtomicBoolean intercepted = new AtomicBoolean();
        bundleLookupAnswers.put(parsedTopic, invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<NamespaceBundle> real =
                    (CompletableFuture<NamespaceBundle>) invocation.callRealMethod();
            if (isAddTopicToStatsMapsCall() && intercepted.compareAndSet(false, true)) {
                real.whenComplete((bundle, ex) -> {
                    if (ex != null) {
                        capturedLookup.completeExceptionally(ex);
                        delayedLookup.completeExceptionally(ex);
                    } else {
                        capturedLookup.complete(bundle);
                    }
                });
                return delayedLookup;
            }
            return real;
        });

        final AtomicReference<PersistentTopic> topicRef = new AtomicReference<>();
        try {
            try (Producer<byte[]> ignored = pulsarClient.newProducer().topic(topicName).create()) {
                // Producer creation triggers the broker-side topic load and the delayed stats update.
            }
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            topicRef.set(topic);
            NamespaceBundle parentBundle = capturedLookup.get(10, TimeUnit.SECONDS);
            assertThat(namespaceService.getBundle(parsedTopic)).isEqualTo(parentBundle);

            namespaceService.splitAndOwnBundle(parentBundle, false,
                    NamespaceBundleSplitAlgorithm.RANGE_EQUALLY_DIVIDE_ALGO, null)
                    .get(10, TimeUnit.SECONDS);
            NamespaceBundle childBundle = namespaceService.getBundle(parsedTopic);
            assertThat(childBundle).isNotEqualTo(parentBundle);

            delayedLookup.complete(parentBundle);

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(brokerService.getAllTopicsFromNamespaceBundle(
                        parentBundle.getNamespaceObject().toString(), parentBundle.toString())).isEmpty();
                assertThat(brokerService.getAllTopicsFromNamespaceBundle(
                        childBundle.getNamespaceObject().toString(), childBundle.toString()))
                        .containsExactly(topic);
            });

            topic.close().get(10, TimeUnit.SECONDS);
            assertThat(brokerService.getTopicReference(topicName)).isEmpty();
            assertThat(brokerService.getAllTopicsFromNamespaceBundle(
                    parentBundle.getNamespaceObject().toString(), parentBundle.toString())).isEmpty();
            assertThat(brokerService.getAllTopicsFromNamespaceBundle(
                    childBundle.getNamespaceObject().toString(), childBundle.toString())).isEmpty();
        } finally {
            PersistentTopic topic = topicRef.get();
            if (topic != null && brokerService.getTopicReference(topicName).isPresent()) {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            }
            bundleLookupAnswers.remove(parsedTopic);
        }
    }

    @Test
    public void testDelayedTopicStatsUpdateAfterTopicClose() throws Exception {
        final String namespace = "prop/delayedStatsClose" + UUID.randomUUID().toString().replace("-", "");
        admin.namespaces().createNamespace(namespace, Sets.newHashSet("test"));
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);
        final String topicName = "persistent://" + namespace + "/topic";
        final TopicName parsedTopic = TopicName.get(topicName);
        final BrokerService brokerService = pulsar.getBrokerService();
        final CompletableFuture<NamespaceBundle> capturedLookup = new CompletableFuture<>();
        final CompletableFuture<NamespaceBundle> delayedLookup = new CompletableFuture<>();
        final AtomicBoolean intercepted = new AtomicBoolean();
        bundleLookupAnswers.put(parsedTopic, invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<NamespaceBundle> real =
                    (CompletableFuture<NamespaceBundle>) invocation.callRealMethod();
            if (isAddTopicToStatsMapsCall() && intercepted.compareAndSet(false, true)) {
                real.whenComplete((bundle, ex) -> {
                    if (ex != null) {
                        capturedLookup.completeExceptionally(ex);
                    } else {
                        capturedLookup.complete(bundle);
                    }
                });
                return delayedLookup;
            }
            return real;
        });

        try {
            try (Producer<byte[]> ignored = pulsarClient.newProducer().topic(topicName).create()) {
                // Producer creation triggers the broker-side topic load and the delayed stats update.
            }
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            NamespaceBundle bundle = capturedLookup.get(10, TimeUnit.SECONDS);
            topic.close().get(10, TimeUnit.SECONDS);
            assertThat(brokerService.getTopicReference(topicName)).isEmpty();

            delayedLookup.complete(bundle);
            Awaitility.await().during(200, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(brokerService.getTopicReference(topicName)).isEmpty();
                assertThat(brokerService.getAllTopicsFromNamespaceBundle(
                        bundle.getNamespaceObject().toString(), bundle.toString())).isEmpty();
            });
        } finally {
            bundleLookupAnswers.remove(parsedTopic);
        }
    }

    private static boolean isAddTopicToStatsMapsCall() {
        for (StackTraceElement element : Thread.currentThread().getStackTrace()) {
            if (BrokerService.class.getName().equals(element.getClassName())
                    && "addTopicToStatsMaps".equals(element.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCleanUnloadedTopicFromCacheEvictsSynchronouslyEvenWhenForceCloseRaces() throws Exception {
        final String topicName = "persistent://prop/ns-abc/staleCleanupRaceTest-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        Topic topic = brokerService.getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        ManagedLedgerImpl oldLedger = (ManagedLedgerImpl) ((PersistentTopic) topic).getManagedLedger();

        Thread callerThread = Thread.currentThread();
        CountDownLatch raceStepObserved = new CountDownLatch(1);
        CountDownLatch releaseAsyncUnload = new CountDownLatch(1);
        AtomicBoolean asyncUnloadBeforeReached = new AtomicBoolean();
        AtomicBoolean callerUnloadBeforeObserved = new AtomicBoolean();
        AtomicBoolean closeDoneAtUnloadBefore = new AtomicBoolean();
        AtomicBoolean racingRemoveDoneAtUnloadBefore = new AtomicBoolean();
        AtomicBoolean raceObserved = new AtomicBoolean();
        AtomicReference<CompletableFuture<Optional<Topic>>> cachedAtForceCloseStart = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> forceCloseFuture = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> racingRemoveFuture = new AtomicReference<>();
        AtomicReference<Thread> racerThread = new AtomicReference<>();
        AtomicReference<Throwable> racerError = new AtomicReference<>();
        AtomicReference<Topic> reloadedTopic = new AtomicReference<>();

        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name)
                    && event == TopicEventsListener.TopicEvent.UNLOAD
                    && stage == TopicEventsListener.EventStage.BEFORE) {
                if (Thread.currentThread() != callerThread) {
                    asyncUnloadBeforeReached.set(true);
                    raceStepObserved.countDown();
                    try {
                        releaseAsyncUnload.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                } else {
                    callerUnloadBeforeObserved.set(true);
                    CompletableFuture<Void> closeFuture = forceCloseFuture.get();
                    closeDoneAtUnloadBefore.set(closeFuture != null && closeFuture.isDone());
                    CompletableFuture<Void> removeFuture = racingRemoveFuture.get();
                    racingRemoveDoneAtUnloadBefore.set(removeFuture != null && removeFuture.isDone());
                }
            }
        };
        Topic topicSpy = spy(topic);
        CompletableFuture<Optional<Topic>> spyFuture = CompletableFuture.completedFuture(Optional.of(topicSpy));
        // Point the topic's createFuture and the cache at the same future so force-close races with cleanup.
        ((AbstractTopic) topicSpy).setCreateFuture(spyFuture);
        brokerService.getTopics().put(topicName, spyFuture);
        doAnswer(invocation -> {
            cachedAtForceCloseStart.set(brokerService.getTopics().get(topicName));
            CompletableFuture<Void> closeFuture = (CompletableFuture<Void>) invocation.callRealMethod();
            forceCloseFuture.set(closeFuture);
            Thread racer = new Thread(() -> {
                try {
                    racingRemoveFuture.set(brokerService.removeTopicFromCache((AbstractTopic) topicSpy));
                } catch (Throwable e) {
                    racerError.set(e);
                } finally {
                    raceStepObserved.countDown();
                }
            }, "test-force-close-remove-racer");
            racerThread.set(racer);
            racer.start();
            try {
                raceObserved.set(raceStepObserved.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                racerError.compareAndSet(null, e);
            }
            return closeFuture;
        }).when(topicSpy).close(true, true);

        brokerService.addTopicEventListener(listener);
        try {
            Map<String, CompletableFuture<Optional<Topic>>> currentSnapshot = Map.of(topicName, spyFuture);
            brokerService.cleanUnloadedTopicFromCache(bundle, currentSnapshot);

            assertThat(racerError.get())
                    .as("concurrent removeTopicFromCache race setup should not fail")
                    .isNull();
            assertThat(cachedAtForceCloseStart.get())
                    .as("topic must remain cached until force-close starts so concurrent loads cannot reuse its ledger")
                    .isSameAs(spyFuture);
            assertThat(raceObserved.get())
                    .as("expected concurrent removeTopicFromCache attempt to run before force-close returned")
                    .isTrue();
            assertThat(asyncUnloadBeforeReached.get())
                    .as("async removal callback must not hijack UNLOAD BEFORE from cleanUnloadedTopicFromCache")
                    .isFalse();
            assertThat(callerUnloadBeforeObserved.get())
                    .as("cleanUnloadedTopicFromCache must emit UNLOAD BEFORE on the claiming thread")
                    .isTrue();
            assertThat(closeDoneAtUnloadBefore.get())
                    .as("force-close future must not complete before cache eviction")
                    .isFalse();
            assertThat(racingRemoveDoneAtUnloadBefore.get())
                    .as("joined removeTopicFromCache future must not complete before cache eviction")
                    .isFalse();
            assertThat(brokerService.getTopicReference(topicName))
                    .as("cleanUnloadedTopicFromCache must evict the matching topic future before returning")
                    .isEmpty();
            verify(topicSpy).close(true, true);
            assertThat(oldLedger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed);
            assertThat(racingRemoveFuture.get())
                    .as("joined removeTopicFromCache future must succeed after cache eviction")
                    .succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(forceCloseFuture.get())
                    .as("force-close future must succeed after cache eviction")
                    .succeedsWithin(5, TimeUnit.SECONDS);
            Topic reloaded = brokerService.getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
            reloadedTopic.set(reloaded);
            assertThat(((PersistentTopic) reloaded).getManagedLedger())
                    .as("reloaded topic must open a fresh ManagedLedger rather than reusing the closing ledger")
                    .isNotSameAs(oldLedger);
        } finally {
            releaseAsyncUnload.countDown();
            Thread racer = racerThread.get();
            if (racer != null) {
                racer.join(5_000);
            }
            brokerService.removeTopicEventListener(listener);
            brokerService.getTopics().remove(topicName, spyFuture);
            Topic reloaded = reloadedTopic.get();
            if (reloaded != null) {
                reloaded.close(true, true).get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void testCleanFencedTopicsFromCacheCompletesForceCloseFutureAfterEviction() throws Exception {
        final String topicName = "persistent://prop/ns-abc/transfer-close-order-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        PersistentTopic topic =
                (PersistentTopic) brokerService.getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(topicName);
        Map<String, CompletableFuture<Optional<Topic>>> snapshot = Map.of(topicName, topicFuture);

        // Leave the topic half-closed (ledger closed, still cached as transferring) so force-close disposes inline.
        topic.close(false, false).get(10, TimeUnit.SECONDS);
        assertThat(topic.isTransferring()).isTrue();
        assertThat(brokerService.getTopics().get(topicName)).isSameAs(topicFuture);

        AtomicBoolean unloadBeforeObserved = new AtomicBoolean();
        AtomicBoolean closeFutureDoneAtUnloadBefore = new AtomicBoolean();
        AtomicBoolean cachedAtUnloadBefore = new AtomicBoolean();
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name)
                    && event == TopicEventsListener.TopicEvent.UNLOAD
                    && stage == TopicEventsListener.EventStage.BEFORE) {
                unloadBeforeObserved.set(true);
                closeFutureDoneAtUnloadBefore.set(topic.getCloseFuture().isDone());
                cachedAtUnloadBefore.set(brokerService.getTopics().get(topicName) == topicFuture);
            }
        };
        brokerService.addTopicEventListener(listener);
        try {
            brokerService.cleanFencedTopicsFromCache(bundle, snapshot);

            assertThat(unloadBeforeObserved.get())
                    .as("UNLOAD BEFORE must be emitted during cache eviction")
                    .isTrue();
            assertThat(cachedAtUnloadBefore.get())
                    .as("topic future must still be cached at UNLOAD BEFORE")
                    .isTrue();
            assertThat(closeFutureDoneAtUnloadBefore.get())
                    .as("force-close future must not complete before cache eviction")
                    .isFalse();
            assertThat(brokerService.getTopics().get(topicName))
                    .as("topic future must be removed from cache before cleanFencedTopicsFromCache returns")
                    .isNull();
            assertThat(topic.getCloseFuture())
                    .as("force-close future must complete cleanly after cache eviction")
                    .succeedsWithin(5, TimeUnit.SECONDS);
        } finally {
            brokerService.removeTopicEventListener(listener);
            brokerService.getTopics().remove(topicName, topicFuture);
            topic.close(true, true).get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRemoveTopicFromCacheJoinsInProgressRemovalWithoutBundleLookup() throws Exception {
        final String topicName = "persistent://prop/ns-abc/join-without-bundle-lookup-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        BrokerService brokerService = pulsar.getBrokerService();
        PersistentTopic topic =
                (PersistentTopic) brokerService.getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(topicName);

        CountDownLatch unloadBeforeEntered = new CountDownLatch(1);
        CountDownLatch releaseUnloadBefore = new CountDownLatch(1);
        TopicEventsListener listener = (name, event, stage, t) -> {
            if (topicName.equals(name)
                    && event == TopicEventsListener.TopicEvent.UNLOAD
                    && stage == TopicEventsListener.EventStage.BEFORE) {
                unloadBeforeEntered.countDown();
                try {
                    releaseUnloadBefore.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        brokerService.addTopicEventListener(listener);
        CompletableFuture<Void> ownerRemoval = null;
        try {
            ownerRemoval = CompletableFuture.runAsync(() ->
                    brokerService.removeTopicFromCache(topic).join());
            assertThat(unloadBeforeEntered.await(5, TimeUnit.SECONDS))
                    .as("owner removal must reach UNLOAD BEFORE")
                    .isTrue();

            // A topic whose name would fail bundle lookup still joins the in-progress removal directly.
            AbstractTopic unresolvableTopic = mock(AbstractTopic.class);
            doReturn(topicFuture).when(unresolvableTopic).getCreateFuture();
            doReturn("persistent://missing-tenant-" + UUID.randomUUID() + "/missing-ns/topic")
                    .when(unresolvableTopic).getName();

            CompletableFuture<Void> cancelledJoiner = brokerService.removeTopicFromCache(unresolvableTopic);
            CompletableFuture<Void> activeJoiner = brokerService.removeTopicFromCache(unresolvableTopic);
            assertThat(cancelledJoiner.isDone())
                    .as("joined removal future must wait for in-progress eviction")
                    .isFalse();
            assertThat(activeJoiner.isDone())
                    .as("joined removal future must wait for in-progress eviction")
                    .isFalse();

            // Cancelling one caller's copy must not cancel or fail the shared in-progress removal.
            assertThat(cancelledJoiner.cancel(false)).isTrue();
            assertThat(activeJoiner.isDone()).isFalse();

            releaseUnloadBefore.countDown();
            assertThat(ownerRemoval).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(activeJoiner)
                    .as("uncancelled joiner must complete cleanly after cache eviction")
                    .succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(brokerService.getTopics().get(topicName)).isNull();
        } finally {
            releaseUnloadBefore.countDown();
            brokerService.removeTopicEventListener(listener);
            if (ownerRemoval != null) {
                ownerRemoval.join();
            }
            brokerService.getTopics().remove(topicName, topicFuture);
            topic.close(true, true).get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testBundleUnloadRemovesTopicWhoseCloseFailed() throws Exception {
        final String namespace = "prop/failedCloseUnload" + UUID.randomUUID().toString().replace("-", "");
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("test"), false);
        final String topicName = "persistent://" + namespace + "/topic";
        final BrokerService brokerService = pulsar.getBrokerService();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
        CompletableFuture<Optional<Topic>> topicFuture = brokerService.getTopics().get(topicName);
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));

        // A producer whose disconnect fails makes the topic close fail, which unfences the topic again.
        org.apache.pulsar.broker.service.Producer failingProducer =
                mock(org.apache.pulsar.broker.service.Producer.class);
        CompletableFuture<Void> disconnectFailure =
                CompletableFuture.failedFuture(new RuntimeException("injected disconnect failure"));
        doReturn(disconnectFailure).when(failingProducer).disconnect();
        doReturn(disconnectFailure).when(failingProducer).disconnect(any());
        topic.getProducers().put("failing-producer", failingProducer);
        try {
            // Wait for the clients to disconnect, so that the failed disconnect fails the topic close.
            pulsar.getNamespaceService().unloadNamespaceBundle(bundle, 5, TimeUnit.SECONDS, false)
                    .get(10, TimeUnit.SECONDS);

            assertNull(pulsar.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle),
                    "the bundle ownership should have been released despite the failed topic close");
            assertThat(brokerService.getTopics().get(topicName))
                    .as("a topic whose close failed must not stay cached after its bundle was unloaded")
                    .isNull();
            // Disconnected once by the failed close, and once more by the close that does not wait for it.
            verify(failingProducer, times(2)).disconnect(any());
            Awaitility.await().untilAsserted(() ->
                    assertThat(((ManagedLedgerImpl) topic.getManagedLedger()).getState())
                            .as("a topic whose close failed must be closed when its bundle is unloaded")
                            .isEqualTo(ManagedLedgerImpl.State.Closed));
        } finally {
            topic.getProducers().remove("failing-producer");
            topic.close(true, true).get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCleanFencedTopicsFromCacheDisconnectsHalfClosedTopic() throws Exception {
        String name = "persistent://prop/ns-abc/transfer-" + UUID.randomUUID();
        BrokerService broker = pulsar.getBrokerService();
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(name).create()) {
            NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(name));
            Topic topic = broker.getTopicReference(name).orElseThrow();
            var snapshot = broker.getTopicFuturesInBundle(bundle);
            CompletableFuture<Optional<Topic>> loading = new CompletableFuture<>();
            snapshot.put(name + "-loading", loading);
            var unload = broker.unloadServiceUnit(bundle, false, true, 10, TimeUnit.SECONDS, snapshot);
            loading.completeExceptionally(new BrokerServiceException.PersistenceException("Failed to load"));
            expectThrows(ExecutionException.class, () -> unload.get(10, TimeUnit.SECONDS));
            assertTrue(topic.isTransferring());
            assertThat(topic.getProducers()).containsKey(producer.getProducerName());

            broker.cleanFencedTopicsFromCache(bundle, snapshot);

            Awaitility.await().until(() -> topic.getProducers().isEmpty());
            producer.send(new byte[1]);
        }
    }

    @Test
    public void testCleanFencedTopicsFromCacheRetriesFailedTransferClose() throws Exception {
        String name = "persistent://prop/ns-abc/failed-transfer-" + UUID.randomUUID();
        BrokerService broker = pulsar.getBrokerService();
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(name).create()) {
            NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(name));
            PersistentTopic topic = (PersistentTopic) broker.getTopicReference(name).orElseThrow();
            var snapshot = broker.getTopicFuturesInBundle(bundle);
            PersistentSubscription sub = mock(PersistentSubscription.class);
            doReturn(CompletableFuture.failedFuture(new RuntimeException("Failed to close subscription")))
                    .when(sub).close(false, Optional.empty());
            doReturn(CompletableFuture.completedFuture(null)).when(sub).disconnect(any());
            topic.getSubscriptions().put("failing-sub", sub);
            var unload = broker.unloadServiceUnit(bundle, false, true, 10, TimeUnit.SECONDS, snapshot);
            expectThrows(ExecutionException.class, () -> unload.get(10, TimeUnit.SECONDS));
            assertFalse(topic.isFenced());
            assertTrue(topic.isTransferring());

            broker.cleanFencedTopicsFromCache(bundle, snapshot);

            assertThat(broker.getTopics().get(name)).isNotSameAs(snapshot.get(name));
            producer.send(new byte[1]);
            assertNotSame(broker.getTopicReference(name).orElseThrow(), topic);
        }
    }

    @Test
    public void testCleanFencedTopicsFromCacheKeepsTopicWhoseCloseFailed() throws Exception {
        final String unfencedTopicName = "persistent://prop/ns-abc/cleanFencedKeepsUnfenced-" + UUID.randomUUID();
        final String fencedTopicName = "persistent://prop/ns-abc/cleanFencedRemovesFenced-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(unfencedTopicName);
        admin.topics().createNonPartitionedTopic(fencedTopicName);
        final BrokerService brokerService = pulsar.getBrokerService();
        PersistentTopic unfencedTopic =
                (PersistentTopic) brokerService.getTopic(unfencedTopicName, true).get().orElseThrow();
        PersistentTopic fencedTopic =
                (PersistentTopic) brokerService.getTopic(fencedTopicName, true).get().orElseThrow();
        CompletableFuture<Optional<Topic>> unfencedTopicFuture = brokerService.getTopics().get(unfencedTopicName);
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(unfencedTopicName));
        assertEquals(pulsar.getNamespaceService().getBundle(TopicName.get(fencedTopicName)), bundle);
        // A topic whose close failed is unfenced again, while a topic still being closed stays fenced.
        ((AbstractTopic) fencedTopic).isFenced = true;
        try {
            brokerService.cleanFencedTopicsFromCache(bundle, Map.of(
                    unfencedTopicName, unfencedTopicFuture,
                    fencedTopicName, brokerService.getTopics().get(fencedTopicName)));

            assertThat(brokerService.getTopics().get(unfencedTopicName))
                    .as("a topic whose close failed must stay cached while its bundle stays owned")
                    .isSameAs(unfencedTopicFuture);
            assertFalse(unfencedTopic.isFenced(), "a topic whose close failed must not be closed again");
            assertThat(((ManagedLedgerImpl) unfencedTopic.getManagedLedger()).getState())
                    .isNotEqualTo(ManagedLedgerImpl.State.Closed);
            assertThat(brokerService.getTopics().get(fencedTopicName))
                    .as("a topic still being closed is removed from the cache")
                    .isNull();
        } finally {
            unfencedTopic.close(true, true).get(10, TimeUnit.SECONDS);
            ((AbstractTopic) fencedTopic).isFenced = false;
            fencedTopic.close(true, true).get(10, TimeUnit.SECONDS);
        }
    }

    private static class BlockingCompletedFuture<T> extends CompletableFuture<T> {
        private final CountDownLatch isDoneEntered = new CountDownLatch(1);
        private final CountDownLatch allowIsDone = new CountDownLatch(1);

        BlockingCompletedFuture(T value) {
            complete(value);
        }

        @Override
        public boolean isDone() {
            isDoneEntered.countDown();
            try {
                if (!allowIsDone.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("Timed out waiting to resume topic-cache cleanup");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting to resume topic-cache cleanup", e);
            }
            return super.isDone();
        }

        boolean awaitIsDone(long timeout, TimeUnit unit) throws InterruptedException {
            return isDoneEntered.await(timeout, unit);
        }

        void allowIsDone() {
            allowIsDone.countDown();
        }
    }

    static class MockTopicPoliciesService extends TopicPoliciesService.TopicPoliciesServiceDisabled {

        static final Set<TopicName> FAILED_TOPICS = ConcurrentHashMap.newKeySet();

        @Override
        public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
            if (FAILED_TOPICS.contains(topicName)) {
                // Only fail once
                FAILED_TOPICS.remove(topicName);
                return CompletableFuture.failedFuture(new RuntimeException("injected failure for " + topicName));
            }
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }
}
