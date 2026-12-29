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

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgsRecordingInvocations;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.matches;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.local.LocalIoHandler;
import io.netty.util.ReferenceCountUtil;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.ClusterResources.ClusterPoliciesResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentStickyKeyDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.GeoPersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentDispatcherSingleActiveConsumer;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.PulsarCompactorSubscription;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.LookupService;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TopicMessageIdImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPolicies;
import org.apache.pulsar.common.policies.data.ClusterPoliciesImpl;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopic;
import org.apache.pulsar.compaction.CompactedTopicContext;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.CompactorMXBean;
import org.apache.pulsar.compaction.PulsarCompactionServiceFactory;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
@CustomLog
public class PersistentTopicTest extends MockedBookKeeperTestCase {
    private ServerCnx serverCnx;
    private ManagedLedger ledgerMock;
    private ManagedCursor cursorMock;

    final String successTopicName = "persistent://prop/ns-abc/successTopic";
    final String successPartitionTopicName = "persistent://prop/ns-abc/successTopic-partition-0";
    final String failTopicName = "persistent://prop/ns-abc/failTopic";
    final String successSubName = "successSub";
    final String successSubName2 = "successSub2";

    protected PulsarTestContext pulsarTestContext;

    private BrokerService brokerService;

    private EventLoopGroup eventLoopGroup;
    private ManagedLedgerFactory managedLedgerFactory;
    private ChannelHandlerContext ctx;
    private AsyncDualMemoryLimiter maxTopicListInFlightLimiter;
    // Mocks and spies that reference this method's broker, which Mockito's inline mock maker would keep, with the
    // broker, until the JVM exits: released once the broker is closed.
    private final List<Object> ownedMocks = new CopyOnWriteArrayList<>();

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        ServiceConfiguration svcConfig = new ServiceConfiguration();
        svcConfig.setAdvertisedAddress("localhost");
        svcConfig.setBrokerShutdownTimeoutMs(0L);
        svcConfig.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        svcConfig.setMaxUnackedMessagesPerConsumer(50000);
        svcConfig.setClusterName("pulsar-cluster");
        svcConfig.setTopicLevelPoliciesEnabled(false);
        svcConfig.setSystemTopicEnabled(false);
        Compactor compactor = ownMock(mock(Compactor.class));
        when(compactor.getStats()).thenReturn(mock(CompactorMXBean.class));
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .config(svcConfig)
                .spyByDefault()
                .useTestPulsarResources(metadataStore)
                .compactor(compactor)
                .build();
        brokerService = pulsarTestContext.getBrokerService();

        managedLedgerFactory = pulsarTestContext.getDefaultManagedLedgerFactory();
        doAnswer(invocationOnMock -> CompletableFuture.completedFuture(null))
                .when(managedLedgerFactory).getManagedLedgerPropertiesAsync(any());
        doAnswer(invocation -> {
            DeleteLedgerCallback deleteLedgerCallback = invocation.getArgument(2);
            deleteLedgerCallback.deleteLedgerComplete(null);
            return null;
        }).when(managedLedgerFactory).asyncDelete(any(), any(), any(), any());
        // Mock serviceCnx.
        serverCnx = ownMock(spyWithClassAndConstructorArgsRecordingInvocations(ServerCnx.class,
                pulsarTestContext.getPulsarService()));
        doReturn(true).when(serverCnx).isActive();
        doReturn(true).when(serverCnx).isWritable();
        doReturn(new InetSocketAddress("localhost", 1234)).when(serverCnx).clientAddress();
        maxTopicListInFlightLimiter = mock(AsyncDualMemoryLimiter.class);
        doReturn(new PulsarCommandSenderImpl(null, serverCnx, maxTopicListInFlightLimiter))
                .when(serverCnx).getCommandSender();
        ctx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);

        eventLoopGroup = new MultiThreadIoEventLoopGroup(LocalIoHandler.newFactory());
        doReturn(eventLoopGroup.next()).when(channel).eventLoop();
        doReturn(channel).when(ctx).channel();
        stubServerCnxEventLoop(serverCnx);
        doReturn(CompletableFuture.completedFuture(Optional.of(true))).when(serverCnx).checkConnectionLiveness();

        NamespaceService nsSvc = pulsarTestContext.getPulsarService().getNamespaceService();
        NamespaceBundle bundle = mock(NamespaceBundle.class);
        doReturn(CompletableFuture.completedFuture(bundle)).when(nsSvc).getBundleAsync(any());
        doReturn(true).when(nsSvc).isServiceUnitOwned(any());
        doReturn(CompletableFuture.completedFuture(mock(NamespaceBundle.class))).when(nsSvc).getBundleAsync(any());
        doReturn(CompletableFuture.completedFuture(true)).when(nsSvc).checkBundleOwnership(any(), any());
        doAnswer(invocation -> {
            TopicName topicName = invocation.getArgument(0);
            return (Supplier<CompletableFuture<Boolean>>) () -> brokerService
                    .checkTopicNsOwnership(topicName.toString()).thenApply(__ -> true);
        }).when(nsSvc).newTopicOwnershipChecker(any());
        doReturn(CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists())).when(nsSvc)
                .checkTopicExistsAsync(any());

        PulsarClientImpl pulsarClient = mock(PulsarClientImpl.class);
        LookupService lookupService = mock(LookupService.class);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(0))).when(lookupService)
                .getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean());
        doReturn(lookupService).when(pulsarClient).getLookup();
        doReturn(pulsarClient).when(pulsarTestContext.getPulsarService()).getClient();

        setupMLAsyncCallbackMocks();
    }
    @SuppressWarnings("deprecation")

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        if (pulsarTestContext != null) {
            pulsarTestContext.close();
            pulsarTestContext = null;
        }
        if (eventLoopGroup != null) {
            eventLoopGroup.shutdownNow();
            // its pending tasks may still call the mocks released below
            eventLoopGroup.awaitTermination(10, TimeUnit.SECONDS);
            eventLoopGroup = null;
        }
        ownedMocks.forEach(mock -> Mockito.framework().clearInlineMock(mock));
        ownedMocks.clear();
        // TestNG keeps this test instance until the run ends
        serverCnx = null;
        brokerService = null;
    }

    private <T> T ownMock(T mock) {
        ownedMocks.add(mock);
        return mock;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCreateTopic() {
        final ManagedLedger ledgerMock = ownMock(mock(ManagedLedger.class));
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();

        final String topicName = "persistent://prop/ns-abc/topic1";
        doAnswer(invocationOnMock -> {
            ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock, null);
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(anyString(), any(ManagedLedgerConfig.class), any(OpenLedgerCallback.class),
                        any(Supplier.class), any());

        CompletableFuture<Void> future = brokerService.getOrCreateTopic(topicName).thenAccept(topic ->
                assertTrue(topic.toString().contains(topicName))).exceptionally((t) -> {
            fail("should not fail");
            return null;
        });

        // wait for completion
        try {
            future.get(1, TimeUnit.SECONDS);
        } catch (Exception e) {
            fail("Should not fail or time out");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCreateTopicMLFailure() {
        final String jinxedTopicName = "persistent://prop/ns-abc/topic3";
        doAnswer(invocationOnMock -> {
            new Thread(() -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2])
                    .openLedgerFailed(new ManagedLedgerException("Managed ledger failure"), null)).start();

            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(anyString(), any(ManagedLedgerConfig.class), any(OpenLedgerCallback.class),
                        any(Supplier.class), any());

        CompletableFuture<Topic> future = brokerService.getOrCreateTopic(jinxedTopicName);

        // wait for completion
        try {
            future.get(1, TimeUnit.SECONDS);
            fail("should have failed");
        } catch (TimeoutException e) {
            fail("Should not time out");
        } catch (Exception e) {
            // OK
        }
    }

    @Test
    public void testPublishMessage() throws Exception {

        doAnswer(invocationOnMock -> {
            final ByteBuf payload = (ByteBuf) invocationOnMock.getArguments()[0];
            final AddEntryCallback callback = (AddEntryCallback) invocationOnMock.getArguments()[2];
            final Topic.PublishContext ctx = (Topic.PublishContext) invocationOnMock.getArguments()[3];
            callback.addComplete(PositionFactory.LATEST, payload, ctx);
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        long lastMaxReadPositionMovedForwardTimestamp = topic.getLastMaxReadPositionMovedForwardTimestamp();

        /*
         * MessageMetadata.Builder messageMetadata = MessageMetadata.newBuilder();
         * messageMetadata.setPublishTime(System.currentTimeMillis()); messageMetadata.setProducerName("producer-name");
         * messageMetadata.setSequenceId(1);
         */
        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());

        final CountDownLatch latch = new CountDownLatch(1);

        final Topic.PublishContext publishContext = new Topic.PublishContext() {
            @Override
            public void completed(Exception e, long ledgerId, long entryId) {
                assertEquals(ledgerId, PositionFactory.LATEST.getLedgerId());
                assertEquals(entryId, PositionFactory.LATEST.getEntryId());
                latch.countDown();
            }

            @Override
            public void setMetadataFromEntryData(ByteBuf entryData) {
                // This method must be invoked before `completed`
                assertEquals(latch.getCount(), 1);
                assertEquals(entryData.array(), payload.array());
            }
        };
        topic.publishMessage(payload, publishContext);

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertEquals(topic.getLastMaxReadPositionMovedForwardTimestamp(), lastMaxReadPositionMovedForwardTimestamp,
                "Topics without a replicated-subscription controller should not maintain the snapshot timestamp");
    }

    /**
     * A cluster migration stops the ledger before it stores the migration marker. In that window a failed publish and
     * a producer creation have to stay retryable while the marker is still pending, and the creation is redirected
     * once the marker is stored; only a termination outside a migration is final.
     */
    @Test
    public void testMigrationWindowKeepsPublishAndProducerCreationRetryable() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        migrationUrlLookup();
        // The ledger is stopped for the migration, the marker write is held back
        doReturn(new CompletableFuture<>()).when(ledgerMock).asyncMigrate();
        topic.checkClusterMigration();
        Awaitility.await().untilAsserted(() -> verify(ledgerMock).asyncMigrate());
        doReturn(true).when(ledgerMock).isTerminated();
        doAnswer(invocation -> {
            AddEntryCallback callback = invocation.getArgument(2);
            callback.addFailed(new ManagedLedgerTerminatedException("Terminated managed ledger"),
                    invocation.getArgument(3));
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());

        List<Exception> publishFailures = new ArrayList<>();
        // The ledger is stopped and the marker is still pending when the failed publish is classified
        doReturn(false).when(ledgerMock).isMigrated();
        topic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishFailures.add(exception));
        assertThat(publishFailures).singleElement()
                .isInstanceOf(BrokerServiceException.PersistenceException.class);

        doReturn(false).when(ledgerMock).isMigrated();
        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name", "appid1", false, null,
                SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(), true);
        assertThatThrownBy(() -> topic.addProducer(producer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);

        // Once the marker is stored the producer creation takes the migrated path
        doReturn(true).when(ledgerMock).isMigrated();
        assertThatThrownBy(() -> topic.addProducer(producer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.TopicMigratedException.class);

        // A topic terminated outside a migration is final on both paths
        doReturn(false).when(ledgerMock).isMigrated();
        PersistentTopic terminatedTopic = new PersistentTopic(failTopicName, ledgerMock, brokerService);
        terminatedTopic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishFailures.add(exception));
        assertThat(publishFailures).hasSize(2);
        assertThat(publishFailures.get(1)).isInstanceOf(BrokerServiceException.TopicTerminatedException.class);
        Producer terminatedProducer = new Producer(terminatedTopic, serverCnx, 2 /* producer id */, "prod-name",
                "appid1", false, null, SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(),
                true);
        assertThatThrownBy(() -> terminatedTopic.addProducer(terminatedProducer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.TopicTerminatedException.class);
    }

    /**
     * A producer creation has to recheck the migration state before it reports a terminated topic: the migration
     * check records the start and stops the ledger without taking the topic lock, so it can begin between the
     * creation's reads, and a termination the migration caused is not final.
     */
    @Test
    public void testProducerCreationRechecksTheMigrationAfterReadingTheLedgerTerminated() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        migrationUrlLookup();
        doReturn(new CompletableFuture<>()).when(ledgerMock).asyncMigrate();
        doReturn(false).when(ledgerMock).isMigrated();
        // The migration starts after the creation read the topic as not migrating and before it reads the ledger:
        // the termination read kicks it off and only answers once the start is recorded
        doAnswer(invocation -> {
            topic.checkClusterMigration();
            Awaitility.await().untilAsserted(() -> assertTrue(((AbstractTopic) topic).isMigrationStarted()));
            return true;
        }).when(ledgerMock).isTerminated();

        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name", "appid1", false, null,
                SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(), true);
        assertThatThrownBy(() -> topic.addProducer(producer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
    }

    /**
     * A migration attempt that stops the ledger but fails to store the marker keeps the start, so producers keep
     * retrying while the migration is still on. Once the migration is disabled the next check clears it, but not
     * while an attempt is still running: its marker can still land.
     */
    @Test
    public void testDisabledMigrationClearsTheStartOfAFailedAttempt() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        var clusterPolicies = migrationUrlLookup();
        doReturn(true).when(ledgerMock).isTerminated();
        doReturn(false).when(ledgerMock).isMigrated();
        CompletableFuture<Position> attempt = new CompletableFuture<>();
        doReturn(attempt).when(ledgerMock).asyncMigrate();
        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name", "appid1", false, null,
                SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(), true);

        topic.checkClusterMigration();
        Awaitility.await().untilAsserted(() -> verify(ledgerMock).asyncMigrate());

        // The migration is disabled while the marker write is still pending: the start stays
        when(clusterPolicies.getClusterPoliciesAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        topic.checkClusterMigration();
        assertThatThrownBy(() -> topic.addProducer(producer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);

        // The marker write fails: with the migration disabled nothing retries it, so the termination is final
        attempt.completeExceptionally(new ManagedLedgerException("Migration marker was not stored"));
        topic.checkClusterMigration();
        Awaitility.await().untilAsserted(() -> assertFalse(((AbstractTopic) topic).isMigrationStarted()));
        assertThatThrownBy(() -> topic.addProducer(producer, new CompletableFuture<>()).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(BrokerServiceException.TopicTerminatedException.class);
    }

    private ClusterPoliciesResources migrationUrlLookup() {
        var clusterResources = mock(ClusterResources.class);
        var clusterPolicies = mock(ClusterPoliciesResources.class);
        var localPolicies = mock(LocalPoliciesResources.class);
        var resources = pulsarTestContext.getPulsarResources();
        doReturn(clusterResources).when(resources).getClusterResources();
        doReturn(localPolicies).when(resources).getLocalPolicies();
        when(clusterResources.getClusterPoliciesResources()).thenReturn(clusterPolicies);
        var policies = ClusterPoliciesImpl.builder().migrated(true)
                .migratedClusterUrl(new ClusterPolicies.ClusterUrl(null, null, "pulsar://green-proxy:6650", null))
                .build();
        when(clusterPolicies.getClusterPoliciesAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(policies)));
        when(localPolicies.getLocalPoliciesAsync(any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        return clusterPolicies;
    }

    @Test
    public void testMarkerPublishDoesNotDriveNonMarkerCounterNegativeWhenContextIsRecycled() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        // A replicated marker's pooled publish context can be recycled and re-obtained for a non-marker message
        // once completed() runs, so the decrement must use the marker flag captured at publish time.
        final AtomicBoolean marker = new AtomicBoolean(true);
        Topic.PublishContext publishContext = new Topic.PublishContext() {
            @Override
            public void completed(Exception e, long ledgerId, long entryId) {
                marker.set(false);
            }

            @Override
            public boolean isMarkerMessage() {
                return marker.get();
            }
        };
        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());
        try {
            topic.publishMessage(payload, publishContext);
        } finally {
            payload.release();
        }

        assertEquals(topic.getPendingWriteOps().get(), 0L);
        assertEquals(topic.getPendingNonMarkerWriteOps().get(), 0L);
    }

    @Test
    public void testPublishTxnMessageCompletesPublishContextOnce() throws Exception {
        pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(true);
        TransactionBuffer transactionBuffer = mock(TransactionBuffer.class);
        doReturn(CompletableFuture.completedFuture(PositionFactory.create(1, 2)))
                .when(transactionBuffer).appendBufferToTxn(any(), anyLong(), any(), any());
        TransactionBufferProvider transactionBufferProvider = mock(TransactionBufferProvider.class);
        doReturn(transactionBuffer).when(transactionBufferProvider).newTransactionBuffer(any());
        doReturn(transactionBufferProvider).when(pulsarTestContext.getPulsarService()).getTransactionBufferProvider();
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        assertThat(topic.getTransactionBuffer()).isSameAs(transactionBuffer);

        // Completing the publish context fails after it may have already handed itself over, e.g. when the
        // connection's executor rejects the task.
        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);
        doThrow(new RejectedExecutionException("rejected"))
                .when(publishContext).completed(any(), anyLong(), anyLong());

        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());
        try {
            topic.publishTxnMessage(new TxnID(1, 2), payload, publishContext);
        } finally {
            payload.release();
        }

        // The failure must not complete the publish context a second time.
        verify(publishContext, times(1)).completed(any(), anyLong(), anyLong());
        verify(publishContext).completed(null, 1, 2);
        assertThat(topic.getPendingWriteOps().get()).isZero();
    }

    @Test
    public void testDispatcherMultiConsumerReadFailed() {
        PersistentTopic topic =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentTopic.class, successTopicName,
                        ledgerMock, brokerService));
        ManagedCursor cursor = ownMock(mock(ManagedCursor.class));
        when(cursor.getName()).thenReturn("cursor");
        Subscription subscription = mock(Subscription.class);
        when(subscription.getName()).thenReturn("sub");
        AbstractPersistentDispatcherMultipleConsumers dispatcher =
                new PersistentDispatcherMultipleConsumers(topic, cursor, subscription);
        dispatcher.readEntriesFailed(new ManagedLedgerException.InvalidCursorPositionException("failed"), null);
        verify(topic, atLeast(1)).getBrokerService();
    }

    @Test
    public void testDispatcherSingleConsumerReadFailed() {
        PersistentTopic topic =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentTopic.class, successTopicName,
                        ledgerMock, brokerService));
        ManagedCursor cursor = ownMock(mock(ManagedCursor.class));
        when(cursor.getName()).thenReturn("cursor");
        PersistentDispatcherSingleActiveConsumer dispatcher = new PersistentDispatcherSingleActiveConsumer(cursor,
                SubType.Exclusive, 1, topic, null);
        Consumer consumer = mock(Consumer.class);
        dispatcher.readEntriesFailed(new ManagedLedgerException.InvalidCursorPositionException("failed"), consumer, 0L);
        verify(topic, atLeast(1)).getBrokerService();
    }

    @Test
    public void testPublishMessageMLFailure() throws Exception {
        final String successTopicName = "persistent://prop/ns-abc/successTopic";

        final ManagedLedger ledgerMock = ownMock(mock(ManagedLedger.class));
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());
        final CountDownLatch latch = new CountDownLatch(1);

        // override asyncAddEntry callback to return error
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((AddEntryCallback) invocationOnMock.getArguments()[2]).addFailed(
                    new ManagedLedgerException("Managed ledger failure"), invocationOnMock.getArguments()[3]);
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());

        topic.publishMessage(payload, (exception, ledgerId, entryId) -> {
            if (exception == null) {
                fail("publish should have failed");
            } else {
                latch.countDown();
            }
        });

        assertTrue(latch.await(1, TimeUnit.SECONDS));
    }

    @Test
    public void testPublishFailureAfterATakeoverIsReportedOnceByTheLoadedTopic() throws Exception {
        final String topicName = "persistent://prop/ns-abc/takenOverTopic";

        final ManagedLedger ledgerMock = ownMock(mock(ManagedLedger.class));
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();
        List<Runnable> pendingAddFailures = new ArrayList<>();
        doAnswer((Answer<Object>) invocationOnMock -> {
            pendingAddFailures.add(() -> ((AddEntryCallback) invocationOnMock.getArguments()[2]).addFailed(
                    new ManagedLedgerException.ManagedLedgerFencedByAnotherWriterException("fenced by another broker"),
                    invocationOnMock.getArguments()[3]));
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());
        NamespaceService nsSvc = pulsarTestContext.getPulsarService().getNamespaceService();
        doNothing().when(nsSvc).handleOwnershipTakenOver(any());

        // an instance that an unload already replaced
        PersistentTopic replacedTopic = new PersistentTopic(topicName, ledgerMock, brokerService);
        PersistentTopic topic = new PersistentTopic(topicName, ledgerMock, brokerService);
        doReturn(Optional.of(topic)).when(brokerService).getTopicReference(topicName);

        List<Exception> publishFailures = new ArrayList<>();
        replacedTopic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishFailures.add(exception));
        topic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishFailures.add(exception));
        topic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishFailures.add(exception));
        assertEquals(pendingAddFailures.size(), 3);
        pendingAddFailures.forEach(Runnable::run);

        assertEquals(publishFailures.size(), 3);
        publishFailures.forEach(e -> assertTrue(e instanceof BrokerServiceException.TopicFencedException,
                String.valueOf(e)));
        verify(nsSvc, times(1)).handleOwnershipTakenOver(any());
        verify(nsSvc).handleOwnershipTakenOver(TopicName.get(topicName));
    }

    @Test
    public void testAddRemoveProducer() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        String role = "appid1";
        // 1. simple add producer
        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), true);
        topic.addProducer(producer, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 1);

        // 2. duplicate add
        try {
            topic.addProducer(producer, new CompletableFuture<>()).join();
            fail("Should have failed with naming exception because producer 'null' is already connected to the topic");
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), BrokerServiceException.NamingException.class);
        }
        assertEquals(topic.getProducers().size(), 1);

        // 3. add producer for a different topic
        PersistentTopic failTopic = new PersistentTopic(failTopicName, ledgerMock, brokerService);
        Producer failProducer = new Producer(failTopic, serverCnx, 2 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), true);
        try {
            topic.addProducer(failProducer, new CompletableFuture<>());
            fail("should have failed");
        } catch (IllegalArgumentException e) {
            // OK
        }

        // 4. Try to remove with unequal producer
        Producer producerCopy = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), true);
        topic.removeProducer(producerCopy);
        // Expect producer to be in map
        assertEquals(topic.getProducers().size(), 1);
        assertSame(topic.getProducers().get(producer.getProducerName()), producer);

        // 5. simple remove producer
        topic.removeProducer(producer);
        assertEquals(topic.getProducers().size(), 0);

        // 6. duplicate remove
        topic.removeProducer(producer); /* noop */
    }

    @Test
    public void testProducerOverwrite() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        String role = "appid1";
        Producer producer1 = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, true, ProducerAccessMode.Shared, Optional.empty(), true);
        Producer producer2 = new Producer(topic, serverCnx, 2 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, true, ProducerAccessMode.Shared, Optional.empty(), true);
        try {
            topic.addProducer(producer1, new CompletableFuture<>()).join();
            topic.addProducer(producer2, new CompletableFuture<>()).join();
            fail("should have failed");
        } catch (Exception e) {
            // OK
            assertEquals(e.getCause().getClass(), BrokerServiceException.NamingException.class);
        }

        Assert.assertEquals(topic.getProducers().size(), 1);

        Producer producer3 = new Producer(topic, serverCnx, 2 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 1, false, ProducerAccessMode.Shared, Optional.empty(), true);

        try {
            topic.addProducer(producer3, new CompletableFuture<>()).join();
            fail("should have failed");
        } catch (Exception e) {
            // OK
            assertEquals(e.getCause().getClass(), BrokerServiceException.NamingException.class);
        }

        Assert.assertEquals(topic.getProducers().size(), 1);

        topic.removeProducer(producer1);
        Assert.assertEquals(topic.getProducers().size(), 0);

        Producer producer4 = new Producer(topic, serverCnx, 2 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 2, false, ProducerAccessMode.Shared, Optional.empty(), true);

        topic.addProducer(producer3, new CompletableFuture<>());
        topic.addProducer(producer4, new CompletableFuture<>());

        Assert.assertEquals(topic.getProducers().size(), 1);

        topic.getProducers().values().forEach(producer -> Assert.assertEquals(producer.getEpoch(), 2));

        topic.removeProducer(producer4);
        Assert.assertEquals(topic.getProducers().size(), 0);

        Producer producer5 = new Producer(topic, serverCnx, 2 /* producer id */, "pulsar.repl.cluster1",
                role, false, null, SchemaVersion.Latest, 1, false, ProducerAccessMode.Shared, Optional.empty(), true);

        topic.addProducer(producer5, new CompletableFuture<>());
        Assert.assertEquals(topic.getProducers().size(), 1);

        Producer producer6 = new Producer(topic, serverCnx, 2 /* producer id */, "pulsar.repl.cluster1",
                role, false, null, SchemaVersion.Latest, 2, false, ProducerAccessMode.Shared, Optional.empty(), true);

        topic.addProducer(producer6, new CompletableFuture<>());
        Assert.assertEquals(topic.getProducers().size(), 1);

        topic.getProducers().values().forEach(producer -> Assert.assertEquals(producer.getEpoch(), 2));

        Producer producer7 = new Producer(topic, serverCnx, 2 /* producer id */, "pulsar.repl.cluster1",
                role, false, null, SchemaVersion.Latest, 3, true, ProducerAccessMode.Shared, Optional.empty(), true);

        topic.addProducer(producer7, new CompletableFuture<>());
        Assert.assertEquals(topic.getProducers().size(), 1);
        topic.getProducers().values().forEach(producer -> Assert.assertEquals(producer.getEpoch(), 3));
    }

    private void stubServerCnxEventLoop(ServerCnx cnx) {
        doReturn(ctx).when(cnx).ctx();
    }

    private Producer getMockedProducerWithSpecificAddress(Topic topic, long producerId, InetAddress address) {
        final String producerNameBase = "producer";
        final String role = "appid1";

        ServerCnx cnx = pulsarTestContext.createServerCnxSpy();
        doReturn(true).when(cnx).isActive();
        doReturn(true).when(cnx).isWritable();
        doReturn(new InetSocketAddress(address, 1234)).when(cnx).clientAddress();
        doReturn(address.getHostAddress()).when(cnx).clientSourceAddress();
        doReturn(new PulsarCommandSenderImpl(null, cnx, maxTopicListInFlightLimiter)).when(cnx).getCommandSender();
        stubServerCnxEventLoop(cnx);

        return new Producer(topic, cnx, producerId, producerNameBase + producerId, role, false, null,
                SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(), true);
    }

    @Test
    public void testMaxSameAddressProducers() throws Exception {
        // set max clients
        pulsarTestContext.getConfig().setMaxSameAddressProducersPerTopic(2);

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        InetAddress address1 = InetAddress.getByName("127.0.0.1");
        InetAddress address2 = InetAddress.getByName("0.0.0.0");
        String ipAddress1 = address1.getHostAddress();
        String ipAddress2 = address2.getHostAddress();

        // 1. add producer1 with ipAddress1
        Producer producer1 = getMockedProducerWithSpecificAddress(topic, 1, address1);
        topic.addProducer(producer1, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 1);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress1), 1);

        // 2. add producer2 with ipAddress1
        Producer producer2 = getMockedProducerWithSpecificAddress(topic, 2, address1);
        topic.addProducer(producer2, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 2);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress1), 2);

        // 3. add producer3 with ipAddress1 but reached maxSameAddressProducersPerTopic
        try {
            Producer producer3 = getMockedProducerWithSpecificAddress(topic, 3, address1);
            topic.addProducer(producer3, new CompletableFuture<>()).join();
            fail("should have failed");
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), BrokerServiceException.ProducerBusyException.class);
        }
        assertEquals(topic.getProducers().size(), 2);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress1), 2);

        // 4. add producer4 with ipAddress2
        Producer producer4 = getMockedProducerWithSpecificAddress(topic, 4, address2);
        topic.addProducer(producer4, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 3);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress2), 1);

        // 5. add producer5 with ipAddress2
        Producer producer5 = getMockedProducerWithSpecificAddress(topic, 5, address2);
        topic.addProducer(producer5, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 4);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress2), 2);

        // 6. add producer6 with ipAddress2 but reached maxSameAddressProducersPerTopic
        try {
            Producer producer6 = getMockedProducerWithSpecificAddress(topic, 6, address2);
            topic.addProducer(producer6, new CompletableFuture<>()).join();
            fail("should have failed");
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), BrokerServiceException.ProducerBusyException.class);
        }
        assertEquals(topic.getProducers().size(), 4);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress2), 2);

        // 7. remove producer1
        topic.removeProducer(producer1);
        assertEquals(topic.getProducers().size(), 3);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress1), 1);

        // 8. add producer7 with ipAddress1
        Producer producer7 = getMockedProducerWithSpecificAddress(topic, 7, address1);
        topic.addProducer(producer7, new CompletableFuture<>());
        assertEquals(topic.getProducers().size(), 4);
        assertEquals(topic.getNumberOfSameAddressProducers(ipAddress1), 2);
    }

    @Test
    public void testSubscribeFail() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();

        // Empty subscription name
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription("")
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        SubscriptionOption subscriptionOption = getSubscriptionOption(cmd);

        Future<Consumer> f1 = topic.subscribe(subscriptionOption);
        try {
            f1.get();
            fail("should fail with exception");
        } catch (ExecutionException ee) {
            // Expected
            assertTrue(ee.getCause() instanceof BrokerServiceException.NamingException);
        }
    }

    private SubscriptionOption getSubscriptionOption(CommandSubscribe cmd) {
        return SubscriptionOption.builder().cnx(serverCnx)
                .subscriptionName(cmd.getSubscription()).consumerId(cmd.getConsumerId()).subType(cmd.getSubType())
                .priorityLevel(0).consumerName(cmd.getConsumerName()).isDurable(cmd.isDurable()).startMessageId(null)
                .metadata(Collections.emptyMap()).readCompacted(false)
                .initialPosition(InitialPosition.Latest).subscriptionProperties(Optional.empty())
                .startMessageRollbackDurationSec(0).replicatedSubscriptionStateArg(false).keySharedMeta(null)
                .build();
    }

    @Test
    public void testFailedCursorOpenLeavesUsageCount() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        ManagedLedgerException failure = new ManagedLedgerException("cursor open failed");
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(4);
            callback.openCursorFailed(failure, invocation.getArgument(5));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(successSubName), any(InitialPosition.class), any(), any(), any(), any());

        // Creating a subscription doesn't count as a use of the topic
        assertThatThrownBy(() -> topic.createSubscription(successSubName, InitialPosition.Latest, false,
                Collections.emptyMap()).get(30, TimeUnit.SECONDS))
                .hasRootCause(failure);
        assertThat(topic.currentUsageCount()).isZero();

        // A consumer that fails to subscribe is counted and then uncounted once
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setRequestId(1)
                .setSubType(SubType.Exclusive);
        assertThatThrownBy(() -> topic.subscribe(getSubscriptionOption(cmd)).get(30, TimeUnit.SECONDS))
                .hasRootCause(failure);
        assertThat(topic.currentUsageCount()).isZero();
    }

    @DataProvider
    public Object[][] topicDomains() {
        return new Object[][]{{true}, {false}};
    }

    private AbstractTopic newTopic(boolean persistent) throws Exception {
        AbstractTopic topic = persistent ? new PersistentTopic(successTopicName, ledgerMock, brokerService)
                : new NonPersistentTopic("non-persistent://prop/ns-abc/successTopic", brokerService);
        topic.initialize().get(30, TimeUnit.SECONDS);
        return topic;
    }

    @Test(dataProvider = "topicDomains")
    public void testSubscribeOfClosedConnectionLeavesUsageCount(boolean persistent) throws Exception {
        AbstractTopic topic = newTopic(persistent);
        doReturn(false).when(serverCnx).isActive();
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        assertThatThrownBy(() -> topic.subscribe(getSubscriptionOption(cmd)).get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(BrokerServiceException.ConnectionClosedException.class);
        // The consumer was counted, and is uncounted once.
        Awaitility.await().untilAsserted(() -> assertThat(topic.currentUsageCount()).isZero());
    }

    @DataProvider
    public Object[][] dispatcherFamilies() {
        return new Object[][]{{true, SubType.Exclusive}, {true, SubType.Shared},
                {false, SubType.Exclusive}, {false, SubType.Shared}, {false, SubType.Key_Shared}};
    }

    /** As when a cursor reset or a topic close removes the consumer before the subscribe sees the closed connection. */
    @Test(dataProvider = "dispatcherFamilies")
    public void testSubscribeOfRemovedConsumerLeavesUsageCount(boolean persistent, SubType subType) throws Exception {
        AbstractTopic topic = newTopic(persistent);
        AtomicInteger removed = new AtomicInteger();
        doAnswer(invocation -> {
            for (Consumer consumer : List.copyOf(topic.getSubscription(successSubName).getConsumers())) {
                consumer.close();
                removed.incrementAndGet();
            }
            return false;
        }).when(serverCnx).isActive();

        assertThatThrownBy(() -> subscribe(topic, subType, 1))
                .isInstanceOf(ExecutionException.class);
        assertThat(removed.get()).isEqualTo(1);
        Awaitility.await().untilAsserted(() -> assertThat(topic.currentUsageCount()).isZero());
    }

    @DataProvider
    public Object[][] replacements() {
        return new Object[][]{{true, SubType.Exclusive, 0}, {true, SubType.Failover, 1},
                {false, SubType.Exclusive, 0}, {false, SubType.Failover, 1},
                {false, SubType.Shared, 0}, {false, SubType.Shared, 1},
                {false, SubType.Key_Shared, 0}, {false, SubType.Key_Shared, 1}};
    }

    /** A replacement equals the consumer it replaces: same consumer ID and client address. */
    @Test(dataProvider = "replacements")
    public void testLateCloseLeavesTheReplacement(boolean persistent, SubType subType, int others) throws Exception {
        AbstractTopic topic = newTopic(persistent);
        // This selector looks consumers up by equality.
        brokerService.getPulsar().getConfiguration().setSubscriptionKeySharedUseConsistentHashing(false);
        // Another consumer keeps the subscription alive. Without one, a non-persistent topic gets a new subscription.
        if (others > 0) {
            subscribe(topic, subType, 2);
        }
        Consumer consumer = subscribe(topic, subType, 1);
        consumer.close();
        Consumer replacement = subscribe(topic, subType, 1);
        assertThat(replacement).isEqualTo(consumer);

        try {
            consumer.close();
        } catch (BrokerServiceException expected) {
            // A single-active dispatcher says that it doesn't have the consumer.
        }
        Subscription subscription = topic.getSubscription(successSubName);
        assertThat(subscription.getConsumers()).anyMatch(attached -> attached == replacement);
        if (subType == SubType.Key_Shared) {
            assertThat(selectableConsumers(subscription)).anyMatch(attached -> attached == replacement);
        }
        assertThat(topic.currentUsageCount()).isEqualTo(others + 1);

        replacement.close();
        assertThat(topic.currentUsageCount()).isEqualTo(others);
    }

    private static Set<Consumer> selectableConsumers(Subscription subscription) {
        return ((NonPersistentStickyKeyDispatcherMultipleConsumers) subscription.getDispatcher()).getSelector()
                .getConsumerKeyHashRanges().keySet();
    }

    /** As when a client subscribes again on the same connection while the broker disconnects its consumer. */
    @Test
    public void testReplacementAddedBeforeTheRemovalIsRemovedAtItsClose() throws Exception {
        AbstractTopic topic = newTopic(false);
        Consumer other = subscribe(topic, SubType.Key_Shared, 2);
        Consumer consumer = subscribe(topic, SubType.Key_Shared, 1);
        Consumer replacement = subscribe(topic, SubType.Key_Shared, 1);

        consumer.close();
        Subscription subscription = topic.getSubscription(successSubName);
        assertThat(subscription.getConsumers()).hasSize(2).anyMatch(attached -> attached == replacement);

        replacement.close();
        assertThat(subscription.getConsumers()).containsExactly(other);
        assertThat(selectableConsumers(subscription)).containsExactly(other);
        assertThat(topic.currentUsageCount()).isEqualTo(1);
    }

    /** The first consumer is closed while its range is being checked, and a replacement joins before the rejection. */
    @Test
    public void testRejectedStickyConsumerIsCountedOnceAndLeavesTheReplacement() throws Exception {
        AbstractTopic topic = newTopic(false);
        Consumer other = subscribeAsync(topic, SubType.Key_Shared, 2, stickyRange(0, 9)).get(30, TimeUnit.SECONDS);
        CompletableFuture<Optional<Boolean>> livenessCheck = new CompletableFuture<>();
        doReturn(livenessCheck).when(serverCnx).checkConnectionLiveness();
        CompletableFuture<Consumer> rejected = subscribeAsync(topic, SubType.Key_Shared, 1, stickyRange(0, 9));
        Subscription subscription = topic.getSubscription(successSubName);
        Consumer pending = subscription.getConsumers().stream().filter(c -> c != other).findFirst().orElseThrow();
        pending.close();
        Consumer replacement =
                subscribeAsync(topic, SubType.Key_Shared, 1, stickyRange(10, 19)).get(30, TimeUnit.SECONDS);
        assertThat(replacement).isEqualTo(pending);

        livenessCheck.complete(Optional.of(true));
        assertThatThrownBy(() -> rejected.get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(BrokerServiceException.ConsumerAssignException.class);
        assertThat(subscription.getConsumers()).hasSize(2).anyMatch(attached -> attached == replacement);
        assertThat(topic.currentUsageCount()).isEqualTo(2);
    }

    private static KeySharedMeta stickyRange(int start, int end) {
        KeySharedMeta meta = new KeySharedMeta().setKeySharedMode(KeySharedMode.STICKY);
        meta.addHashRange().setStart(start).setEnd(end);
        return meta;
    }

    private Consumer subscribe(Topic topic, SubType subType, long consumerId) throws Exception {
        return subscribeAsync(topic, subType, consumerId,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)).get(30, TimeUnit.SECONDS);
    }

    private CompletableFuture<Consumer> subscribeAsync(Topic topic, SubType subType, long consumerId,
                                                       KeySharedMeta keySharedMeta) {
        return topic.subscribe(SubscriptionOption.builder().cnx(serverCnx)
                .subscriptionName(successSubName).consumerId(consumerId).subType(subType)
                .consumerName("consumer-" + consumerId).isDurable(topic instanceof PersistentTopic)
                .metadata(Collections.emptyMap()).initialPosition(InitialPosition.Latest)
                .subscriptionProperties(Optional.empty())
                .keySharedMeta(keySharedMeta)
                .build());
    }

    /** A start message ID of a type that the non-durable subscribe doesn't take makes it throw. */
    @Test
    public void testSubscribeThatThrowsLeavesUsageCount() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        SubscriptionOption option = SubscriptionOption.builder().cnx(serverCnx)
                .subscriptionName(successSubName).consumerId(1).subType(SubType.Exclusive)
                .consumerName("consumer-name").isDurable(false)
                .startMessageId(new TopicMessageIdImpl(successTopicName, new MessageIdImpl(1, 1, -1)))
                .metadata(Collections.emptyMap()).initialPosition(InitialPosition.Latest)
                .subscriptionProperties(Optional.empty())
                .build();

        assertThatThrownBy(() -> topic.subscribe(option).get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(ClassCastException.class);
        Awaitility.await().untilAsserted(() -> assertThat(topic.currentUsageCount()).isZero());
    }

    @Test
    public void testDurableCursorFencingRequiresFreshOwnershipBeforeClose() throws Exception {
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName)
                .get(30, TimeUnit.SECONDS);
        ManagedLedgerFencedException fenced = new ManagedLedgerFencedException("cursor open observed fencing");
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(4);
            callback.openCursorFailed(fenced, invocation.getArgument(5));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(successSubName), any(InitialPosition.class), any(), any(), any(), any());

        assertThatThrownBy(() -> topic.createSubscription(successSubName, InitialPosition.Latest, false,
                Collections.emptyMap()).get(30, TimeUnit.SECONDS))
                .hasRootCause(fenced);
        topic.close().get(30, TimeUnit.SECONDS);
        assertThat(brokerService.getTopicReference(successTopicName)).isEmpty();

        InOrder closeOrder = inOrder(pulsarTestContext.getPulsarService().getNamespaceService(), ledgerMock);
        closeOrder.verify(pulsarTestContext.getPulsarService().getNamespaceService())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
        closeOrder.verify(ledgerMock).asyncClose(any(CloseCallback.class), any());
    }

    @Test
    public void testNonDurableSubscriptionFencingRequiresFreshOwnershipBeforeClose() throws Exception {
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName)
                .get(30, TimeUnit.SECONDS);
        ManagedLedgerFencedException fenced =
                new ManagedLedgerFencedException("non-durable cursor open observed fencing");
        doThrow(fenced).when(ledgerMock).newNonDurableCursor(any(Position.class), eq(successSubName),
                any(InitialPosition.class), anyBoolean());
        CommandSubscribe command = new CommandSubscribe().setConsumerId(1).setConsumerName("consumer-name")
                .setTopic(successTopicName).setSubscription(successSubName).setRequestId(1)
                .setSubType(SubType.Exclusive).setDurable(false);

        assertThatThrownBy(() -> topic.subscribe(getSubscriptionOption(command)).get(30, TimeUnit.SECONDS))
                .hasRootCause(fenced);
        topic.close().get(30, TimeUnit.SECONDS);
        assertThat(brokerService.getTopicReference(successTopicName)).isEmpty();

        InOrder closeOrder = inOrder(pulsarTestContext.getPulsarService().getNamespaceService(), ledgerMock);
        closeOrder.verify(pulsarTestContext.getPulsarService().getNamespaceService())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
        closeOrder.verify(ledgerMock).asyncClose(any(CloseCallback.class), any());
    }

    @Test
    public void testFencedPublishStillClosesTopicWhenReadmissionGateFails() throws Exception {
        NamespaceService nsSvc = pulsarTestContext.getPulsarService().getNamespaceService();
        // For example, a custom bundle assignment strategy throws while the gate resolves the topic's bundle.
        doThrow(new IllegalStateException("bundle assignment failed"))
                .when(nsSvc).requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
        // Load the topic only after stubbing nsSvc: the loading thread still calls nsSvc after it completes the load
        // future, and a call from another thread on a mock that is being stubbed can break the stubbing.
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName)
                .get(30, TimeUnit.SECONDS);
        ManagedLedgerFencedException fenced = new ManagedLedgerFencedException("publish observed fencing");
        List<Runnable> pendingAddFailures = new ArrayList<>();
        doAnswer(invocation -> {
            AddEntryCallback callback = invocation.getArgument(2);
            Object ctx = invocation.getArgument(3);
            pendingAddFailures.add(() -> callback.addFailed(fenced, ctx));
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());
        CompletableFuture<Exception> publishResult = new CompletableFuture<>();
        topic.publishMessage(Unpooled.wrappedBuffer("content".getBytes()),
                (exception, ledgerId, entryId) -> publishResult.complete(exception));
        assertThat(pendingAddFailures).hasSize(1);

        // The managed ledger reports the failure from its own thread, which would drop a thrown exception.
        assertThatCode(pendingAddFailures.get(0)::run).doesNotThrowAnyException();
        assertThat(publishResult.getNow(null)).isInstanceOf(BrokerServiceException.TopicFencedException.class);
        Awaitility.await().untilAsserted(() ->
                assertThat(brokerService.getTopicReference(successTopicName)).isEmpty());
    }

    @Test
    public void testFencedCursorOpenStillClosesTopicWhenReadmissionGateFails() throws Exception {
        NamespaceService nsSvc = pulsarTestContext.getPulsarService().getNamespaceService();
        doThrow(new IllegalStateException("bundle assignment failed"))
                .when(nsSvc).requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
        // Load the topic only after stubbing nsSvc: the loading thread still calls nsSvc after it completes the load
        // future, and a call from another thread on a mock that is being stubbed can break the stubbing.
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName)
                .get(30, TimeUnit.SECONDS);
        ManagedLedgerFencedException fenced = new ManagedLedgerFencedException("cursor open observed fencing");
        List<Runnable> pendingCursorFailures = new ArrayList<>();
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(4);
            Object ctx = invocation.getArgument(5);
            pendingCursorFailures.add(() -> callback.openCursorFailed(fenced, ctx));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(successSubName), any(InitialPosition.class), any(), any(), any(), any());
        CompletableFuture<Subscription> subscription = topic.createSubscription(successSubName,
                InitialPosition.Latest, false, Collections.emptyMap());
        assertThat(pendingCursorFailures).hasSize(1);

        assertThatCode(pendingCursorFailures.get(0)::run).doesNotThrowAnyException();
        assertThatThrownBy(() -> subscription.getNow(null)).hasRootCause(fenced);
        Awaitility.await().untilAsserted(() ->
                assertThat(brokerService.getTopicReference(successTopicName)).isEmpty());
    }

    @Test
    public void testManagedLedgerVersionConflictOnLoadRequiresFreshOwnership() throws Exception {
        final String topic = "persistent://prop/ns-abc/versionConflictTopic";
        // Another broker updated the managed-ledger metadata while this broker was initializing it.
        ManagedLedgerException.BadVersionException conflict =
                new ManagedLedgerException.BadVersionException("another writer updated the managed ledger");
        failManagedLedgerOpen(topic, new ManagedLedgerException(conflict));

        assertThatThrownBy(() -> brokerService.getOrCreateTopic(topic).get(30, TimeUnit.SECONDS))
                .hasRootCause(conflict);
        verify(pulsarTestContext.getPulsarService().getNamespaceService())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(topic));
    }

    @Test
    public void testUnrelatedManagedLedgerFailureOnLoadKeepsCachedOwnership() throws Exception {
        final String topic = "persistent://prop/ns-abc/bookiesUnavailableTopic";
        ManagedLedgerException unavailable = new ManagedLedgerException("bookies are unavailable");
        failManagedLedgerOpen(topic, unavailable);

        assertThatThrownBy(() -> brokerService.getOrCreateTopic(topic).get(30, TimeUnit.SECONDS))
                .hasRootCause(unavailable);
        verify(pulsarTestContext.getPulsarService().getNamespaceService(), never())
                .requireFreshOwnershipBeforeReadmission(any());
    }

    @Test
    public void testCompactionCursorFenceDuringLoadRequiresFreshOwnership() throws Exception {
        pulsarTestContext.getConfig().setBrokerServiceCompactionThresholdInBytes(1);
        ManagedLedgerFencedException fenced = new ManagedLedgerFencedException("compaction cursor observed fencing");
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(4);
            callback.openCursorFailed(fenced, invocation.getArgument(5));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(Codec.encode(Compactor.COMPACTION_SUBSCRIPTION)),
                any(InitialPosition.class), any(), any(), any(), any());

        assertThatThrownBy(() -> brokerService.getOrCreateTopic(successTopicName).get(30, TimeUnit.SECONDS))
                .hasRootCause(fenced);
        verify(pulsarTestContext.getPulsarService().getNamespaceService(), atLeastOnce())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
    }

    @Test
    public void testDeduplicationCursorFenceDuringLoadRequiresFreshOwnership() throws Exception {
        pulsarTestContext.getConfig().setBrokerDeduplicationEnabled(true);
        ManagedLedgerFencedException fenced =
                new ManagedLedgerFencedException("deduplication cursor observed fencing");
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(1);
            callback.openCursorFailed(fenced, invocation.getArgument(2));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(PersistentTopic.DEDUPLICATION_CURSOR_NAME),
                any(OpenCursorCallback.class), any());

        assertThatThrownBy(() -> brokerService.getOrCreateTopic(successTopicName).get(30, TimeUnit.SECONDS))
                .hasRootCause(fenced);
        verify(pulsarTestContext.getPulsarService().getNamespaceService())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
    }

    @Test
    public void testReplicatorCursorFenceHiddenByAnotherReplicatorRequiresFreshOwnership() throws Exception {
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        String localCluster = pulsarTestContext.getConfig().getClusterName();
        ManagedLedgerException unavailable = new ManagedLedgerException("first replicator cursor is unavailable");
        ManagedLedgerFencedException fenced = new ManagedLedgerFencedException("second replicator cursor is fenced");
        failReplicatorCursorOpen(topic, "remote-1", unavailable);
        failReplicatorCursorOpen(topic, "remote-2", fenced);
        topic.topicPolicies.getReplicationClusters()
                .updateNamespaceValue(Arrays.asList(localCluster, "remote-1", "remote-2"));

        // The replication check reports only the first replicator's failure, which hides the fence.
        assertThatThrownBy(() -> topic.checkReplication().get(30, TimeUnit.SECONDS))
                .hasRootCause(unavailable);
        verify(pulsarTestContext.getPulsarService().getNamespaceService())
                .requireFreshOwnershipBeforeReadmission(TopicName.get(successTopicName));
    }

    private void failReplicatorCursorOpen(PersistentTopic topic, String remoteCluster,
                                          ManagedLedgerException failure) {
        doAnswer(invocation -> {
            OpenCursorCallback callback = invocation.getArgument(2);
            callback.openCursorFailed(failure, invocation.getArgument(3));
            return null;
        }).when(ledgerMock).asyncOpenCursor(
                eq(PersistentReplicator.getReplicatorName(topic.getReplicatorPrefix(), remoteCluster)),
                any(InitialPosition.class), any(OpenCursorCallback.class), any());
    }

    @SuppressWarnings("unchecked")
    private void failManagedLedgerOpen(String topic, ManagedLedgerException failure) {
        doAnswer(invocation -> {
            ((OpenLedgerCallback) invocation.getArgument(2)).openLedgerFailed(failure, null);
            return null;
        }).when(managedLedgerFactory).asyncOpen(eq(TopicName.get(topic).getPersistenceNamingEncoding()),
                any(ManagedLedgerConfig.class), any(OpenLedgerCallback.class), any(Supplier.class), any());
    }

    @Test
    public void testSubscribeUnsubscribe() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();

        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        // 1. simple subscribe
        Future<Consumer> f1 = topic.subscribe(getSubscriptionOption(cmd));
        f1.get();

        // 2. duplicate subscribe
        CommandSubscribe cmd2 = new CommandSubscribe()
                .setConsumerId(2)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(2)
                .setSubType(SubType.Exclusive);
        Future<Consumer> f2 = topic.subscribe(getSubscriptionOption(cmd2));
        try {
            f2.get();
            fail("should fail with exception");
        } catch (ExecutionException ee) {
            // Expected
            assertTrue(ee.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }

        // 3. simple unsubscribe
        Future<Void> f3 = topic.unsubscribe(successSubName);
        f3.get();

        assertNull(topic.getSubscription(successSubName));
    }

    @Test
    public void testChangeSubscriptionType() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, "change-sub-type", cursorMock, false);

        Consumer consumer = new Consumer(sub, SubType.Exclusive, topic.getName(), 1, 0, "Cons1", true, serverCnx,
                "myrole-1", Collections.emptyMap(), false,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT), MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        sub.addConsumer(consumer);
        consumer.close();

        SubType previousSubType = SubType.Exclusive;
        for (SubType subType : List.of(SubType.Shared, SubType.Failover, SubType.Key_Shared,
                SubType.Exclusive)) {
            Dispatcher previousDispatcher = sub.getDispatcher();

            consumer = new Consumer(sub, subType, topic.getName(), 1, 0, "Cons1", true, serverCnx, "myrole-1",
                    Collections.emptyMap(), false,
                    new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT), MessageId.latest,
                    DEFAULT_CONSUMER_EPOCH);
            sub.addConsumer(consumer);

            assertTrue(sub.getDispatcher().isConsumerConnected());
            assertFalse(sub.getDispatcher().isClosed());
            assertEquals(sub.getDispatcher().getType(), subType);

            assertFalse(previousDispatcher.isConsumerConnected());
            assertTrue(previousDispatcher.isClosed());
            assertEquals(previousDispatcher.getType(), previousSubType);

            consumer.close();
            previousSubType = subType;
        }
    }

    @Test
    public void testConsumerCloseSchedulesCloseNotificationWhenRemoveFails() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, "sub-1", cursorMock, false);
        Consumer consumer = new Consumer(sub, SubType.Exclusive, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */,
                true, serverCnx, "myrole-1", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        sub.addConsumer(consumer);
        sub.removeConsumer(consumer);

        // The Exclusive dispatcher no longer has the consumer, so removeConsumer throws inside close()
        assertThrows(BrokerServiceException.ServerMetadataException.class, consumer::close);
        verify(serverCnx).scheduleNotifyConsumerClosed(consumer);
    }

    @Test
    public void testAddRemoveConsumer() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, "sub-1", cursorMock, false);

        // 1. simple add consumer
        Consumer consumer = new Consumer(sub, SubType.Exclusive, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */,
                true, serverCnx, "myrole-1", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        sub.addConsumer(consumer);
        assertTrue(sub.getDispatcher().isConsumerConnected());

        // 2. simple remove consumer
        sub.removeConsumer(consumer);
        assertFalse(sub.getDispatcher().isConsumerConnected());

        // 3. duplicate remove consumer
        try {
            sub.removeConsumer(consumer);
            fail("Should fail with ServerMetadataException");
        } catch (BrokerServiceException e) {
            assertTrue(e instanceof BrokerServiceException.ServerMetadataException);
        }
    }

    @Test
    public void testAddRemoveConsumerDurableCursor() throws Exception {
        doReturn(false).when(cursorMock).isDurable();

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, "non-durable-sub", cursorMock, false);

        Consumer consumer = new Consumer(sub, SubType.Exclusive, topic.getName(), 1, 0, "Cons1", true, serverCnx,
                "myrole-1", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);

        sub.addConsumer(consumer);
        assertFalse(sub.getDispatcher().isClosed());
        sub.removeConsumer(consumer);

        // The dispatcher is closed asynchronously
        for (int i = 0; i < 100; i++) {
            if (sub.getDispatcher().isClosed()) {
                break;
            }
            Thread.sleep(100);
        }
        assertTrue(sub.getDispatcher().isClosed());
    }

    @SuppressWarnings("unchecked")
    private void testMaxConsumersShared() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        assertEquals((int) topic.getHierarchyTopicPolicies().getMaxConsumerPerTopic().get(), 3);
        PersistentSubscription sub = new PersistentSubscription(topic, "sub-1", cursorMock, false);
        PersistentSubscription sub2 = new PersistentSubscription(topic, "sub-2", cursorMock, false);

        Method addConsumerToSubscription = AbstractTopic.class.getDeclaredMethod("addConsumerToSubscription",
                Subscription.class, Consumer.class);
        addConsumerToSubscription.setAccessible(true);

        // for count consumers on topic
        final var subscriptions = new ConcurrentHashMap<String, PersistentSubscription>();
        subscriptions.put("sub-1", sub);
        subscriptions.put("sub-2", sub2);
        Field field = topic.getClass().getDeclaredField("subscriptions");
        field.setAccessible(true);
        field.set(topic, subscriptions);

        // 1. add consumer1
        Consumer consumer = new Consumer(sub, SubType.Shared, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub, consumer);
        assertEquals(sub.getConsumers().size(), 1);

        // 2. add consumer2
        Consumer consumer2 = new Consumer(sub, SubType.Shared, topic.getName(), 2 /* consumer id */, 0,
                "Cons2"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub, consumer2);
        assertEquals(sub.getConsumers().size(), 2);

        // 3. add consumer3 but reach maxConsumersPerSubscription
        try {
            Consumer consumer3 = new Consumer(sub, SubType.Shared, topic.getName(), 3 /* consumer id */, 0,
                    "Cons3"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                    false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub, consumer3)).get();
            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }

        // check number of consumers on topic
        assertEquals(topic.getNumberOfConsumers(), 2);

        // 4. add consumer4 to sub2
        Consumer consumer4 = new Consumer(sub2, SubType.Shared, topic.getName(), 4 /* consumer id */, 0,
                "Cons4"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub2, consumer4);
        assertEquals(sub2.getConsumers().size(), 1);

        // check number of consumers on topic
        assertEquals(topic.getNumberOfConsumers(), 3);

        // 5. add consumer5 to sub2 but reach maxConsumersPerTopic
        try {
            Consumer consumer5 = new Consumer(sub2, SubType.Shared, topic.getName(), 5 /* consumer id */, 0,
                    "Cons5"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                    false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub2, consumer5)).get();
            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }
    }

    @Test
    public void testMaxConsumersSharedForBroker() throws Exception {
        // set max clients
        pulsarTestContext.getConfig().setMaxConsumersPerSubscription(2);
        pulsarTestContext.getConfig().setMaxConsumersPerTopic(3);
        testMaxConsumersShared();
    }

    @Test
    public void testMaxConsumersSharedForNamespace() throws Exception {
        // set max clients
        Policies policies = new Policies();
        policies.max_consumers_per_subscription = 2;
        policies.max_consumers_per_topic = 3;

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        policies);

        testMaxConsumersShared();
    }

    @SuppressWarnings("unchecked")
    private void testMaxConsumersFailover() throws Exception {

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        assertEquals((int) topic.getHierarchyTopicPolicies().getMaxConsumerPerTopic().get(), 3);
        PersistentSubscription sub = new PersistentSubscription(topic, "sub-1", cursorMock, false);
        PersistentSubscription sub2 = new PersistentSubscription(topic, "sub-2", cursorMock, false);

        Method addConsumerToSubscription = AbstractTopic.class.getDeclaredMethod("addConsumerToSubscription",
                Subscription.class, Consumer.class);
        addConsumerToSubscription.setAccessible(true);

        // for count consumers on topic
        final var subscriptions = new ConcurrentHashMap<String, PersistentSubscription>();
        subscriptions.put("sub-1", sub);
        subscriptions.put("sub-2", sub2);
        Field field = topic.getClass().getDeclaredField("subscriptions");
        field.setAccessible(true);
        field.set(topic, subscriptions);

        // 1. add consumer1
        Consumer consumer = new Consumer(sub, SubType.Failover, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub, consumer);
        assertEquals(sub.getConsumers().size(), 1);

        // 2. add consumer2
        Consumer consumer2 = new Consumer(sub, SubType.Failover, topic.getName(), 2 /* consumer id */, 0,
                "Cons2"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub, consumer2);
        assertEquals(sub.getConsumers().size(), 2);

        // 3. add consumer3 but reach maxConsumersPerSubscription
        try {
            Consumer consumer3 = new Consumer(sub, SubType.Failover, topic.getName(), 3 /* consumer id */, 0,
                    "Cons3"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                    false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub, consumer3)).get();
            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }

        // check number of consumers on topic
        assertEquals(topic.getNumberOfConsumers(), 2);

        // 4. add consumer4 to sub2
        Consumer consumer4 = new Consumer(sub2, SubType.Failover, topic.getName(), 4 /* consumer id */, 0,
                "Cons4"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, sub2, consumer4);
        assertEquals(sub2.getConsumers().size(), 1);

        // check number of consumers on topic
        assertEquals(topic.getNumberOfConsumers(), 3);

        // 5. add consumer5 to sub2 but reach maxConsumersPerTopic
        try {
            Consumer consumer5 = new Consumer(sub2, SubType.Failover, topic.getName(), 5 /* consumer id */, 0,
                    "Cons5"/* consumer name */, true, serverCnx, "myrole-1", Collections.emptyMap(),
                    false /* read compacted */, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub2, consumer5)).get();
            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }
    }

    @Test
    public void testMaxConsumersFailoverForBroker() throws Exception {
        // set max clients
        pulsarTestContext.getConfig().setMaxConsumersPerSubscription(2);
        pulsarTestContext.getConfig().setMaxConsumersPerTopic(3);

        testMaxConsumersFailover();
    }

    @Test
    public void testMaxConsumersFailoverForNamespace() throws Exception {
        // set max clients
        Policies policies = new Policies();
        policies.max_consumers_per_subscription = 2;
        policies.max_consumers_per_topic = 3;

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        policies);

        testMaxConsumersFailover();
    }

    private Consumer getMockedConsumerWithSpecificAddress(Topic topic, Subscription sub, long consumerId,
                                                          InetAddress address) {
        final String consumerNameBase = "consumer";
        final String role = "appid1";

        ServerCnx cnx = pulsarTestContext.createServerCnxSpy();
        doReturn(true).when(cnx).isActive();
        doReturn(true).when(cnx).isWritable();
        doReturn(new InetSocketAddress(address, 1234)).when(cnx).clientAddress();
        doReturn(address.getHostAddress()).when(cnx).clientSourceAddress();
        doReturn(new PulsarCommandSenderImpl(null, cnx, maxTopicListInFlightLimiter)).when(cnx).getCommandSender();
        stubServerCnxEventLoop(cnx);

        return new Consumer(sub, SubType.Shared, topic.getName(), consumerId, 0, consumerNameBase + consumerId, true,
                cnx, role, Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMaxSameAddressConsumers() throws Exception {
        // set max clients
        pulsarTestContext.getConfig().setMaxSameAddressConsumersPerTopic(2);

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub1 = new PersistentSubscription(topic, "sub1", cursorMock, false);
        PersistentSubscription sub2 = new PersistentSubscription(topic, "sub2", cursorMock, false);

        InetAddress address1 = InetAddress.getByName("127.0.0.1");
        InetAddress address2 = InetAddress.getByName("0.0.0.0");
        String ipAddress1 = address1.getHostAddress();
        String ipAddress2 = address2.getHostAddress();

        Method addConsumerToSubscription = AbstractTopic.class.getDeclaredMethod("addConsumerToSubscription",
                Subscription.class, Consumer.class);
        addConsumerToSubscription.setAccessible(true);

        // for count consumers on topic
        final var subscriptions = new ConcurrentHashMap<String, PersistentSubscription>();
        subscriptions.put("sub1", sub1);
        subscriptions.put("sub2", sub2);
        Field field = topic.getClass().getDeclaredField("subscriptions");
        field.setAccessible(true);
        field.set(topic, subscriptions);

        // 1. add consumer1 with ipAddress1 to sub1
        Consumer consumer1 = getMockedConsumerWithSpecificAddress(topic, sub1, 1, address1);
        ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub1, consumer1)).get();
        assertEquals(topic.getNumberOfConsumers(), 1);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 1);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 1);

        // 2. add consumer2 with ipAddress1 to sub2
        Consumer consumer2 = getMockedConsumerWithSpecificAddress(topic, sub2, 2, address1);
        ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub2, consumer2)).get();
        assertEquals(topic.getNumberOfConsumers(), 2);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 2);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 1);
        assertEquals(sub2.getNumberOfSameAddressConsumers(ipAddress1), 1);

        // 3. add consumer3 with ipAddress2 to sub1
        Consumer consumer3 = getMockedConsumerWithSpecificAddress(topic, sub1, 3, address2);
        ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub1, consumer3)).get();
        assertEquals(topic.getNumberOfConsumers(), 3);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 2);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress2), 1);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 1);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress2), 1);

        // 4. add consumer4 with ipAddress2 to sub2
        Consumer consumer4 = getMockedConsumerWithSpecificAddress(topic, sub2, 4, address2);
        ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub2, consumer4)).get();
        assertEquals(topic.getNumberOfConsumers(), 4);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 2);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress2), 2);
        assertEquals(sub2.getNumberOfSameAddressConsumers(ipAddress1), 1);
        assertEquals(sub2.getNumberOfSameAddressConsumers(ipAddress2), 1);

        // 5. add consumer5 with ipAddress1 to sub1 but reach maxSameAddressConsumersPerTopic
        try {
            Consumer consumer5 = getMockedConsumerWithSpecificAddress(topic, sub1, 5, address1);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub1, consumer5)).get();

            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }
        assertEquals(topic.getNumberOfConsumers(), 4);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 2);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 1);

        // 6. add consumer6 with ipAddress2 to sub2 but reach maxSameAddressConsumersPerTopic
        try {
            Consumer consumer6 = getMockedConsumerWithSpecificAddress(topic, sub2, 6, address2);
            ((CompletableFuture<Void>) addConsumerToSubscription.invoke(topic, sub2, consumer6)).get();
            fail("should have failed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
        }
        assertEquals(topic.getNumberOfConsumers(), 4);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress2), 2);
        assertEquals(sub2.getNumberOfSameAddressConsumers(ipAddress2), 1);

        // 7. remove consumer1 from sub1
        consumer1.close();
        assertEquals(topic.getNumberOfConsumers(), 3);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 1);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 0);

        // 8. add consumer7 with ipAddress1 to sub1
        Consumer consumer7 = getMockedConsumerWithSpecificAddress(topic, sub1, 7, address1);
        addConsumerToSubscription.invoke(topic, sub1, consumer7);
        assertEquals(topic.getNumberOfConsumers(), 4);
        assertEquals(topic.getNumberOfSameAddressConsumers(ipAddress1), 2);
        assertEquals(sub1.getNumberOfSameAddressConsumers(ipAddress1), 1);
    }

    @Test
    public void testUbsubscribeRaceConditions() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, "sub-1", cursorMock, false);
        Consumer consumer1 = new Consumer(sub, SubType.Exclusive, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */,
                true, serverCnx, "myrole-1", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        sub.addConsumer(consumer1);

        doAnswer(invocationOnMock -> {
            ((DeleteCursorCallback) invocationOnMock.getArguments()[1]).deleteCursorComplete(null);
            Thread.sleep(1000);
            return null;
        }).when(ledgerMock).asyncDeleteCursor(matches(".*success.*"), any(DeleteCursorCallback.class), any());

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();

        executor.submit(() -> {
            sub.doUnsubscribe(consumer1);
            return null;
        }).get();

        try {
            Thread.sleep(10); /* delay to ensure that the ubsubscribe gets executed first */
            sub.addConsumer(new Consumer(sub, SubType.Exclusive, topic.getName(), 2 /* consumer id */,
                    0, "Cons2"/* consumer name */, true, serverCnx,
                    "myrole-1", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                    DEFAULT_CONSUMER_EPOCH)).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof BrokerServiceException.SubscriptionFencedException);
        }
    }

    @Test
    public void testCloseTopic() throws Exception {
        // create topic
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();

        Field isFencedField = AbstractTopic.class.getDeclaredField("isFenced");
        isFencedField.setAccessible(true);
        Field isClosingOrDeletingField = PersistentTopic.class.getDeclaredField("isClosingOrDeleting");
        isClosingOrDeletingField.setAccessible(true);

        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));

        // 1. close topic
        topic.close().get();
        assertFalse(brokerService.getTopicReference(successTopicName).isPresent());
        assertTrue((boolean) isFencedField.get(topic));
        assertTrue((boolean) isClosingOrDeletingField.get(topic));

        // 2. publish message to closed topic
        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());
        final CountDownLatch latch = new CountDownLatch(1);
        topic.publishMessage(payload, (exception, ledgerId, entryId) -> {
            assertTrue(exception instanceof BrokerServiceException.TopicFencedException);
            latch.countDown();
        });
        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertTrue((boolean) isFencedField.get(topic));
        assertTrue((boolean) isClosingOrDeletingField.get(topic));
    }

    @Test
    public void testDeleteTopic() throws Exception {
        doReturn(CompletableFuture.completedFuture(null)).when(ledgerMock).asyncTruncate();

        // create topic
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();

        Field isFencedField = AbstractTopic.class.getDeclaredField("isFenced");
        isFencedField.setAccessible(true);
        Field isClosingOrDeletingField = PersistentTopic.class.getDeclaredField("isClosingOrDeleting");
        isClosingOrDeletingField.setAccessible(true);

        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));

        String role = "appid1";
        // 1. delete inactive topic
        topic.delete().get();
        assertFalse(brokerService.getTopicReference(successTopicName).isPresent());
        assertTrue((boolean) isFencedField.get(topic));
        assertTrue((boolean) isClosingOrDeletingField.get(topic));

        // 2. publish message to deleted topic
        ByteBuf payload = Unpooled.wrappedBuffer("content".getBytes());
        final CountDownLatch latch = new CountDownLatch(1);
        topic.publishMessage(payload, (exception, ledgerId, entryId) -> {
            assertTrue(exception instanceof BrokerServiceException.TopicFencedException);
            latch.countDown();
        });
        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertTrue((boolean) isFencedField.get(topic));
        assertTrue((boolean) isClosingOrDeletingField.get(topic));

        // 3. delete topic with producer
        topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(), true);
        topic.addProducer(producer, new CompletableFuture<>()).join();

        CompletableFuture<Void> cf = topic.delete();
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(cf::isDone);
        assertTrue(cf.isCompletedExceptionally());
        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));
        topic.removeProducer(producer);

        // 4. delete topic with subscriber
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f1 = topic.subscribe(getSubscriptionOption(cmd));
        f1.get();

        CompletableFuture<Void> cf2 = topic.delete();
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(cf2::isDone);
        assertTrue(cf2.isCompletedExceptionally());
        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));
        topic.unsubscribe(successSubName);
    }

    @Test
    public void testDeleteAndUnsubscribeTopic() throws Exception {
        // create topic
        final PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        topic.initialize().join();
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setRequestId(1)
                .setReadCompacted(false)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f1 = topic.subscribe(getSubscriptionOption(cmd));
        f1.get();

        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch counter = new CountDownLatch(2);
        final AtomicBoolean gotException = new AtomicBoolean(false);

        Thread deleter = new Thread(() -> {
            try {
                barrier.await();
                assertFalse(topic.delete().isCompletedExceptionally());
            } catch (Exception e) {
                e.printStackTrace();
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread unsubscriber = new Thread(() -> {
            try {
                barrier.await();

                // do topic unsubscribe
                topic.unsubscribe(successSubName);
            } catch (Exception e) {
                e.printStackTrace();
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        deleter.start();
        unsubscriber.start();

        counter.await();
        assertFalse(gotException.get());
    }

    @Test(enabled = false)
    public void testConcurrentTopicAndSubscriptionDelete() throws Exception {
        // create topic
        final PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f1 = topic.subscribe(getSubscriptionOption(cmd));

        f1.get();

        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch counter = new CountDownLatch(2);
        final AtomicBoolean gotException = new AtomicBoolean(false);

        Thread deleter = new Thread(() -> {
            try {
                barrier.await();
                // assertTrue(topic.unsubscribe(successSubName).isDone());
                Thread.sleep(5, 0);
                log.info().attr("outcomeIs", topic.delete().get()).log("deleter outcome is");
            } catch (Exception e) {
                e.printStackTrace();
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread unsubscriber = new Thread(() -> {
            try {
                barrier.await();
                // do subscription delete
                final var subscriptions = topic.getSubscriptions();
                PersistentSubscription ps = subscriptions.get(successSubName);
                // Thread.sleep(5,0);
                log.info().attr("outcomeIs", ps.doUnsubscribe(ps.getConsumers().get(0)).get())
                        .log("unsubscriber outcome is");
                // assertFalse(ps.delete().isCompletedExceptionally());
            } catch (Exception e) {
                e.printStackTrace();
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        deleter.start();
        unsubscriber.start();

        counter.await();
        assertFalse(gotException.get());
    }

    @Test
    public void testDeleteTopicRaceConditions() throws Exception {
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        topic.initialize().join();

        // override ledger deletion callback to slow down deletion
        doAnswer(invocationOnMock -> {
            Thread.sleep(1000);
            ((DeleteLedgerCallback) invocationOnMock.getArguments()[0]).deleteLedgerComplete(null);
            return null;
        }).when(ledgerMock).asyncDelete(any(DeleteLedgerCallback.class), any());

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();

        executor.submit(() -> {
            topic.delete();
            return null;
        }).get();

        try {
            String role = "appid1";
            Thread.sleep(10); /* delay to ensure that the delete gets executed first */
            Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                    role, false, null, SchemaVersion.Latest, 0, false, ProducerAccessMode.Shared, Optional.empty(),
                    true);
            topic.addProducer(producer, new CompletableFuture<>()).join();
            fail("Should have failed");
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), BrokerServiceException.TopicFencedException.class);
        }

        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f = topic.subscribe(getSubscriptionOption(cmd));
        try {
            f.get();
            fail("should have failed");
        } catch (ExecutionException ee) {
            assertTrue(ee.getCause() instanceof BrokerServiceException.TopicFencedException);
            // Expected
        }
    }

    @SuppressWarnings("unchecked")
    void setupMLAsyncCallbackMocks() {
        ledgerMock = ownMock(mock(ManagedLedger.class));
        cursorMock = ownMock(mock(ManagedCursorImpl.class));
        doReturn(ledgerMock).when(cursorMock).getManagedLedger();
        doReturn(0L).when(ledgerMock).getNumberOfEntries(any());
        final CompletableFuture<Void> closeFuture = new CompletableFuture<>();

        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn("mockCursor").when(cursorMock).getName();
        doReturn(true).when(cursorMock).isDurable();
        // doNothing().when(cursorMock).asyncClose(new CloseCallback() {
        doAnswer((Answer<Object>) invocationOnMock -> {
            // return closeFuture.get();
            return closeFuture.complete(null);
        })

                .when(cursorMock).asyncClose(new CloseCallback() {

                    @Override
                    public void closeComplete(Object ctx) {
                        log.info().attr("value", "mockCursor").log("[] Successfully closed cursor ledger");
                        closeFuture.complete(null);
                    }

                    @Override
                    public void closeFailed(ManagedLedgerException exception, Object ctx) {
                        // isFenced.set(false);

                        log.error().exception(exception).log("Error closing cursor for subscription");
                        closeFuture.completeExceptionally(new BrokerServiceException.PersistenceException(exception));
                    }
                }, null);

        // call openLedgerComplete with ledgerMock on ML factory asyncOpen
        doAnswer(invocationOnMock -> {
            ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock, null);
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // call openLedgerFailed on ML factory asyncOpen
        doAnswer(invocationOnMock -> {
            ((OpenLedgerCallback) invocationOnMock.getArguments()[2])
                    .openLedgerFailed(new ManagedLedgerException("Managed ledger failure"), null);
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*fail.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // call addComplete on ledger asyncAddEntry
        doAnswer(invocationOnMock -> {
            ((AddEntryCallback) invocationOnMock.getArguments()[2]).addComplete(PositionFactory.create(1, 1),
                    null,
                    invocationOnMock.getArguments()[3]);
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());

        // call openCursorComplete on cursor asyncOpen
        doAnswer(invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[2]).openCursorComplete(cursorMock, null);
            return null;
        }).when(ledgerMock)
                .asyncOpenCursor(matches(".*success.*"), any(InitialPosition.class), any(OpenCursorCallback.class),
                        any());

        doAnswer(invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[4]).openCursorComplete(cursorMock, null);
            return null;
        }).when(ledgerMock).asyncOpenCursor(matches(".*success.*"), any(InitialPosition.class), any(Map.class),
                any(Map.class), any(OpenCursorCallback.class), any());

        doAnswer(invocationOnMock -> {
            ((CloseCallback) invocationOnMock.getArguments()[0]).closeComplete(null);
            return null;
        }).when(ledgerMock).asyncClose(any(CloseCallback.class), any());

        // call deleteLedgerComplete on ledger asyncDelete
        doAnswer(invocationOnMock -> {
            ((DeleteLedgerCallback) invocationOnMock.getArguments()[0]).deleteLedgerComplete(null);
            return null;
        }).when(ledgerMock).asyncDelete(any(DeleteLedgerCallback.class), any());

        doAnswer(invocationOnMock -> {
            ((DeleteCursorCallback) invocationOnMock.getArguments()[1]).deleteCursorComplete(null);
            return null;
        }).when(ledgerMock).asyncDeleteCursor(matches(".*success.*"), any(DeleteCursorCallback.class), any());

        doAnswer((invokactionOnMock) -> {
            ((MarkDeleteCallback) invokactionOnMock.getArguments()[2])
                    .markDeleteComplete(invokactionOnMock.getArguments()[3]);
            return null;
        }).when(cursorMock).asyncMarkDelete(any(), any(), any(MarkDeleteCallback.class), any());
    }

    @Test
    public void testDeleteTopicDeleteOnMetadataStoreFailed() throws Exception {

        doReturn(CompletableFuture.completedFuture(null)).when(ledgerMock).asyncTruncate();

        // create topic
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();
        // Note: this test class does not actually create the namespace. It creates the topic without namespace
        // creation, so the following injected metadata-store path is never accessed because the namespace
        // replication-cluster policy does not include the current broker’s cluster. We add the missing namespace
        // policy here so the deletion flow reaches the injected path and the subsequent assertion is exercised.
        List<String> nsList = topic.getBrokerService().getPulsar().getPulsarResources().getTenantResources()
                .getListOfNamespaces("prop");
        assertFalse(nsList.contains(TopicName.get(successTopicName).getNamespace()));
        topic.topicPolicies.getReplicationClusters().updateNamespaceValue(
                Arrays.asList(topic.getBrokerService().getPulsar().getConfig().getClusterName()));

        Field isFencedField = AbstractTopic.class.getDeclaredField("isFenced");
        isFencedField.setAccessible(true);
        Field isClosingOrDeletingField = PersistentTopic.class.getDeclaredField("isClosingOrDeleting");
        isClosingOrDeletingField.setAccessible(true);

        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));

        metadataStore.failConditional(new MetadataStoreException("injected error"), (op, path) ->
                op == OperationType.EXISTS && path.equals("/admin/flags/policies-readonly"));
        try {
            topic.delete().get();
            fail();
        } catch (ExecutionException e) {
            final Throwable t = FutureUtil.unwrapCompletionException(e);
            assertTrue(t.getMessage().contains("injected error"));
        }
        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));

    }

    @Test
    public void testFailoverSubscription() throws Exception {
        PersistentTopic topic1 = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        CommandSubscribe cmd1 = new CommandSubscribe()
                .setConsumerId(1)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Failover);

        // 1. Subscribe with non partition topic
        topic1.initialize().join();
        Future<Consumer> f1 = topic1.subscribe(getSubscriptionOption(cmd1));
        f1.get();

        // 2. Subscribe with partition topic
        PersistentTopic topic2 = new PersistentTopic(successPartitionTopicName, ledgerMock, brokerService);

        CommandSubscribe cmd2 = new CommandSubscribe()
                .setConsumerId(1)
                .setConsumerName("C1")
                .setTopic(successPartitionTopicName)
                .setSubscription(successSubName)
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Failover);

        topic2.initialize();
        Future<Consumer> f2 = topic2.subscribe(getSubscriptionOption(cmd2));
        f2.get();

        // 3. Subscribe and create second consumer
        CommandSubscribe cmd3 = new CommandSubscribe()
                .setConsumerId(2)
                .setConsumerName("C2")
                .setTopic(successPartitionTopicName)
                .setSubscription(successSubName)
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Failover);

        Future<Consumer> f3 = topic2.subscribe(getSubscriptionOption(cmd3));
        f3.get();

        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerId(), 1);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerName(),
                "C1");
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(1).consumerId(), 2);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(1).consumerName(),
                "C2");

        // 4. Subscribe and create third duplicate consumer
        CommandSubscribe cmd4 = new CommandSubscribe()
                .setConsumerId(3)
                .setConsumerName("C1")
                .setTopic(successPartitionTopicName)
                .setSubscription(successSubName)
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Failover);

        Future<Consumer> f4 = topic2.subscribe(getSubscriptionOption(cmd4));
        f4.get();

        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerId(), 1);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerName(),
                "C1");
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(1).consumerId(), 3);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(1).consumerName(),
                "C1");
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(2).consumerId(), 2);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(2).consumerName(),
                "C2");

        // 5. Subscribe on partition topic with existing consumer id and different sub type
        CommandSubscribe cmd5 = new CommandSubscribe()
                .setConsumerId(2)
                .setConsumerName("C1")
                .setTopic(successPartitionTopicName)
                .setSubscription(successSubName)
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f5 = topic2.subscribe(getSubscriptionOption(cmd5));
        try {
            f5.get();
            fail("should fail with exception");
        } catch (ExecutionException ee) {
            // Expected
            assertTrue(ee.getCause() instanceof BrokerServiceException.SubscriptionBusyException);
        }

        // 6. Subscribe on partition topic with different sub name, type and different consumer id
        CommandSubscribe cmd6 = new CommandSubscribe()
                .setConsumerId(4)
                .setConsumerName("C3")
                .setTopic(successPartitionTopicName)
                .setSubscription(successSubName2)
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f6 = topic2.subscribe(getSubscriptionOption(cmd6));
        f6.get();

        // 7. unsubscribe exclusive sub
        Future<Void> f7 = topic2.unsubscribe(successSubName2);
        f7.get();

        assertNull(topic2.getSubscription(successSubName2));

        // 8. unsubscribe active consumer from shared sub.
        PersistentSubscription sub = topic2.getSubscription(successSubName);
        Consumer cons = sub.getDispatcher().getConsumers().get(0);
        sub.removeConsumer(cons);

        // Verify second consumer become active
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerId(), 3);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerName(),
                "C1");

        // 9. unsubscribe active consumer from shared sub.
        cons = sub.getDispatcher().getConsumers().get(0);
        sub.removeConsumer(cons);

        // Verify second consumer become active
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerId(), 2);
        assertEquals(
                topic2.getSubscription(successSubName).getDispatcher().getConsumers().get(0).consumerName(),
                "C2");

        // 10. unsubscribe shared sub
        Future<Void> f8 = topic2.unsubscribe(successSubName);
        f8.get();

        assertNull(topic2.getSubscription(successSubName));
    }

    private PulsarAdmin mockReplicationAdmin() {
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Topics topics = mock(Topics.class);
        doReturn(topics).when(admin).topics();
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(0))).when(topics)
                .getPartitionedTopicMetadataAsync(anyString());
        doReturn(CompletableFuture.completedFuture(null)).when(topics).createNonPartitionedTopicAsync(anyString());
        return admin;
    }

    /**
     * PersistentReplicator.removeReplicator doesn't remove replicator in atomic way and does in multiple step:
     * 1. Turn off replication.
     * <p>
     * 2. Broker will do two things:
     *   2-1. terminate replication.
     *   2-2. delete cursor that named "repl.x"
     * <p>
     * 3. remove the terminated replicator from "topic.replicators".
     * <p>
     *
     * Test:
     *  do: try to restart replicator producer before step-2-2 finish.
     *  verify: the replicator producer will not be started.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testAtomicReplicationRemoval() throws Exception {
        final String globalTopicName = "persistent://prop/ns-abc/successTopic";
        String localCluster = "local";
        String remoteCluster = "remote";
        final ManagedLedger ledgerMock = ownMock(mock(ManagedLedger.class));
        doNothing().when(ledgerMock).asyncDeleteCursor(any(), any(), any());
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();

        PersistentTopic topic = new PersistentTopic(globalTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        String remoteReplicatorName = topic.getReplicatorPrefix() + "." + remoteCluster;
        final var replicatorMap = topic.getReplicators();

        ManagedCursor cursor = ownMock(mock(ManagedCursorImpl.class));
        doReturn(remoteCluster).when(cursor).getName();
        PulsarClientImpl pulsarClientMock = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(pulsarClientMock.getCnxPool()).thenReturn(connectionPool);
        when(pulsarClientMock.newProducer(any())).thenAnswer(
                invocation -> {
                    @SuppressWarnings("rawtypes")                    ProducerBuilderImpl producerBuilder =
                            new ProducerBuilderImpl(pulsarClientMock, invocation.getArgument(0)) {
                                @Override
                                public CompletableFuture<org.apache.pulsar.client.api.Producer> createAsync() {
                                    return CompletableFuture.completedFuture(
                                            mock(org.apache.pulsar.client.api.Producer.class));
                                }
                            };
                    return producerBuilder;
                });
        brokerService.getReplicationClients().put(remoteCluster, pulsarClientMock);

        @Cleanup
        PulsarAdmin admin = mockReplicationAdmin();
        PulsarService pulsar = brokerService.getPulsar();
        doReturn(admin).when(pulsar).getAdminClient();
        brokerService.getClusterAdmins().put(remoteCluster, admin);
        Optional<ClusterData> clusterData = brokerService.pulsar().getPulsarResources().getClusterResources()
                .getCluster(remoteCluster);
        PersistentReplicator replicator = ownMock(spy(
                new GeoPersistentReplicator(topic, cursor, localCluster, remoteCluster, brokerService,
                        (PulsarClientImpl) brokerService.getReplicationClient(remoteCluster, clusterData),
                        brokerService.getClusterPulsarAdmin(remoteCluster, clusterData))));
        replicatorMap.put(remoteReplicatorName, replicator);

        // step-1 remove replicator : it will disconnect the producer but it will wait for callback to be completed
        Method removeMethod = PersistentTopic.class.getDeclaredMethod("removeReplicator", String.class);
        removeMethod.setAccessible(true);
        removeMethod.invoke(topic, remoteReplicatorName);

        // step-2 now, policies doesn't have removed replication cluster so, it should not invoke "startProducer" of the
        // replicator
        // try to start replicator again
        Awaitility.await().untilAsserted(() -> {
            assertEquals(replicator.getState(), AbstractReplicator.State.Terminated);
        });
        replicator.startProducer();
        Thread.sleep(10_000);
        // verify: replicator.startProducer is not invoked
        assertEquals(replicator.getState(), AbstractReplicator.State.Terminated);
        assertFalse(replicator.isConnected());

        // step-3 : complete the callback to remove replicator from the list
        ArgumentCaptor<DeleteCursorCallback> captor = ArgumentCaptor.forClass(DeleteCursorCallback.class);
        Mockito.verify(ledgerMock).asyncDeleteCursor(any(), captor.capture(), any());
        DeleteCursorCallback callback = captor.getValue();
        callback.deleteCursorComplete(null);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testClosingReplicationProducerTwice() throws Exception {
        final String globalTopicName = "persistent://prop/ns/testClosingReplicationProducerTwice";
        String localCluster = "local";
        String remoteCluster = "remote";
        final ManagedLedger ledgerMock = ownMock(mock(ManagedLedger.class));
        doNothing().when(ledgerMock).asyncDeleteCursor(any(), any(), any());
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();

        PersistentTopic topic = new PersistentTopic(globalTopicName, ledgerMock, brokerService);

        PulsarService pulsar = pulsarTestContext.getPulsarService();
        final URL brokerUrl = URI.create(
                "http://" + pulsar.getAdvertisedAddress() + ":" + pulsar.getConfiguration().getBrokerServicePort()
                        .get()).toURL();
        @Cleanup
        PulsarClient client = spy(PulsarClient.builder().serviceUrl(brokerUrl.toString()).build());
        PulsarClientImpl clientImpl = (PulsarClientImpl) client;
        doReturn(new CompletableFuture<Producer>()).when(clientImpl)
                .createProducerAsync(any(ProducerConfigurationData.class), any(Schema.class));

        ManagedCursor cursor = ownMock(mock(ManagedCursorImpl.class));
        doReturn(remoteCluster).when(cursor).getName();
        brokerService.getReplicationClients().put(remoteCluster, client);

        @Cleanup
        PulsarAdmin admin = mockReplicationAdmin();
        doReturn(admin).when(pulsar).getAdminClient();
        brokerService.getClusterAdmins().put(remoteCluster, admin);
        Optional<ClusterData> clusterData = brokerService.pulsar().getPulsarResources().getClusterResources()
                .getCluster(remoteCluster);
        PersistentReplicator replicator = new GeoPersistentReplicator(topic, cursor, localCluster, remoteCluster,
                brokerService, (PulsarClientImpl) brokerService.getReplicationClient(remoteCluster, clusterData),
                brokerService.getClusterPulsarAdmin(remoteCluster, clusterData));

        // PersistentReplicator constructor calls startProducer()
        verify(clientImpl)
                .createProducerAsync(
                        any(ProducerConfigurationData.class),
                        any(), eq(null)
                );

        replicator.terminate();
        replicator.terminate();

        replicator.startProducer();

        verify(clientImpl, Mockito.times(1)).createProducerAsync(any(), any(), any());
    }

    @Test
    public void testCompactorSubscription() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        CompactedTopic compactedTopic = mock(CompactedTopic.class);
        CompactedTopicContext compactedTopicContext = mock(CompactedTopicContext.class);
        LedgerHandle ledgerHandle = mock(LedgerHandle.class);
        when(compactedTopicContext.getLedger()).thenReturn(ledgerHandle);
        when(compactedTopic.newCompactedLedger(any(Position.class), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(compactedTopicContext));
        PersistentSubscription sub = new PulsarCompactorSubscription(topic, compactedTopic,
                Compactor.COMPACTION_SUBSCRIPTION,
                cursorMock);
        Position position = PositionFactory.create(1, 1);
        long ledgerId = 0xc0bfefeL;
        sub.acknowledgeMessageAsync(Collections.singletonList(position), AckType.Cumulative,
                Map.of(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, ledgerId)).join();
        verify(compactedTopic, Mockito.times(1)).newCompactedLedger(position, ledgerId);
    }

    private static CompactedTopicContext mockCompactedTopicContext(long ledgerId) {
        LedgerHandle ledgerHandle = mock(LedgerHandle.class);
        when(ledgerHandle.getId()).thenReturn(ledgerId);
        CompactedTopicContext context = mock(CompactedTopicContext.class);
        when(context.getLedger()).thenReturn(ledgerHandle);
        return context;
    }

    @Test
    public void testCompactorSubscriptionKeepsLedgerStoredByOverlappingAck() {
        List<MarkDeleteCallback> markDeletes = new ArrayList<>();
        doAnswer(invocation -> markDeletes.add(invocation.getArgument(2)))
                .when(cursorMock).asyncMarkDelete(any(), any(), any(MarkDeleteCallback.class), any());
        // Each acknowledgment replaces the ledger of the one before it. Ledger 1 is the one stored at first.
        CompactedTopic compactedTopic = mock(CompactedTopic.class);
        for (long ledgerId = 2; ledgerId <= 4; ledgerId++) {
            CompactedTopicContext previousContext = mockCompactedTopicContext(ledgerId - 1);
            when(compactedTopic.newCompactedLedger(any(Position.class), eq(ledgerId)))
                    .thenReturn(CompletableFuture.completedFuture(previousContext));
        }
        PersistentSubscription sub = new PulsarCompactorSubscription(
                new PersistentTopic(successTopicName, ledgerMock, brokerService), compactedTopic,
                Compactor.COMPACTION_SUBSCRIPTION, cursorMock);

        // The mark-delete of ledger 3 fails while the one of ledger 2 is still being persisted
        sub.acknowledgeMessageAsync(List.of(PositionFactory.create(1, 2)), AckType.Cumulative,
                Map.of(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, 2L));
        sub.acknowledgeMessageAsync(List.of(PositionFactory.create(1, 3)), AckType.Cumulative,
                Map.of(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, 3L));
        markDeletes.get(1).markDeleteFailed(new ManagedLedgerException("injected"), null);
        doReturn(PositionFactory.create(1, 2)).when(cursorMock).getPersistentMarkDeletedPosition();
        markDeletes.get(0).markDeleteComplete(null);
        verify(compactedTopic).deleteCompactedLedger(1);
        verify(compactedTopic, never()).deleteCompactedLedger(2);

        sub.acknowledgeMessageAsync(List.of(PositionFactory.create(1, 4)), AckType.Cumulative,
                Map.of(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, 4L));
        doReturn(PositionFactory.create(1, 4)).when(cursorMock).getPersistentMarkDeletedPosition();
        markDeletes.get(2).markDeleteComplete(null);
        verify(compactedTopic).deleteCompactedLedger(2);
        verify(compactedTopic).deleteCompactedLedger(3);
        verify(compactedTopic, never()).deleteCompactedLedger(4);
    }

    @Test
    public void testCompactorSubscriptionCannotBeReplicated() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PulsarCompactorSubscription(topic, mock(CompactedTopic.class),
                Compactor.COMPACTION_SUBSCRIPTION, cursorMock);
        doReturn(true).when(cursorMock).putProperty(anyString(), anyLong());
        doReturn(true).when(cursorMock).removeProperty(anyString());

        assertFalse(sub.setReplicated(true));
        assertFalse(sub.isReplicated());
        verify(cursorMock, Mockito.never()).putProperty(anyString(), anyLong());

        // Disabling still works, so a replicated status that was set before can be removed
        assertTrue(sub.setReplicated(false));
    }

    @Test
    public void testNonDurableSubscriptionCannotBeReplicated() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub = new PersistentSubscription(topic, successSubName, cursorMock, false);
        doReturn(false).when(cursorMock).isDurable();
        doReturn(true).when(cursorMock).putProperty(anyString(), anyLong());
        doReturn(true).when(cursorMock).removeProperty(anyString());

        assertThat(sub.setReplicated(true)).as("result of enabling the replicated status").isFalse();
        assertThat(sub.isReplicated()).as("replicated status").isFalse();
        assertThat(sub.getReplicatedControlled()).as("requested replicated status").isFalse();
        verify(cursorMock, Mockito.never()).putProperty(anyString(), anyLong());

        assertThat(sub.setReplicated(false)).as("result of disabling the replicated status").isTrue();
    }

    @Test
    public void testCompactorSubscriptionUpdatedOnInit() {
        long ledgerId = 0xc0bfefeL;
        Map<String, Long> properties = Map.of(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, ledgerId);
        Position position = PositionFactory.create(1, 1);

        doAnswer((invokactionOnMock) -> properties).when(cursorMock).getProperties();
        doAnswer((invokactionOnMock) -> position).when(cursorMock).getMarkDeletedPosition();

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        CompactedTopic compactedTopic = mock(CompactedTopic.class);
        when(compactedTopic.newCompactedLedger(any(Position.class), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
        new PulsarCompactorSubscription(topic, compactedTopic, Compactor.COMPACTION_SUBSCRIPTION, cursorMock);
        verify(compactedTopic, Mockito.times(1)).newCompactedLedger(position, ledgerId);
    }

    @Test
    public void testCompactionTriggeredAfterThresholdFirstInvocation() throws Exception {
        CompletableFuture<Long> compactPromise = new CompletableFuture<>();
        Compactor compactor = ((PulsarCompactionServiceFactory) pulsarTestContext.getPulsarService()
                .getCompactionServiceFactory()).getCompactor();
        doReturn(compactPromise).when(compactor).compact(anyString());

        Policies policies = new Policies();
        policies.compaction_threshold = 1L;

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        policies);

        PersistentTopic topic = ownMock(Mockito.spy(new PersistentTopic(successTopicName, ledgerMock, brokerService)));
        topic.initialize().get();
        doAnswer(invocationOnMock -> {
            topic.triggerCompaction();
            return CompletableFuture.completedFuture(null);
        }).when(topic).triggerCompactionWithCheckHasMoreMessages();

        topic.checkCompaction();

        verify(topic, times(0)).triggerCompactionWithCheckHasMoreMessages();

        doReturn(10L).when(ledgerMock).getTotalSize();
        doReturn(10L).when(ledgerMock).getEstimatedBacklogSize();

        topic.checkCompaction();
        verify(topic, times(1)).triggerCompactionWithCheckHasMoreMessages();

        // run a second time, shouldn't run again because already running
        topic.checkCompaction();
        verify(topic, times(1)).triggerCompactionWithCheckHasMoreMessages();
    }

    @Test
    public void testCompactionTriggeredAfterThresholdSecondInvocation() throws Exception {
        CompletableFuture<Long> compactPromise = new CompletableFuture<>();
        Compactor compactor = ((PulsarCompactionServiceFactory) pulsarTestContext.getPulsarService()
                .getCompactionServiceFactory()).getCompactor();
        doReturn(compactPromise).when(compactor).compact(anyString());

        ManagedCursor subCursor = ownMock(mock(ManagedCursor.class));
        doReturn(List.of(subCursor)).when(ledgerMock).getCursors();
        doReturn(Compactor.COMPACTION_SUBSCRIPTION).when(subCursor).getName();

        Policies policies = new Policies();
        policies.compaction_threshold = 1L;

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        policies);

        PersistentTopic topic = ownMock(Mockito.spy(new PersistentTopic(successTopicName, ledgerMock, brokerService)));
        topic.initialize().get();
        doAnswer(invocationOnMock -> {
            topic.triggerCompaction();
            return CompletableFuture.completedFuture(null);
        }).when(topic).triggerCompactionWithCheckHasMoreMessages();

        topic.checkCompaction();

        verify(topic, times(0)).triggerCompactionWithCheckHasMoreMessages();

        doReturn(10L).when(subCursor).getEstimatedSizeSinceMarkDeletePosition();

        topic.checkCompaction();
        verify(topic, times(1)).triggerCompactionWithCheckHasMoreMessages();

        // run a second time, shouldn't run again because already running
        topic.checkCompaction();
        verify(topic, times(1)).triggerCompactionWithCheckHasMoreMessages();
    }

    @Test
    public void testCompactionDisabledWithZeroThreshold() throws Exception {
        CompletableFuture<Long> compactPromise = new CompletableFuture<>();
        Compactor compactor = ((PulsarCompactionServiceFactory) pulsarTestContext.getPulsarService()
                .getCompactionServiceFactory()).getCompactor();
        doReturn(compactPromise).when(compactor).compact(anyString());

        Policies policies = new Policies();
        policies.compaction_threshold = 0L;

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        policies);

        doReturn(1000L).when(ledgerMock).getEstimatedBacklogSize();

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().get();
        topic.checkCompaction();
        verify(compactor, times(0)).compact(anyString());
    }

    @Test
    public void testBacklogCursor() throws Exception {
        int backloggedThreshold = 10;
        pulsarTestContext.getConfig().setManagedLedgerCursorBackloggedThreshold(backloggedThreshold);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cache_backlog_ledger");
        // Disable cache eviction by expected read count so that checkBackloggedCursors
        // actually deactivates cursors based on backlog threshold.
        ledger.getConfig().setCacheEvictionByExpectedReadCount(false);
        PersistentTopic topic = new PersistentTopic(successTopicName, ledger, brokerService);

        // STEP1: prepare cursors
        // Open cursor1, add it into activeCursor-container and add it into subscription consumer list
        ManagedCursor cursor1 = ledger.openCursor("c1");
        PersistentSubscription sub1 = new PersistentSubscription(topic, "sub-1", cursor1, false);
        Consumer consumer1 = new Consumer(sub1, SubType.Exclusive, topic.getName(), 1 /* consumer id */, 0,
                "Cons1"/* consumer name */,
                true, serverCnx, "myrole-1", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        topic.getSubscriptions().put(Codec.decode(cursor1.getName()), sub1);
        sub1.addConsumer(consumer1);
        // Open cursor2, add it into activeCursor-container and add it into subscription consumer list
        ManagedCursor cursor2 = ledger.openCursor("c2");
        PersistentSubscription sub2 = new PersistentSubscription(topic, "sub-2", cursor2, false);
        Consumer consumer2 = new Consumer(sub2, SubType.Exclusive, topic.getName(), 2 /* consumer id */, 0,
                "Cons2"/* consumer name */,
                true, serverCnx, "myrole-2", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        topic.getSubscriptions().put(Codec.decode(cursor2.getName()), sub2);
        sub2.addConsumer(consumer2);
        // Open cursor3, add it into activeCursor-container and do not add it into subscription consumer list
        ManagedCursor cursor3 = ledger.openCursor("c3");
        PersistentSubscription sub3 = new PersistentSubscription(topic, "sub-3", cursor3, false);
        Consumer consumer3 = new Consumer(sub2, SubType.Exclusive, topic.getName(), 3 /* consumer id */, 0,
                "Cons2"/* consumer name */,
                true, serverCnx, "myrole-3", Collections.emptyMap(), false /* read compacted */, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
        topic.getSubscriptions().put(Codec.decode(cursor3.getName()), sub3);

        // Case1: cursors are active as haven't started deactivateBacklogCursor scan
        assertTrue(cursor1.isActive());
        assertTrue(cursor2.isActive());
        assertTrue(cursor3.isActive());

        // deactivate cursor which consumer list is empty
        topic.checkBackloggedCursors();

        // Case2: cursor3 change to be inactive as it does not include consumer
        assertTrue(cursor1.isActive());
        assertTrue(cursor2.isActive());
        assertFalse(cursor3.isActive());

        // Write messages to ledger
        CountDownLatch latch = new CountDownLatch(backloggedThreshold + 1);
        for (int i = 0; i < backloggedThreshold + 1; i++) {
            String content = "entry"; // 5 bytes
            ByteBuf entry = getMessageWithMetadata(content.getBytes());
            ledger.asyncAddEntry(entry, new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    latch.countDown();
                    entry.release();
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    latch.countDown();
                    entry.release();
                }

            }, null);
        }
        latch.await();

        assertTrue(cursor1.isActive());
        assertTrue(cursor2.isActive());
        assertFalse(cursor3.isActive());

        // deactivate backlog cursors
        topic.checkBackloggedCursors();

        // Case3: cursor1 and cursor2 change to be inactive because of the backlog
        assertFalse(cursor1.isActive());
        assertFalse(cursor2.isActive());
        assertFalse(cursor3.isActive());

        // read entries so, cursor1 reaches maxBacklog threshold again to be active again
        List<Entry> entries1 = cursor1.readEntries(50);
        for (Entry entry : entries1) {
            log.info().attr("entryPosition", entry.getPosition()).attr("value", new String(entry.getData()))
                    .log("Read entry. Position= Content=''");
            entry.release();
        }
        List<Entry> entries3 = cursor3.readEntries(50);
        for (Entry entry : entries3) {
            log.info().attr("entryPosition", entry.getPosition()).attr("value", new String(entry.getData()))
                    .log("Read entry. Position= Content=''");
            entry.release();
        }

        // activate cursors which caught up maxbacklog threshold
        topic.checkBackloggedCursors();

        // Case4:
        // cursor1 has consumed messages so, under maxBacklog threshold => active
        assertTrue(cursor1.isActive());
        // cursor2 has not consumed messages so, above maxBacklog threshold => inactive
        assertFalse(cursor2.isActive());
        // cursor3 has not consumer so do not change to active
        assertFalse(cursor3.isActive());

        // add consumer to sub3 and read entries
        sub3.addConsumer(consumer3);
        entries3 = cursor3.readEntries(50);
        for (Entry entry : entries3) {
            log.info().attr("entryPosition", entry.getPosition()).attr("value", new String(entry.getData()))
                    .log("Read entry. Position= Content=''");
            entry.release();
        }

        topic.checkBackloggedCursors();
        // Case5: cursor3 has consumer so change to active
        assertTrue(cursor3.isActive());
    }

    @Test
    public void testCheckInactiveSubscriptions() throws Exception {
        pulsarTestContext.getConfig().setSubscriptionExpirationTimeMinutes(5);
        pulsarTestContext.getConfig().setAdditionalSystemCursorNames(Set.of("additionalSystemCursor"));
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        final var subscriptions = new ConcurrentHashMap<String, PersistentSubscription>();
        // This subscription is connected by consumer.
        PersistentSubscription nonDeletableSubscription1 =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentSubscription.class, topic,
                        "nonDeletableSubscription1", cursorMock, false));
        subscriptions.put(nonDeletableSubscription1.getName(), nonDeletableSubscription1);
        // This subscription is not connected by consumer.
        PersistentSubscription deletableSubscription1 =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentSubscription.class, topic,
                        "deletableSubscription1", cursorMock, false));
        subscriptions.put(deletableSubscription1.getName(), deletableSubscription1);
        // This subscription is replicated.
        PersistentSubscription nonDeletableSubscription2 =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentSubscription.class, topic,
                        "nonDeletableSubscription2", cursorMock, true));
        subscriptions.put(nonDeletableSubscription2.getName(), nonDeletableSubscription2);
        // This subscription is an additional system cursor.
        PersistentSubscription nonDeletableSubscription3 =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(PersistentSubscription.class, topic,
                        "additionalSystemCursor", cursorMock, false));
        subscriptions.put(nonDeletableSubscription3.getName(), nonDeletableSubscription3);

        Field field = topic.getClass().getDeclaredField("subscriptions");
        field.setAccessible(true);
        field.set(topic, subscriptions);

        Method addConsumerToSubscription = AbstractTopic.class.getDeclaredMethod("addConsumerToSubscription",
                Subscription.class, Consumer.class);
        addConsumerToSubscription.setAccessible(true);

        Consumer consumer = new Consumer(nonDeletableSubscription1, SubType.Shared, topic.getName(), 1, 0, "consumer1",
                true, serverCnx, "app1", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        addConsumerToSubscription.invoke(topic, nonDeletableSubscription1, consumer);

        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(),
                        new Policies());

        doReturn(System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(6)).when(cursorMock).getLastActive();

        topic.checkInactiveSubscriptions();

        verify(nonDeletableSubscription1, times(0)).delete();
        verify(deletableSubscription1, times(1)).delete();
        verify(nonDeletableSubscription2, times(0)).delete();
        verify(nonDeletableSubscription3, times(0)).delete();
    }

    @Test
    public void testTopicFencingTimeout() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);

        Method fence = PersistentTopic.class.getDeclaredMethod("fence");
        fence.setAccessible(true);
        Method unfence = PersistentTopic.class.getDeclaredMethod("unfence");
        unfence.setAccessible(true);

        Field fencedTopicMonitoringTaskField = PersistentTopic.class.getDeclaredField("fencedTopicMonitoringTask");
        fencedTopicMonitoringTaskField.setAccessible(true);
        Field isFencedField = AbstractTopic.class.getDeclaredField("isFenced");
        isFencedField.setAccessible(true);
        Field isClosingOrDeletingField = PersistentTopic.class.getDeclaredField("isClosingOrDeleting");
        isClosingOrDeletingField.setAccessible(true);

        pulsarTestContext.getConfig().setTopicFencingTimeoutSeconds(10);
        fence.invoke(topic);
        unfence.invoke(topic);
        ScheduledFuture<?> fencedTopicMonitoringTask = (ScheduledFuture<?>) fencedTopicMonitoringTaskField.get(topic);
        assertTrue(fencedTopicMonitoringTask.isDone());
        assertTrue(fencedTopicMonitoringTask.isCancelled());
        assertFalse((boolean) isFencedField.get(topic));
        assertFalse((boolean) isClosingOrDeletingField.get(topic));

        pulsarTestContext.getConfig().setTopicFencingTimeoutSeconds(1);
        fence.invoke(topic);
        Thread.sleep(2000);
        fencedTopicMonitoringTask = (ScheduledFuture<?>) fencedTopicMonitoringTaskField.get(topic);
        assertTrue(fencedTopicMonitoringTask.isDone());
        assertFalse(fencedTopicMonitoringTask.isCancelled());
        assertTrue((boolean) isFencedField.get(topic));
        assertTrue((boolean) isClosingOrDeletingField.get(topic));
    }

    @Test
    public void testTopicCloseFencingTimeout() throws Exception {
        pulsarTestContext.getConfig().setTopicFencingTimeoutSeconds(10);
        Method fence = PersistentTopic.class.getDeclaredMethod("fence");
        fence.setAccessible(true);
        Field fencedTopicMonitoringTaskField = PersistentTopic.class.getDeclaredField("fencedTopicMonitoringTask");
        fencedTopicMonitoringTaskField.setAccessible(true);

        // create topic
        PersistentTopic topic = (PersistentTopic) brokerService.getOrCreateTopic(successTopicName).get();

        // fence topic to init fencedTopicMonitoringTask
        fence.invoke(topic);

        // close topic
        topic.close().get();
        assertFalse(brokerService.getTopicReference(successTopicName).isPresent());
        ScheduledFuture<?> fencedTopicMonitoringTask = (ScheduledFuture<?>) fencedTopicMonitoringTaskField.get(topic);
        assertTrue(fencedTopicMonitoringTask.isDone());
        assertTrue(fencedTopicMonitoringTask.isCancelled());
    }

    @Test
    public void testGetDurableSubscription() throws Exception {
        ManagedLedger mockLedger = ownMock(mock(ManagedLedger.class));
        doReturn(new ManagedLedgerConfig()).when(mockLedger).getConfig();
        ManagedCursor mockCursor = ownMock(mock(ManagedCursorImpl.class));
        Position mockPosition = mock(Position.class);
        doReturn("test").when(mockCursor).getName();
        doReturn(true).when(mockCursor).isDurable();
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((AsyncCallbacks.FindEntryCallback) invocationOnMock.getArguments()[2]).findEntryComplete(mockPosition,
                    invocationOnMock.getArguments()[3]);
            return null;
        }).when(mockCursor).asyncFindNewestMatching(any(), any(), any(), any());
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((AsyncCallbacks.ResetCursorCallback) invocationOnMock.getArguments()[1]).resetComplete(null);
            return null;
        }).when(mockCursor).asyncResetCursor(any(), anyBoolean(), any());
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((DeleteCursorCallback) invocationOnMock.getArguments()[1]).deleteCursorComplete(null);
            return null;
        }).when(mockLedger).asyncDeleteCursor(matches(".*success.*"), any(DeleteCursorCallback.class), any());
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[4]).openCursorComplete(mockCursor, null);
            return null;
        }).when(mockLedger).asyncOpenCursor(any(), any(), any(), any(), any(), any());
        PersistentTopic topic = new PersistentTopic(successTopicName, mockLedger, brokerService);
        topic.initialize().join();

        CommandSubscribe cmd = new CommandSubscribe()
                .setConsumerId(1)
                .setDurable(true)
                .setStartMessageRollbackDurationSec(60)
                .setTopic(successTopicName)
                .setSubscription(successSubName)
                .setConsumerName("consumer-name")
                .setReadCompacted(false)
                .setRequestId(1)
                .setSubType(SubType.Exclusive);

        Future<Consumer> f1 = topic.subscribe(getSubscriptionOption(cmd));
        f1.get();

        Future<Void> f2 = topic.unsubscribe(successSubName);
        f2.get();
    }

    @Test
    public void testDisconnectProducer() {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        String role = "appid1";
        Producer producer = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), true);
        assertFalse(producer.isDisconnecting());
        // Disconnect the producer multiple times.
        producer.disconnect();
        producer.disconnect();
        verify(serverCnx).execute(any());
    }

    @Test
    public void testKeySharedMetadataExposedToStats() throws Exception {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        PersistentSubscription sub1 = new PersistentSubscription(topic, "key-shared-stats1", cursorMock, false);
        PersistentSubscription sub2 = new PersistentSubscription(topic, "key-shared-stats2", cursorMock, false);
        PersistentSubscription sub3 = new PersistentSubscription(topic, "key-shared-stats3", cursorMock, false);

        Consumer consumer1 = new Consumer(sub1, SubType.Key_Shared, topic.getName(), 1, 0, "Cons1", true, serverCnx,
                "myrole-1", Collections.emptyMap(), false,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT).setAllowOutOfOrderDelivery(false),
                MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        sub1.addConsumer(consumer1);
        consumer1.close();

        CompletableFuture<SubscriptionStatsImpl> stats1Async =
                sub1.getStatsAsync(new GetStatsOptions(false, false, false, false, false));
        assertThat(stats1Async).succeedsWithin(Duration.ofSeconds(3))
                .matches(stats1 -> {
                    assertEquals(stats1.keySharedMode, "AUTO_SPLIT");
                    assertFalse(stats1.allowOutOfOrderDelivery);
                    return true;
                });

        Consumer consumer2 = new Consumer(sub2, SubType.Key_Shared, topic.getName(), 2, 0, "Cons2", true, serverCnx,
                "myrole-1", Collections.emptyMap(), false,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT).setAllowOutOfOrderDelivery(true),
                MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        sub2.addConsumer(consumer2);
        consumer2.close();

        CompletableFuture<SubscriptionStatsImpl> stats2Async =
                sub2.getStatsAsync(new GetStatsOptions(false, false, false, false, false));
        assertThat(stats2Async).succeedsWithin(Duration.ofSeconds(3))
                .matches(stats2 -> {
                    assertEquals(stats2.keySharedMode, "AUTO_SPLIT");
                    assertTrue(stats2.allowOutOfOrderDelivery);
                    return true;
                });

        KeySharedMeta ksm = new KeySharedMeta().setKeySharedMode(KeySharedMode.STICKY)
                .setAllowOutOfOrderDelivery(false);
        ksm.addHashRange().setStart(0).setEnd(65535);
        Consumer consumer3 = new Consumer(sub3, SubType.Key_Shared, topic.getName(), 3, 0, "Cons3", true, serverCnx,
                "myrole-1", Collections.emptyMap(), false, ksm, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
        sub3.addConsumer(consumer3);
        consumer3.close();

        CompletableFuture<SubscriptionStatsImpl> stats3Async = sub3.getStatsAsync(
                new GetStatsOptions(false, false, false, false, false));
        assertThat(stats3Async).succeedsWithin(Duration.ofSeconds(3))
                .matches(stats3 -> {
                    assertEquals(stats3.keySharedMode, "STICKY");
                    assertFalse(stats3.allowOutOfOrderDelivery);
                    return true;
                });
    }

    private ByteBuf getMessageWithMetadata(byte[] data) {
        MessageMetadata messageData = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("prod-name")
                .setSequenceId(0);
        ByteBuf payload = Unpooled.wrappedBuffer(data, 0, data.length);

        int msgMetadataSize = messageData.getSerializedSize();
        int headersSize = 4 + msgMetadataSize;
        ByteBuf headers = PulsarByteBufAllocator.DEFAULT.buffer(headersSize, headersSize);
        headers.writeInt(msgMetadataSize);
        messageData.writeTo(headers);
        return ByteBufPair.coalesce(ByteBufPair.get(headers, payload));
    }

    @Test
    public void testGetReplicationClusters() throws MetadataStoreException {
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        assertEquals(topic.getHierarchyTopicPolicies().getReplicationClusters().get(), Collections.emptyList());

        Policies policies = new Policies();
        Set<String> namespaceClusters = new HashSet<>();
        namespaceClusters.add("namespace-cluster");
        policies.replication_clusters = namespaceClusters;
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(successTopicName).getNamespaceObject(), policies);

        topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        assertEquals(topic.getHierarchyTopicPolicies().getReplicationClusters().get(), namespaceClusters);

        TopicPoliciesService topicPoliciesService = mock(TopicPoliciesService.class);
        doReturn(topicPoliciesService).when(pulsarTestContext.getPulsarService()).getTopicPoliciesService();
        TopicPolicies topicPolicies = new TopicPolicies();
        List<String> topicClusters = new ArrayList<>();
        topicClusters.add("topic-cluster");
        topicPolicies.setReplicationClusters(topicClusters);
        when(topicPoliciesService.registerListenerAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(true));
        when(topicPoliciesService.getTopicPoliciesAsync(any(), eq(TopicPoliciesService.GetType.GLOBAL_ONLY)))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(topicPoliciesService.getTopicPoliciesAsync(any(), eq(TopicPoliciesService.GetType.LOCAL_ONLY)))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(topicPolicies)));

        topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        assertEquals(topic.getHierarchyTopicPolicies().getReplicationClusters().get(), topicClusters);
    }

    @Test
    public void testSendProducerTxnPrechecks() throws Exception {
        PersistentTopic topic = mock(PersistentTopic.class);
        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(invocation -> {
            Object msg = invocation.getArgument(0);
            ReferenceCountUtil.safeRelease(msg);
            latch.countDown();
            return mock(ChannelFuture.class);
        }).when(ctx).writeAndFlush(any(), any());
        String role = "appid1";
        Producer producer1 = new Producer(topic, serverCnx, 1 /* producer id */, "prod-name",
                role, false, null, SchemaVersion.Latest, 0, true,
                ProducerAccessMode.Shared, Optional.empty(), true);
        producer1.close(false).get();
        ByteBuf headersAndPayload = Unpooled.wrappedBuffer("test".getBytes());
        producer1.publishTxnMessage(
                new TxnID(1L, 0L),
                1, 1, 1, headersAndPayload, 1, false, false
        );
        verify(topic, times(0)).publishTxnMessage(any(), any(), any());
        // wait for the writeAndFlush to be called so that ByteBuf leak isn't reported
        assertTrue(latch.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testLastPublishTimestampCaching() throws Exception {
        // This test verifies that the lastPublishTimestamp is cached for idle topics
        // to avoid repeated storage reads when stats are polled frequently.

        // Mock broker ID which is required for stats
        doReturn("test-broker-id").when(pulsarTestContext.getPulsarService()).getBrokerId();

        // Setup: Create topic with mocked ledger
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();

        // Mock ledger to return 0 for getLastAddEntryTime (simulating idle topic)
        when(ledgerMock.getLastAddEntryTime()).thenReturn(0L);

        // Mock a timestamp that will be returned when reading from storage
        long timestampFromStorage = 1000000L;

        // Mock the last confirmed entry position
        Position lastPosition = PositionFactory.create(1, 0);
        when(ledgerMock.getLastConfirmedEntry()).thenReturn(lastPosition);
        when(ledgerMock.getLedgersInfo()).thenReturn(new java.util.TreeMap<>(Map.of(1L,
                mock(org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo.class))));

        // Mock the last entry to return a timestamp
        Entry entryMock = mock(Entry.class);
        MessageMetadata metadata = new MessageMetadata();
        metadata.setPublishTime(timestampFromStorage);
        when(entryMock.getMessageMetadata()).thenReturn(metadata);

        // Mock asyncReadEntry to invoke callback with the mocked entry
        doAnswer(invocation -> {
            AsyncCallbacks.ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryComplete(entryMock, null);
            return null;
        }).when(ledgerMock).asyncReadEntry(any(Position.class), any(AsyncCallbacks.ReadEntryCallback.class), any());

        GetStatsOptions options = new GetStatsOptions(false, false, false, false, false);

        // First call: Should read from storage since cache is empty and ledger has no value
        var stats1 = topic.asyncGetStats(options).get();
        assertEquals(stats1.lastPublishTimeStamp, timestampFromStorage);

        // Verify asyncReadEntry was called to read from storage
        verify(ledgerMock, times(1)).asyncReadEntry(any(Position.class),
                any(AsyncCallbacks.ReadEntryCallback.class), any());

        // Second call: Should use cached value, not read from storage again
        var stats2 = topic.asyncGetStats(options).get();
        assertEquals(stats2.lastPublishTimeStamp, timestampFromStorage);

        // Verify asyncReadEntry was NOT called again (cache is working)
        verify(ledgerMock, times(1)).asyncReadEntry(any(Position.class),
                any(AsyncCallbacks.ReadEntryCallback.class), any()); // Still only 1 call

        // Simulate topic becoming active: ledger now has a new timestamp
        long newTimestamp = 2000000L;
        when(ledgerMock.getLastAddEntryTime()).thenReturn(newTimestamp);

        // Third call: Should use ledger's value and clear the cache
        var stats3 = topic.asyncGetStats(options).get();
        assertEquals(stats3.lastPublishTimeStamp, newTimestamp);

        // Verify asyncReadEntry was still NOT called (used ledger value)
        verify(ledgerMock, times(1)).asyncReadEntry(any(Position.class),
                any(AsyncCallbacks.ReadEntryCallback.class), any()); // Still only 1 call

        // Simulate topic becoming idle again: ledger no longer has the timestamp
        when(ledgerMock.getLastAddEntryTime()).thenReturn(0L);

        // Fourth call: Cache was cleared when topic was active, so should read from storage again
        var stats4 = topic.asyncGetStats(options).get();
        assertEquals(stats4.lastPublishTimeStamp, timestampFromStorage);

        // Verify asyncReadEntry was called again (cache was cleared)
        verify(ledgerMock, times(2)).asyncReadEntry(any(Position.class),
                any(AsyncCallbacks.ReadEntryCallback.class), any()); // Now 2 calls
    }

    @Test
    public void testSubscriptionBacklogSizeFallback() throws Exception {
        doReturn("test-broker-id").when(pulsarTestContext.getPulsarService()).getBrokerId();
        when(ledgerMock.getLastAddEntryTime()).thenReturn(1L);
        Position position = PositionFactory.create(1, 2);
        when(cursorMock.getMarkDeletedPosition()).thenReturn(position);
        when(ledgerMock.getEstimatedBacklogSize(position)).thenReturn(123L);
        ManagedCursor secondCursor = mock(ManagedCursor.class);
        when(secondCursor.getName()).thenReturn("two");
        Position secondPosition = PositionFactory.create(2, 3);
        when(secondCursor.getMarkDeletedPosition()).thenReturn(secondPosition);
        when(ledgerMock.getEstimatedBacklogSize(secondPosition)).thenReturn(234L);
        ManagedCursor customCursor = mock(ManagedCursor.class);
        when(customCursor.getName()).thenReturn("custom");
        when(customCursor.getMarkDeletedPosition()).thenThrow(new AssertionError("Custom stats owns its position"));

        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        topic.getSubscriptions().put("one", new PersistentSubscription(topic, "one", cursorMock, false));
        topic.getSubscriptions().put("two", new PersistentSubscription(topic, "two", secondCursor, false));
        topic.getSubscriptions().put("custom", new PersistentSubscription(topic, "custom", customCursor, false) {
            @Override
            public CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions options) {
                SubscriptionStatsImpl stats = new SubscriptionStatsImpl();
                stats.backlogSize = 456L;
                return CompletableFuture.completedFuture(stats);
            }
        });

        var stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, 123L);
        assertEquals(stats.subscriptions.get("two").backlogSize, 234L);
        assertEquals(stats.subscriptions.get("custom").backlogSize, 456L);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(position);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(secondPosition);

        stats = topic.asyncGetStats(new GetStatsOptions(false, false, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, -1L);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(position);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(secondPosition);

        topic.getSubscriptions().remove("two");
        topic.getSubscriptions().remove("custom");
        when(ledgerMock.getEstimatedBacklogSize(position)).thenReturn(321L);
        stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, 321L);
        verify(ledgerMock, times(2)).getEstimatedBacklogSize(position);
    }

    @Test
    public void testSubscriptionBacklogSizeWithMissingPosition() throws Exception {
        doReturn("test-broker-id").when(pulsarTestContext.getPulsarService()).getBrokerId();
        when(ledgerMock.getLastAddEntryTime()).thenReturn(1L);
        when(cursorMock.getMarkDeletedPosition()).thenReturn(null);
        when(ledgerMock.getEstimatedBacklogSize(null)).thenReturn(0L);
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerMock, brokerService);
        topic.initialize().join();
        topic.getSubscriptions().put("missing", new PersistentSubscription(topic, "missing", cursorMock, false));
        for (int i = 1; i <= 2; i++) {
            String name = "sub-" + i;
            ManagedCursor cursor = mock(ManagedCursor.class);
            Position position = PositionFactory.create(i, 0);
            when(cursor.getName()).thenReturn(name);
            when(cursor.getMarkDeletedPosition()).thenReturn(position);
            when(ledgerMock.getEstimatedBacklogSize(position)).thenReturn(i * 100L);
            topic.getSubscriptions().put(name, new PersistentSubscription(topic, name, cursor, false));
        }

        var stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertEquals(stats.subscriptions.get("missing").backlogSize, 0L);
        assertEquals(stats.subscriptions.get("sub-1").backlogSize, 100L);
        assertEquals(stats.subscriptions.get("sub-2").backlogSize, 200L);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(null);

        stats = topic.asyncGetStats(new GetStatsOptions(false, false, false, false, false)).get();
        assertEquals(stats.subscriptions.get("missing").backlogSize, -1L);
        assertEquals(stats.subscriptions.get("sub-1").backlogSize, -1L);
        assertEquals(stats.subscriptions.get("sub-2").backlogSize, -1L);
        verify(ledgerMock, times(1)).getEstimatedBacklogSize(null);
    }

    @Test
    public void testSubscriptionBacklogSizeBatch() throws Exception {
        doReturn("test-broker-id").when(pulsarTestContext.getPulsarService()).getBrokerId();
        ManagedLedgerConfig config = new ManagedLedgerConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(1, TimeUnit.HOURS);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("subscription-backlog-size-batch", config);
        ManagedCursor firstCursor = ledger.openCursor("one");
        ManagedCursor secondCursor = ledger.openCursor("two");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            ByteBuf entry = getMessageWithMetadata(new byte[100]);
            try {
                byte[] data = new byte[entry.readableBytes()];
                entry.getBytes(entry.readerIndex(), data);
                positions.add(ledger.addEntry(data));
            } finally {
                entry.release();
            }
        }
        firstCursor.markDelete(positions.get(2));
        secondCursor.markDelete(positions.get(7));
        assertThat(ledger.getLedgersInfo()).hasSizeGreaterThan(1);
        long firstBacklogSize = ledger.getEstimatedBacklogSize(firstCursor.getMarkDeletedPosition());
        long secondBacklogSize = ledger.getEstimatedBacklogSize(secondCursor.getMarkDeletedPosition());

        ManagedLedgerImpl ledgerSpy = spy(ledger);
        // The optimization intentionally excludes subclasses with different metadata synchronization.
        assertSame(ledgerSpy.getClass(), ManagedLedgerImpl.class);
        PersistentTopic topic = new PersistentTopic(successTopicName, ledgerSpy, brokerService);
        topic.initialize().join();
        topic.getSubscriptions().put("one", new PersistentSubscription(topic, "one", firstCursor, false));
        topic.getSubscriptions().put("two", new PersistentSubscription(topic, "two", secondCursor, false));

        var stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, firstBacklogSize);
        assertEquals(stats.subscriptions.get("two").backlogSize, secondBacklogSize);
        verify(ledgerSpy, times(0)).getEstimatedBacklogSize(any(Position.class));

        stats = topic.asyncGetStats(new GetStatsOptions(false, false, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, -1L);
        assertEquals(stats.subscriptions.get("two").backlogSize, -1L);
        verify(ledgerSpy, times(0)).getEstimatedBacklogSize(any(Position.class));

        ManagedCursor replacementCursor = ledger.openCursor("replacement", InitialPosition.Earliest);
        replacementCursor.markDelete(positions.get(10));
        long replacementBacklogSize = ledger.getEstimatedBacklogSize(replacementCursor.getMarkDeletedPosition());
        assertTrue(replacementBacklogSize < firstBacklogSize);
        PersistentSubscription replacement = new PersistentSubscription(topic, "one", replacementCursor, false);
        ManagedCursor capturedCursor = spy(firstCursor);
        Position originalPosition = firstCursor.getMarkDeletedPosition();
        Position capturedPosition = mock(Position.class);
        doReturn(capturedPosition).when(capturedCursor).getMarkDeletedPosition();
        when(capturedPosition.getEntryId()).thenReturn(originalPosition.getEntryId());
        AtomicBoolean replaced = new AtomicBoolean();
        // The estimator reads the position only after the complete subscription list has been captured.
        when(capturedPosition.getLedgerId()).thenAnswer(invocation -> {
            if (replaced.compareAndSet(false, true)) {
                assertFalse(Thread.holdsLock(ledgerSpy));
                topic.getSubscriptions().put("one", replacement);
            }
            return originalPosition.getLedgerId();
        });
        PersistentSubscription captured = new PersistentSubscription(topic, "one", capturedCursor, false);
        topic.getSubscriptions().put("one", captured);

        stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertTrue(replaced.get());
        assertSame(topic.getSubscriptions().get("one"), replacement);
        assertEquals(stats.subscriptions.get("one").backlogSize, firstBacklogSize);
        assertEquals(stats.subscriptions.get("two").backlogSize, secondBacklogSize);
        verify(ledgerSpy, times(0)).getEstimatedBacklogSize(any(Position.class));

        stats = topic.asyncGetStats(new GetStatsOptions(false, true, false, false, false)).get();
        assertEquals(stats.subscriptions.get("one").backlogSize, replacementBacklogSize);
        assertEquals(stats.subscriptions.get("two").backlogSize, secondBacklogSize);
        verify(ledgerSpy, times(0)).getEstimatedBacklogSize(any(Position.class));
    }

}
