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

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgsRecordingInvocations;
import static org.apache.pulsar.common.naming.Constants.WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.matches;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import io.vertx.core.impl.ConcurrentHashSet;
import jakarta.ws.rs.core.Response;
import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.naming.AuthenticationException;
import lombok.AllArgsConstructor;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.UpdatePropertiesCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.auth.MockAlwaysExpiredAuthenticationProvider;
import org.apache.pulsar.broker.auth.MockAuthenticationProvider;
import org.apache.pulsar.broker.auth.MockAuthorizationProvider;
import org.apache.pulsar.broker.auth.MockMultiStageAuthenticationProvider;
import org.apache.pulsar.broker.auth.MockMutableAuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationDataAnonymous;
import org.apache.pulsar.broker.authentication.AuthenticationDataCommand;
import org.apache.pulsar.broker.authentication.AuthenticationDataForwarded;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSubscription;
import org.apache.pulsar.broker.authentication.AuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authentication.AuthenticationState;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.authorization.PulsarAuthorizationProvider;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerWrapper;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.lookup.TopicLookupBase;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.ClusterResources.ClusterPoliciesResources;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicListener;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.ServerCnx.State;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.scalable.ConsumerAssignment;
import org.apache.pulsar.broker.service.scalable.ConsumerSession;
import org.apache.pulsar.broker.service.scalable.NotControllerLeaderException;
import org.apache.pulsar.broker.service.scalable.ScalableTopicService;
import org.apache.pulsar.broker.service.schema.SchemaRegistry;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.utils.ClientChannelHelper;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5.TcAssignmentsSnapshot;
import org.apache.pulsar.broker.transaction.metadata.TcLeader;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.AuthMethod;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.BaseCommand.Type;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandAckResponse;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAuthChallenge;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandConsumerStatsResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartitionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscriptionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandError;
import org.apache.pulsar.common.api.proto.CommandGetOrCreateSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespaceResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse.LookupType;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.api.proto.CommandPing;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.CommandScalableTopicAssignmentUpdate;
import org.apache.pulsar.common.api.proto.CommandScalableTopicSubscribeResponse;
import org.apache.pulsar.common.api.proto.CommandScalableTopicUpdate;
import org.apache.pulsar.common.api.proto.CommandSendError;
import org.apache.pulsar.common.api.proto.CommandSendReceipt;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTcAssignmentsUpdate;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.Subscription;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.protocol.schema.EmptyVersion;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.coordinator.TxnMeta;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@SuppressWarnings("unchecked")
@Test(groups = "broker")
public class ServerCnxTest {
    protected EmbeddedChannel channel;
    private ServiceConfiguration svcConfig;
    private ServerCnx serverCnx;

    protected PulsarTestContext pulsarTestContext;

    protected PulsarService pulsar;
    protected BrokerService brokerService;
    private ClientChannelHelper clientChannelHelper;
    protected NamespaceService namespaceService;
    private final int currentProtocolVersion = ProtocolVersion.values()[ProtocolVersion.values().length - 1]
            .getValue();

    protected final String successTopicName = "persistent://prop/ns-abc/successTopic";
    private final String failTopicName = "persistent://prop/ns-abc/failTopic";
    private final String nonOwnedTopicName = "persistent://prop/ns-abc/success-not-owned-topic";
    private final String encryptionRequiredTopicName = "persistent://prop/ns-abc/successEncryptionRequiredTopic";
    private final String successSubName = "successSub";
    private final String nonExistentTopicName =
            "persistent://nonexistent-prop/nonexistent-namespace/successNonExistentTopic";
    private final List<String> matchingTopics = Arrays.asList(
            "persistent://use/ns-abc/topic-1",
            "persistent://use/ns-abc/topic-2");

    private final List<String> topics = Arrays.asList(
            "persistent://use/ns-abc/topic-1",
            "persistent://use/ns-abc/topic-2",
            "persistent://use/ns-abc/topic");

    private ManagedLedger ledgerMock;
    private ManagedCursor cursorMock;
    private ConcurrentHashSet<EmbeddedChannel> channelsStoppedAnswerHealthCheck = new ConcurrentHashSet<>();
    private ManagedLedgerFactory managedLedgerFactory;
    // Mocks and spies that reference this method's broker, which Mockito's inline mock maker would keep, with the
    // broker, until the JVM exits: released once the broker is closed.
    private final List<Object> ownedMocks = new CopyOnWriteArrayList<>();

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        channelsStoppedAnswerHealthCheck.clear();
        svcConfig = new ServiceConfiguration();
        svcConfig.setBrokerShutdownTimeoutMs(0L);
        svcConfig.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        svcConfig.setKeepAliveIntervalSeconds(inSec(1, TimeUnit.SECONDS));
        svcConfig.setBacklogQuotaCheckEnabled(false);
        svcConfig.setClusterName("use");
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .config(svcConfig)
                .spyByDefault()
                .build();
        pulsar = pulsarTestContext.getPulsarService();
        managedLedgerFactory = pulsarTestContext.getDefaultManagedLedgerFactory();
        brokerService = pulsarTestContext.getBrokerService();

        namespaceService = pulsar.getNamespaceService();
        doReturn(CompletableFuture.completedFuture(mock(NamespaceBundle.class))).when(namespaceService)
                .getBundleAsync(any());
        doReturn(CompletableFuture.completedFuture(true)).when(namespaceService).checkBundleOwnership(any(), any());
        doAnswer(invocation -> {
            TopicName topicName = invocation.getArgument(0);
            return (Supplier<CompletableFuture<Boolean>>) () -> brokerService
                    .checkTopicNsOwnership(topicName.toString()).thenApply(__ -> true);
        }).when(namespaceService).newTopicOwnershipChecker(any());
        doReturn(true).when(namespaceService).isServiceUnitOwned(any());
        doReturn(CompletableFuture.completedFuture(topics)).when(namespaceService).getListOfTopicsByProperties(
                eq(NamespaceName.get("use", "ns-abc")), eq(CommandGetTopicsOfNamespace.Mode.ALL), any());
        doReturn(CompletableFuture.completedFuture(topics)).when(namespaceService).getListOfUserTopicsByProperties(
                eq(NamespaceName.get("use", "ns-abc")), any(), any());
        doReturn(CompletableFuture.completedFuture(topics)).when(namespaceService).getListOfUserTopics(
            eq(NamespaceName.get("use", "ns-abc")), any());
        doReturn(CompletableFuture.completedFuture(topics)).when(namespaceService).getListOfTopics(
            eq(NamespaceName.get("use", "ns-abc")), any());
        doReturn(CompletableFuture.completedFuture(topics)).when(namespaceService).getListOfPersistentTopics(
            eq(NamespaceName.get("use", "ns-abc")));
        doReturn(CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists())).when(namespaceService)
                .checkTopicExistsAsync(any());

        setupMLAsyncCallbackMocks();

        clientChannelHelper = new ClientChannelHelper();
    }

    private int inSec(int time, TimeUnit unit) {
        return (int) TimeUnit.SECONDS.convert(time, unit);
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        if (serverCnx != null) {
            serverCnx.close();
        }
        if (channel != null) {
            channel.close();
        }
        if (pulsarTestContext != null) {
            pulsarTestContext.close();
            pulsarTestContext = null;
        }
        ownedMocks.forEach(mock -> Mockito.framework().clearInlineMock(mock));
        ownedMocks.clear();
        // TestNG keeps this test instance until the run ends
        serverCnx = null;
        channel = null;
        pulsar = null;
        brokerService = null;
        namespaceService = null;
    }

    private <T> T ownMock(T mock) {
        ownedMocks.add(mock);
        return mock;
    }

    @Test(timeOut = 30000)
    public void testTcAssignmentsWatchDoesNotPublishOlderSnapshotLast() throws Exception {
        List<Runnable> listeners = new ArrayList<>();
        List<AutoCloseable> registrations = new ArrayList<>();
        TransactionCoordinatorV5 coordinator = connectTcAssignmentsWatch(listeners, registrations);
        CompletableFuture<TcAssignmentsSnapshot> oldSnapshot = new CompletableFuture<>();
        CompletableFuture<TcAssignmentsSnapshot> newSnapshot = new CompletableFuture<>();
        when(coordinator.buildAssignmentsSnapshot()).thenReturn(oldSnapshot, newSnapshot);

        channel.writeInbound(Commands.newWatchTcAssignments(41));
        listeners.get(0).run();
        channel.runPendingTasks();
        // The newer metadata read finishes first. An independent older build used to publish
        // after it and permanently rewind the client's full routing map without another event.
        newSnapshot.complete(tcAssignmentsSnapshot("broker-new"));
        channel.runPendingTasks();
        oldSnapshot.complete(tcAssignmentsSnapshot("broker-old"));
        List<CommandWatchTcAssignmentsUpdate> updates = readTcAssignmentsUpdates();

        assertThat(updates).isNotEmpty();
        assertThat(updates.get(updates.size() - 1).getSnapshot().getAssignmentAt(0).getBrokerServiceUrl())
                .as("the last published full snapshot must not rewind to the old broker")
                .isEqualTo("pulsar://broker-new:6650");
        assertThat(updates).as("coalesce the invalidated build into one current snapshot").hasSize(1);
        verify(coordinator, times(2)).buildAssignmentsSnapshot();
    }

    @Test(timeOut = 30000)
    public void testTcAssignmentsWatchReusedIdRejectsPreviousSessionCompletion() throws Exception {
        List<Runnable> listeners = new ArrayList<>();
        List<AutoCloseable> registrations = new ArrayList<>();
        TransactionCoordinatorV5 coordinator = connectTcAssignmentsWatch(listeners, registrations);
        CompletableFuture<TcAssignmentsSnapshot> oldSnapshot = new CompletableFuture<>();
        CompletableFuture<TcAssignmentsSnapshot> newSnapshot = new CompletableFuture<>();
        when(coordinator.buildAssignmentsSnapshot()).thenReturn(oldSnapshot, newSnapshot);

        // The Java client doesn't reuse a watch ID on a connection, but the protocol doesn't prevent a
        // client from doing it, and the broker then replaces the previous watch.
        channel.writeInbound(Commands.newWatchTcAssignments(41));
        channel.writeInbound(Commands.newWatchTcAssignmentsClose(41));
        channel.writeInbound(Commands.newWatchTcAssignments(41));
        newSnapshot.complete(tcAssignmentsSnapshot("broker-new"));
        channel.runPendingTasks();
        oldSnapshot.complete(tcAssignmentsSnapshot("broker-old"));
        List<CommandWatchTcAssignmentsUpdate> updates = readTcAssignmentsUpdates();

        assertThat(updates).isNotEmpty();
        assertThat(updates.get(updates.size() - 1).getSnapshot().getAssignmentAt(0).getBrokerServiceUrl())
                .as("a previous watch session cannot overwrite a replacement using the same watch ID")
                .isEqualTo("pulsar://broker-new:6650");
        assertThat(updates).hasSize(1);
        verify(registrations.get(0)).close();
        // A callback already enqueued by the deregistered listener must also be fenced.
        listeners.get(0).run();
        assertThat(readTcAssignmentsUpdates()).isEmpty();
        verify(coordinator, times(2)).buildAssignmentsSnapshot();
    }

    @Test(timeOut = 30000)
    public void testTcAssignmentsWatchReusedIdCancelsPreviousRepush() throws Exception {
        List<Runnable> listeners = new ArrayList<>();
        List<AutoCloseable> registrations = new ArrayList<>();
        TransactionCoordinatorV5 coordinator = connectTcAssignmentsWatch(listeners, registrations);
        when(coordinator.buildAssignmentsSnapshot()).thenReturn(
                CompletableFuture.completedFuture(new TcAssignmentsSnapshot(1, Map.of())),
                CompletableFuture.completedFuture(tcAssignmentsSnapshot("broker-new")));

        channel.writeInbound(Commands.newWatchTcAssignments(41));
        List<CommandWatchTcAssignmentsUpdate> initial = readTcAssignmentsUpdates();
        assertThat(initial).hasSize(1);
        assertThat(initial.get(0).getSnapshot().getAssignmentsCount()).isZero();
        channel.writeInbound(Commands.newWatchTcAssignmentsClose(41));
        channel.writeInbound(Commands.newWatchTcAssignments(41));
        assertThat(readTcAssignmentsUpdates()).hasSize(1);

        channel.advanceTimeBy(1, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertThat(readTcAssignmentsUpdates()).as("the closed session's delayed repush must be cancelled").isEmpty();
        verify(coordinator, times(2)).buildAssignmentsSnapshot();
        verify(registrations.get(0)).close();
    }

    @Test(timeOut = 30000)
    public void testTcAssignmentsWatchRetriesAfterSynchronousBuildFailure() throws Exception {
        List<Runnable> listeners = new ArrayList<>();
        List<AutoCloseable> registrations = new ArrayList<>();
        TransactionCoordinatorV5 coordinator = connectTcAssignmentsWatch(listeners, registrations);
        when(coordinator.buildAssignmentsSnapshot())
                .thenThrow(new IllegalStateException("injected synchronous failure"))
                .thenReturn(CompletableFuture.completedFuture(tcAssignmentsSnapshot("broker-new")));

        channel.writeInbound(Commands.newWatchTcAssignments(41));
        assertThat(readTcAssignmentsUpdates()).isEmpty();
        // Like a failed build, the throw schedules a repush rather than leaving the watch building forever.
        channel.advanceTimeBy(1, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        List<CommandWatchTcAssignmentsUpdate> updates = readTcAssignmentsUpdates();
        assertThat(updates).hasSize(1);
        assertThat(updates.get(0).getSnapshot().getAssignmentAt(0).getBrokerServiceUrl())
                .isEqualTo("pulsar://broker-new:6650");
        verify(coordinator, times(2)).buildAssignmentsSnapshot();
    }

    private TransactionCoordinatorV5 connectTcAssignmentsWatch(List<Runnable> listeners,
                                                               List<AutoCloseable> registrations) throws Exception {
        svcConfig.setScalableTopicsEnabled(true);
        svcConfig.setTransactionCoordinatorEnabled(true);
        svcConfig.setTransactionCoordinatorScalableTopicsEnabled(true);
        svcConfig.setKeepAliveIntervalSeconds(60);
        // Its invocations record the listeners, which reference the connection and so the broker
        TransactionCoordinatorV5 coordinator = ownMock(mock(TransactionCoordinatorV5.class));
        doReturn(coordinator).when(pulsar).getTransactionCoordinatorV5();
        when(coordinator.registerAssignmentChangeListener(any())).thenAnswer(invocation -> {
            listeners.add(invocation.getArgument(0));
            AutoCloseable registration = mock(AutoCloseable.class);
            registrations.add(registration);
            return registration;
        });
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        return coordinator;
    }

    private static TcAssignmentsSnapshot tcAssignmentsSnapshot(String broker) {
        return new TcAssignmentsSnapshot(1, Map.of(0,
                new TcLeader(broker + ":8080", "pulsar://" + broker + ":6650", null, "http://" + broker + ":8080")));
    }

    private List<CommandWatchTcAssignmentsUpdate> readTcAssignmentsUpdates() {
        channel.runPendingTasks();
        List<CommandWatchTcAssignmentsUpdate> updates = new ArrayList<>();
        for (ByteBuf frame; (frame = channel.readOutbound()) != null;) {
            try {
                frame.readInt();
                int commandSize = frame.readInt();
                BaseCommand command = new BaseCommand();
                command.parseFrom(frame, commandSize);
                if (command.getType() == Type.PING) {
                    continue;
                }
                assertThat(command.getType()).isEqualTo(Type.WATCH_TC_ASSIGNMENTS_UPDATE);
                updates.add(new CommandWatchTcAssignmentsUpdate().copyFrom(command.getWatchTcAssignmentsUpdate()));
            } finally {
                frame.release();
            }
        }
        return updates;
    }

    @Test(timeOut = 30000)
    public void testConnectCommand() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect("none", "", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        assertTrue(getResponse() instanceof CommandConnected);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testOutOfMemoryErrorInExceptionCaughtNotifiesOomListeners() throws Exception {
        List<OutOfMemoryError> notified = new CopyOnWriteArrayList<>();
        PulsarByteBufAllocator.registerOOMListener(notified::add);
        resetChannel();
        // A buffer that fails to grow throws from inside Netty, so the error does not pass the allocator
        OutOfMemoryError oom = new OutOfMemoryError("failed to allocate 4194304 byte(s) of direct memory");

        channel.pipeline().fireExceptionCaught(oom);

        assertThat(notified).as("errors that the OOM listener received").containsExactly(oom);
        assertThat(channel.isActive()).as("channel is active after the OutOfMemoryError").isFalse();
    }

    @Test(timeOut = 30000)
    public void testOutOfMemoryErrorThatAnAllocatorReportedNotifiesOomListenersOnce() throws Exception {
        List<OutOfMemoryError> notified = new CopyOnWriteArrayList<>();
        PulsarByteBufAllocator.registerOOMListener(notified::add);
        resetChannel();
        OutOfMemoryError oom = new OutOfMemoryError("failed to allocate 4194304 byte(s) of direct memory");
        try (var construction = Mockito.mockConstruction(PooledByteBufAllocator.class,
                (allocator, context) -> when(allocator.directBuffer(anyInt(), anyInt())).thenThrow(oom))) {
            ByteBufAllocator allocator = PulsarByteBufAllocator.getOrCreate("allocator-reported-oom-test");
            assertThatThrownBy(() -> allocator.directBuffer(128)).isSameAs(oom);
        }

        channel.pipeline().fireExceptionCaught(oom);

        assertThat(notified).as("errors that the OOM listener received").containsExactly(oom);
        assertThat(channel.isActive()).as("channel is active after the OutOfMemoryError").isFalse();
    }

    private static ByteBuf newConnect(AuthMethod authMethod, String authData, int protocolVersion) {
        BaseCommand cmd = new BaseCommand().setType(Type.CONNECT);
        cmd.setConnect()
                .setClientVersion("Pulsar Client")
                .setAuthMethod(authMethod)
                .setAuthData(authData.getBytes(StandardCharsets.UTF_8))
                .setProtocolVersion(protocolVersion);
        return Commands.serializeWithSize(cmd);
    }

    /**
     * Ensure that old clients may still connect to new servers.
     *
     * @throws Exception
     */
    @Test(timeOut = 30000)
    public void testConnectCommandWithEnum() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = newConnect(AuthMethod.AuthMethodNone, "", Commands.getCurrentProtocolVersion());
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        assertTrue(getResponse() instanceof CommandConnected);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithProtocolVersion() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect("none", "", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        CommandConnected response = (CommandConnected) getResponse();
        assertEquals(response.getProtocolVersion(), currentProtocolVersion);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithProxyVersion() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect("none", null, 1, null, null, null, null, null,
                "my-pulsar-proxy", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getProxyVersion(), "my-pulsar-proxy");
        channel.finishAndReleaseAll();
    }

    @DataProvider(name = "clientVersions")
    public Object[][] clientVersions() {
        return new Object[][]{
                {"Pulsar Client", true},
                {"Pulsar Go 0.2.1", true},
                {"Pulsar-Client-Java-v1.15.2", true},
                {"pulsar-java-3.0.0", true},
                {"", false},
                {" ", false}
        };
    }

    @Test(dataProvider = "clientVersions")
    public void testStoreClientVersionWhenNotBlank(String clientVersion, boolean expectSetToClientVersion)
            throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect("", "", clientVersion);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        assertTrue(getResponse() instanceof CommandConnected);

        assertEquals(serverCnx.getClientVersion(), expectSetToClientVersion ? clientVersion : null);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testKeepAlive() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect("none", "", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        CommandConnected response = (CommandConnected) getResponse();
        assertEquals(response.getProtocolVersion(), currentProtocolVersion);

        // Connection will be closed in 2 seconds, in the meantime give chance to run the cleanup logic
        for (int i = 0; i < 3; i++) {
            channel.runPendingTasks();
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
        }

        assertFalse(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testKeepAliveNotEnforcedWithOlderClients() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand =
                Commands.newConnect("none", "", ProtocolVersion.v0.getValue(), null, null, null, null, null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Connected);
        CommandConnected response = (CommandConnected) getResponse();
        // Server is responding with same version as client
        assertEquals(response.getProtocolVersion(), ProtocolVersion.v0.getValue());

        // Connection will *not* be closed in 2 seconds
        for (int i = 0; i < 3; i++) {
            channel.runPendingTasks();
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
        }
        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testKeepAliveBeforeHandshake() throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server doesn't received a CONNECT command and should close the connection after timeout

        // Connection will be closed in 2 seconds, in the meantime give chance to run the cleanup logic
        for (int i = 0; i < 3; i++) {
            channel.runPendingTasks();
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
        }

        assertFalse(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithAuthenticationPositive() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.client", null);
        channel.writeInbound(clientCommand);

        assertTrue(getResponse() instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getPrincipal(), "pass.client");
        assertTrue(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithoutOriginalAuthInfoWhenAuthenticateOriginalAuthData() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.client", "");
        channel.writeInbound(clientCommand);

        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getAuthRole(), "pass.client");
        assertEquals(serverCnx.getPrincipal(), "pass.client");
        assertNull(serverCnx.getOriginalPrincipal());
        assertTrue(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithPassingOriginalAuthData() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, null,
                null, "client", "pass.client", authMethodName);
        channel.writeInbound(clientCommand);

        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        // Note that this value will change to the client's data if the broker sends an AuthChallenge to the
        // proxy/client. Details described here https://github.com/apache/pulsar/issues/19332.
        assertEquals(serverCnx.getAuthRole(), "pass.proxy");
        // These are all taken without verifying the auth data
        assertEquals(serverCnx.getPrincipal(), "pass.client");
        assertEquals(serverCnx.getOriginalPrincipal(), "pass.client");
        assertTrue(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithPassingOriginalAuthDataAndSetAnonymousUserRole() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        String anonymousUserRole = "admin";
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        when(authenticationService.getAnonymousUserRole()).thenReturn(Optional.of(anonymousUserRole));
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));
        svcConfig.setAnonymousUserRole(anonymousUserRole);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // When both the proxy and the broker set the anonymousUserRole option
        // the proxy will use anonymousUserRole to delegate the client's role when connecting.
        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, null,
                null, anonymousUserRole, null, null);
        channel.writeInbound(clientCommand);

        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getAuthRole(), "pass.proxy");
        assertEquals(serverCnx.getPrincipal(), anonymousUserRole);
        assertEquals(serverCnx.getOriginalPrincipal(), anonymousUserRole);
        assertThat(serverCnx.getOriginalAuthData()).isSameAs(AuthenticationDataAnonymous.INSTANCE);
        assertThat(serverCnx.getAuthenticationData()).isSameAs(AuthenticationDataAnonymous.INSTANCE);
        assertThat(serverCnx.getAuthData()).isNotSameAs(serverCnx.getOriginalAuthData());
        assertTrue(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAnonymousOriginalPrincipalWithFailingProxyAuthentication() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        when(authenticationService.getAnonymousUserRole()).thenReturn(Optional.of("anonymous"));
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));
        resetChannel();

        channel.writeInbound(Commands.newConnect(authMethodName, "fail.proxy", 1, null,
                null, "anonymous", null, null));
        assertTrue(getResponse() instanceof CommandError);
        assertFalse(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithPassingOriginalPrincipal() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(false);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, null,
                null, "client", "pass.client", authMethodName);
        channel.writeInbound(clientCommand);

        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getAuthRole(), "pass.proxy");
        // These are all taken without verifying the auth data
        assertEquals(serverCnx.getPrincipal(), "client");
        assertEquals(serverCnx.getOriginalPrincipal(), "client");
        assertTrue(serverCnx.isActive());
        channel.finish();
    }

    @Test
    public void testConnectWithNonProxyRoleAndProxyVersion() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, AuthData.of("pass.pass".getBytes()),
                1, null, null, null, null, null, "my-pulsar-proxy", null);
        channel.writeInbound(clientCommand);
        Object response = getResponse();
        assertTrue(response instanceof CommandError);
        assertEquals(((CommandError) response).getError(), ServerError.AuthorizationError);
        assertEquals(serverCnx.getState(), State.Failed);
        channel.finish();
    }

    @Test
    public void testAuthChallengePrincipalChangeFails() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAlwaysExpiredAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticationRefreshCheckSeconds(30);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);
        // Don't want the keep alive task affecting which messages are handled
        serverCnx.cancelKeepAliveTask();

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.client", "");
        channel.writeInbound(clientCommand);

        Object responseConnected = getResponse();
        assertTrue(responseConnected instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getPrincipal(), "pass.client");
        assertTrue(serverCnx.isActive());

        // Trigger the ServerCnx to check if authentication is expired (it is because of our special implementation)
        // and then force channel to run the task
        channel.advanceTimeBy(30, TimeUnit.SECONDS);
        channel.runPendingTasks();
        Object responseAuthChallenge1 = getResponse();
        assertTrue(responseAuthChallenge1 instanceof CommandAuthChallenge);

        // Respond with valid info that will both pass and be the same
        ByteBuf authResponse1 = Commands.newAuthResponse(authMethodName, AuthData.of("pass.client".getBytes()), 1, "");
        channel.writeInbound(authResponse1);

        // Trigger the ServerCnx to check if authentication is expired again
        channel.advanceTimeBy(30, TimeUnit.SECONDS);
        assertTrue(channel.hasPendingTasks(), "This test assumes there are pending tasks to run.");
        channel.runPendingTasks();
        Object responseAuthChallenge2 = getResponse();
        assertTrue(responseAuthChallenge2 instanceof CommandAuthChallenge);

        // Respond with invalid info that will pass but have a different authRole
        ByteBuf authResponse2 = Commands.newAuthResponse(authMethodName, AuthData.of("pass.client2".getBytes()), 1, "");
        channel.writeInbound(authResponse2);

        // Expect the connection to disconnect
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !channel.isActive());

        channel.finish();
    }

    public void testAuthChallengeOriginalPrincipalChangeFails() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAlwaysExpiredAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));
        svcConfig.setAuthenticationRefreshCheckSeconds(30);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);
        // Don't want the keep alive task affecting which messages are handled
        serverCnx.cancelKeepAliveTask();

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, null,
                null, "pass.client", "pass.client", authMethodName);
        channel.writeInbound(clientCommand);

        Object responseConnected = getResponse();
        assertTrue(responseConnected instanceof CommandConnected);
        assertEquals(serverCnx.getState(), State.Connected);
        assertEquals(serverCnx.getAuthRole(), "pass.proxy");
        // These are all taken without verifying the auth data
        assertEquals(serverCnx.getPrincipal(), "pass.client");
        assertEquals(serverCnx.getOriginalPrincipal(), "pass.client");
        assertTrue(serverCnx.isActive());

        // Trigger the ServerCnx to check if authentication is expired (it is because of our special implementation)
        // and then force channel to run the task
        channel.advanceTimeBy(30, TimeUnit.SECONDS);
        assertTrue(channel.hasPendingTasks(), "This test assumes there are pending tasks to run.");
        channel.runPendingTasks();
        Object responseAuthChallenge1 = getResponse();
        assertTrue(responseAuthChallenge1 instanceof CommandAuthChallenge);

        // Respond with valid info that will both pass and be the same
        ByteBuf authResponse1 = Commands.newAuthResponse(authMethodName, AuthData.of("pass.client".getBytes()), 1, "");
        channel.writeInbound(authResponse1);

        // Trigger the ServerCnx to check if authentication is expired again
        channel.advanceTimeBy(30, TimeUnit.SECONDS);
        channel.runPendingTasks();
        Object responseAuthChallenge2 = getResponse();
        assertTrue(responseAuthChallenge2 instanceof CommandAuthChallenge);

        // Respond with invalid info that will pass but have a different authRole
        ByteBuf authResponse2 = Commands.newAuthResponse(authMethodName, AuthData.of("pass.client2".getBytes()), 1, "");
        channel.writeInbound(authResponse2);

        // Expect the connection to disconnect
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithInvalidRoleCombinations() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(false);
        svcConfig.setAuthorizationEnabled(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        // Invalid combinations where authData is proxy role
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.proxy", "pass.proxy");
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.proxy", "");
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.proxy", null);
        // Invalid combinations where original principal is set to a pass.proxy role
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.client", "pass.proxy");
        // Invalid combinations where the original principal is set to a non-proxy role
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.client1", "pass.client");
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.client", "pass.client");
        verifyAuthRoleAndOriginalPrincipalBehavior(authMethodName, "pass.client", "pass.client1");
    }

    private void verifyAuthRoleAndOriginalPrincipalBehavior(String authMethodName, String authData,
                                                            String originalPrincipal) throws Exception {
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, authData, 1, null,
                null, originalPrincipal, null, null);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertTrue(response instanceof CommandError);
        assertEquals(((CommandError) response).getError(), ServerError.AuthorizationError);
        assertEquals(serverCnx.getState(), State.Failed);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithAuthenticationNegative() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        doReturn(authenticationService).when(brokerService).getAuthenticationService();
        doReturn(Optional.empty()).when(authenticationService).getAnonymousUserRole();
        svcConfig.setAuthenticationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect("none", "", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Failed);
        assertTrue(getResponse() instanceof CommandError);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectCommandWithFailingOriginalAuthData() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, null,
                null, "client", "fail", authMethodName);
        channel.writeInbound(clientCommand);

        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandError);
        assertEquals(((CommandError) response1).getMessage(), "Failed to authenticate");
        assertEquals(serverCnx.getState(), State.Failed);
        assertFalse(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAuthResponseWithFailingAuthData() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockMultiStageAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // Trigger connect command to result in AuthChallenge
        ByteBuf clientCommand = Commands.newConnect(authMethodName, "challenge.client", "1");
        channel.writeInbound(clientCommand);

        Object challenge1 = getResponse();
        assertTrue(challenge1 instanceof CommandAuthChallenge);
        assertEquals(serverCnx.getState(), State.Connecting);

        // Trigger another AuthChallenge to verify that code path continues to challenge
        ByteBuf authResponse1 =
                Commands.newAuthResponse(authMethodName, AuthData.of("challenge.client".getBytes()), 1, "1");
        channel.writeInbound(authResponse1);

        Object challenge2 = getResponse();
        assertTrue(challenge2 instanceof CommandAuthChallenge);
        assertEquals(serverCnx.getState(), State.Connecting);

        // Trigger failure
        ByteBuf authResponse2 = Commands.newAuthResponse(authMethodName, AuthData.of("fail.client".getBytes()), 1, "1");
        channel.writeInbound(authResponse2);

        Object response3 = getResponse();
        assertTrue(response3 instanceof CommandError);
        assertEquals(((CommandError) response3).getMessage(), "Failed to authenticate");
        assertEquals(serverCnx.getState(), State.Failed);
        assertFalse(serverCnx.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testOriginalAuthDataTriggersAuthChallengeFailure() throws Exception {
        // Test verifies the current behavior in the absence of a solution for
        // https://github.com/apache/pulsar/issues/19291. When that issue is completed, we can update this test
        // to correctly verify that behavior.
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockMultiStageAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();

        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // Trigger connect command to result in AuthChallenge
        ByteBuf clientCommand = Commands.newConnect(authMethodName, "pass.proxy", 1, "1",
                "localhost", "client", "challenge.client", authMethodName);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertTrue(response instanceof CommandError);

        assertEquals(((CommandError) response).getMessage(), "Failed to authenticate");
        assertEquals(serverCnx.getState(), State.Failed);
        assertFalse(serverCnx.isActive());
        channel.finish();
    }

    @DataProvider
    public Object[][] lookupAuthorizationRoles() {
        String denied = "Client is not authorized to Lookup";
        String providerFailure = "Exception occurred while trying to authorize lookup";
        return new Object[][]{
                {"pass.pass", null, null},
                {"pass.fail", null, denied},
                {"pass.error", null, providerFailure},
                {"pass.throw", null, providerFailure},
                {"pass.proxy", "pass.pass", null},
                {"pass.fail", "pass.pass", denied},
                {"pass.proxy", "pass.fail", denied}
        };
    }

    @Test(dataProvider = "lookupAuthorizationRoles")
    public void testLookupAuthorizesEachRoleOnce(String role, String originalRole, String errorMessage)
            throws Exception {
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethod = authenticationProvider.getAuthMethodName();
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        when(authenticationService.getAuthenticationProvider(authMethod)).thenReturn(authenticationProvider);
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        if (originalRole != null) {
            svcConfig.setProxyRoles(Set.of(role));
        }
        svcConfig.setAuthorizationEnabled(true);
        svcConfig.setAuthorizationProvider(MockAuthorizationProvider.class.getName());
        MockAuthorizationProvider provider;
        try (var construction = Mockito.mockConstruction(MockAuthorizationProvider.class,
                Mockito.withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
            AuthorizationService authorizationService = new AuthorizationService(svcConfig,
                    pulsarTestContext.getPulsarResources());
            doReturn(authorizationService).when(brokerService).getAuthorizationService();
            provider = ownMock(construction.constructed().get(0));
        }

        TopicName topic = TopicName.get(successTopicName);
        CompletableFuture<Boolean> proxyPermission = new CompletableFuture<>();
        doReturn(proxyPermission).when(provider)
                .allowTopicOperationAsync(eq(topic), eq("pass.proxy"), eq(TopicOperation.LOOKUP), any());
        Mockito.doThrow(new IllegalStateException("Provider failed before returning a future")).when(provider)
                .allowTopicOperationAsync(eq(topic), eq("pass.throw"), eq(TopicOperation.LOOKUP), any());
        Policies policies = new Policies();
        policies.replication_clusters.add(svcConfig.getClusterName());
        pulsarTestContext.getPulsarResources().getNamespaceResources().createPolicies(topic.getNamespaceObject(),
                policies);
        LookupResult owner = LookupResult.builder().type(LookupResult.Type.BrokerUrl)
                .brokerServiceUrl("pulsar://owner:6650").build();
        CompletableFuture<LookupOptions> lookupStarted = new CompletableFuture<>();
        CompletableFuture<Optional<LookupResult>> ownerFuture = new CompletableFuture<>();
        doAnswer(invocation -> {
            lookupStarted.complete(invocation.getArgument(1));
            return ownerFuture;
        }).when(namespaceService).getBrokerServiceUrlAsync(eq(topic), any());

        resetChannel();
        serverCnx.cancelKeepAliveTask();
        channel.writeInbound(originalRole == null
                ? Commands.newConnect(authMethod, role, "test")
                : Commands.newConnect(authMethod, role, "test", "localhost", originalRole, originalRole, authMethod));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int permits = lookupSemaphore.availablePermits();
        Map<String, String> properties = Map.of("key", "first");
        channel.writeInbound(Commands.newLookup(topic.toString(), "first-listener", true, 123, properties));
        if ("pass.proxy".equals(role)) {
            // Decode a second LOOKUP on the same channel while the first is waiting for the proxy's permission.
            channel.writeInbound(Commands.newLookup("invalid/topic/with/four-parts", "second-listener", false, 124,
                    Map.of("key", "second")));
            CommandLookupTopicResponse invalid = (CommandLookupTopicResponse) getResponse();
            assertThat(invalid.getRequestId()).isEqualTo(124L);
            assertThat(invalid.getError()).isEqualTo(ServerError.InvalidTopicName);
            assertThat(lookupStarted.isDone()).isFalse();
            assertThat(channel.outboundMessages()).isEmpty();
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(permits - 1);
            proxyPermission.complete(true);
        }
        if (errorMessage == null) {
            LookupOptions options = lookupStarted.get(10, TimeUnit.SECONDS);
            assertThat(options.isAuthoritative()).isTrue();
            assertThat(options.getAdvertisedListenerName()).isEqualTo("first-listener");
            assertThat(options.getProperties()).isEqualTo(properties);
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(permits - 1);
            assertThat(channel.outboundMessages()).isEmpty();
            ownerFuture.complete(Optional.of(owner));
        }
        CommandLookupTopicResponse response = (CommandLookupTopicResponse) getResponse();
        assertThat(response.getRequestId()).isEqualTo(123L);
        Awaitility.await().untilAsserted(() -> assertThat(lookupSemaphore.availablePermits()).isEqualTo(permits));
        if (errorMessage == null) {
            assertThat(response.getResponse()).isEqualTo(LookupType.Connect);
            assertThat(response.getBrokerServiceUrl()).isEqualTo("pulsar://owner:6650");
            assertThat(response.hasError()).isFalse();
        } else {
            assertThat(response.getResponse()).isEqualTo(LookupType.Failed);
            assertThat(response.getError()).isEqualTo(ServerError.AuthorizationError);
            assertThat(response.getMessage()).isEqualTo(errorMessage);
            verify(namespaceService, never()).getBrokerServiceUrlAsync(eq(topic), any());
        }
        verify(provider, times(originalRole == null ? 1 : 2)).allowTopicOperationAsync(any(), any(), any(), any());
        verify(provider).allowTopicOperationAsync(topic, role, TopicOperation.LOOKUP, serverCnx.getAuthData());
        if (originalRole != null) {
            verify(provider).allowTopicOperationAsync(topic, originalRole, TopicOperation.LOOKUP,
                    serverCnx.getOriginalAuthData());
        }
    }

    // This test used to be in the ServerCnxAuthorizationTest class, but it was migrated here because the mocking
    // in that class was too extensive. There is some overlap with this test and other tests in this class. The primary
    // role of this test is verifying that the correct role and AuthenticationDataSource are passed to the
    // AuthorizationService.
    @Test
    public void testVerifyOriginalPrincipalWithAuthDataForwardedFromProxy() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.pass"));

        svcConfig.setAuthorizationProvider("org.apache.pulsar.broker.auth.MockAuthorizationProvider");
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // Connect
        // This client role integrates with the MockAuthenticationProvider and MockAuthorizationProvider
        // to pass authentication and fail authorization
        String proxyRole = "pass.pass";
        String clientRole = "pass.fail";
        // Submit a failing originalPrincipal to show that it is not used at all.
        ByteBuf connect = Commands.newConnect(authMethodName, proxyRole, "test", "localhost",
                "fail.fail", clientRole, authMethodName);
        channel.writeInbound(connect);
        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);
        assertEquals(serverCnx.getOriginalAuthData().getCommandData(), clientRole);
        assertEquals(serverCnx.getOriginalAuthState().getAuthRole(), clientRole);
        assertEquals(serverCnx.getOriginalPrincipal(), clientRole);
        assertEquals(serverCnx.getAuthData().getCommandData(), proxyRole);
        assertEquals(serverCnx.getAuthRole(), proxyRole);
        assertEquals(serverCnx.getAuthState().getAuthRole(), proxyRole);

        // Lookup
        TopicName topicName = TopicName.get("persistent://public/default/test-topic");
        ByteBuf lookup = Commands.newLookup(topicName.toString(), false, 1);
        channel.writeInbound(lookup);
        Object lookupResponse = getResponse();
        assertTrue(lookupResponse instanceof CommandLookupTopicResponse);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getRequestId(), 1);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.LOOKUP, clientRole, proxyRole,
                        serverCnx.getOriginalAuthData(), serverCnx.getAuthData());

        // producer
        ByteBuf producer = Commands.newProducer(topicName.toString(), 1, 2, "test-producer", new HashMap<>(), false);
        channel.writeInbound(producer);
        Object producerResponse = getResponse();
        assertTrue(producerResponse instanceof CommandError);
        assertEquals(((CommandError) producerResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) producerResponse).getRequestId(), 2);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.PRODUCE, clientRole, proxyRole,
                        serverCnx.getOriginalAuthData(), serverCnx.getAuthData());

        // consumer
        String subscriptionName = "test-subscribe";
        ByteBuf subscribe = Commands.newSubscribe(topicName.toString(), subscriptionName, 1, 3,
                CommandSubscribe.SubType.Shared, 0, "consumer", 0);
        channel.writeInbound(subscribe);
        Object subscribeResponse = getResponse();
        assertTrue(subscribeResponse instanceof CommandError);
        assertEquals(((CommandError) subscribeResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) subscribeResponse).getRequestId(), 3);
        verify(authorizationService, times(1)).allowTopicOperationAsync(
                eq(topicName), eq(TopicOperation.CONSUME),
                eq(clientRole), eq(proxyRole), argThat(arg -> {
                    assertTrue(arg instanceof AuthenticationDataSubscription);
                    assertEquals(arg.getCommandData(), clientRole);
                    assertEquals(arg.getSubscription(), subscriptionName);
                    return true;
                }), any());
    }

    @Test
    public void testDuplicateProducer() throws Exception {
        final String tName = successTopicName;
        final long producerId = 1;
        final MutableInt requestId = new MutableInt(1);
        final MutableInt epoch = new MutableInt(1);
        final Map<String, String> metadata = Collections.emptyMap();
        final String pName = "p1";
        resetChannel();
        setChannelConnected();

        // The producer register using the first connection.
        ByteBuf cmdProducer1 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        channel.writeInbound(cmdProducer1);
        assertTrue(getResponse() instanceof CommandProducerSuccess);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(tName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        // Verify the second producer will be reject due to the previous one still is active.
        // Try 10 times, all requests should fail.
        ClientChannel channel2 = new ClientChannel();
        BackGroundExecutor backGroundExecutor1 = startBackgroundExecutorForEmbeddedChannel(channel);
        BackGroundExecutor autoResponseForHeartBeat = autoResponseForHeartBeat(channel, clientChannelHelper);
        BackGroundExecutor backGroundExecutor2 = startBackgroundExecutorForEmbeddedChannel(channel2.channel);
        setChannelConnected(channel2.serverCnx);

        for (int i = 0; i < 10; i++) {
            ByteBuf cmdProducer2 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                    pName, false, metadata, null, epoch.incrementAndGet(), false,
                    ProducerAccessMode.Shared, Optional.empty(), false);
            channel2.channel.writeInbound(cmdProducer2);
            Object response2 = getResponse(channel2.channel, channel2.clientChannelHelper);
            assertTrue(response2 instanceof CommandError);
            assertEquals(topicRef.getProducers().size(), 1);
            assertTrue(channel.isActive());
        }

        // The first connection answered every liveness check, so the checks' timeouts must not close it.
        autoResponseForHeartBeat.close();
        backGroundExecutor1.close();
        backGroundExecutor2.close();
        channel.advanceTimeBy(svcConfig.getConnectionLivenessCheckTimeoutMillis(), TimeUnit.MILLISECONDS);
        channel.runPendingTasks();
        assertTrue(channel.isActive());
        assertEquals(topicRef.getProducers().size(), 1);

        // cleanup.
        channel.finish();
        channel2.close();
    }

    @Test
    public void testProducerChangeSocket() throws Exception {
        final String tName = successTopicName;
        final long producerId = 1;
        final MutableInt requestId = new MutableInt(1);
        final MutableInt epoch = new MutableInt(1);
        final Map<String, String> metadata = Collections.emptyMap();
        final String pName = "p1";
        // The first connection never answers the liveness check, so don't wait the default 5 s for its timeout
        svcConfig.setConnectionLivenessCheckTimeoutMillis(100);
        resetChannel();
        setChannelConnected();

        // The producer register using the first connection.
        ByteBuf cmdProducer1 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        channel.writeInbound(cmdProducer1);
        assertTrue(getResponse() instanceof CommandProducerSuccess);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(tName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        // Verify the second producer using a new connection will override the producer who using a stopped channel.
        channelsStoppedAnswerHealthCheck.add(channel);
        ClientChannel channel2 = new ClientChannel();
        BackGroundExecutor backGroundExecutor1 = startBackgroundExecutorForEmbeddedChannel(channel);
        BackGroundExecutor backGroundExecutor2 = startBackgroundExecutorForEmbeddedChannel(channel2.channel);
        setChannelConnected(channel2.serverCnx);

        ByteBuf cmdProducer2 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        channel2.channel.writeInbound(cmdProducer2);
        Object response2 = getResponse(channel2.channel, channel2.clientChannelHelper);
        assertTrue(response2 instanceof CommandProducerSuccess);
        assertEquals(topicRef.getProducers().size(), 1);

        // cleanup.
        channelsStoppedAnswerHealthCheck.clear();
        backGroundExecutor1.close();
        backGroundExecutor2.close();
        channel.finish();
        channel2.close();
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testHandleConsumerAfterClientChannelInactive() throws Exception {
        final String tName = successTopicName;
        final long consumerId = 1;
        final MutableInt requestId = new MutableInt(1);
        final String sName = successSubName;
        final String cName1 = RandomStringUtils.randomAlphanumeric(5);
        final String cName2 = RandomStringUtils.randomAlphanumeric(5);
        // The first connection never answers the liveness check, so don't wait the default 5 s for its timeout
        svcConfig.setConnectionLivenessCheckTimeoutMillis(100);
        resetChannel();
        setChannelConnected();

        // The producer register using the first connection.
        ByteBuf cmdSubscribe1 = Commands.newSubscribe(tName, sName, consumerId, requestId.incrementAndGet(),
                SubType.Exclusive, 0, cName1, 0);
        channel.writeInbound(cmdSubscribe1);
        assertTrue(getResponse() instanceof CommandSuccess);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(tName).get();
        assertNotNull(topicRef);
        assertNotNull(topicRef.getSubscription(sName).getConsumers());
        assertEquals(topicRef.getSubscription(sName).getConsumers().size(), 1);
        assertEquals(topicRef.getSubscription(sName).getConsumers().iterator().next().consumerName(), cName1);

        // Verify the second producer using a new connection will override the consumer who using a stopped channel.
        channelsStoppedAnswerHealthCheck.add(channel);
        ClientChannel channel2 = new ClientChannel();
        setChannelConnected(channel2.serverCnx);
        ByteBuf cmdSubscribe2 = Commands.newSubscribe(tName, sName, consumerId, requestId.incrementAndGet(),
                CommandSubscribe.SubType.Exclusive, 0, cName2, 0);
        channel2.channel.writeInbound(cmdSubscribe2);
        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);

        assertTrue(getResponse(channel2.channel, channel2.clientChannelHelper) instanceof CommandSuccess);
        assertEquals(topicRef.getSubscription(sName).getConsumers().size(), 1);
        assertEquals(topicRef.getSubscription(sName).getConsumers().iterator().next().consumerName(), cName2);
        backGroundExecutor.close();

        // cleanup.
        channel.finish();
        channel2.close();
    }
    @SuppressWarnings("deprecation")

    @Test
    public void test2ndSubFailedIfDisabledConCheck()
            throws Exception {
        final String tName = successTopicName;
        final long consumerId = 1;
        final MutableInt requestId = new MutableInt(1);
        final String sName = successSubName;
        final String cName1 = RandomStringUtils.randomAlphanumeric(5);
        final String cName2 = RandomStringUtils.randomAlphanumeric(5);
        // Disabled connection check.
        pulsar.getConfig().setConnectionLivenessCheckTimeoutMillis(-1);
        resetChannel();
        setChannelConnected();

        // The consumer register using the first connection.
        ByteBuf cmdSubscribe1 = Commands.newSubscribe(tName, sName, consumerId, requestId.incrementAndGet(),
                SubType.Exclusive, 0, cName1, 0);
        channel.writeInbound(cmdSubscribe1);
        assertTrue(getResponse() instanceof CommandSuccess);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(tName).orElse(null);
        assertNotNull(topicRef);
        assertNotNull(topicRef.getSubscription(sName).getConsumers());
        assertEquals(topicRef.getSubscription(sName).getConsumers().stream().map(Consumer::consumerName)
                .collect(Collectors.toList()), Collections.singletonList(cName1));

        // Verify the consumer using a new connection will override the consumer who using a stopped channel.
        channelsStoppedAnswerHealthCheck.add(channel);
        ClientChannel channel2 = new ClientChannel();
        setChannelConnected(channel2.serverCnx);
        ByteBuf cmdSubscribe2 = Commands.newSubscribe(tName, sName, consumerId, requestId.incrementAndGet(),
                CommandSubscribe.SubType.Exclusive, 0, cName2, 0);
        channel2.channel.writeInbound(cmdSubscribe2);
        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);

        // Since the feature "ConnectionLiveness" has been disabled, the fix
        // by https://github.com/apache/pulsar/pull/21183 will not be affected, so the client will still get an error.
        Object responseOfConnection2 = getResponse(channel2.channel, channel2.clientChannelHelper);
        assertTrue(responseOfConnection2 instanceof CommandError);
        assertTrue(((CommandError) responseOfConnection2).getMessage()
                .contains("Exclusive consumer is already connected"));
        assertEquals(topicRef.getSubscription(sName).getConsumers().size(), 1);
        assertEquals(topicRef.getSubscription(sName).getConsumers().iterator().next().consumerName(), cName1);
        backGroundExecutor.close();

        // cleanup.
        channel.finish();
        channel2.close();
        // Reset configuration.
        pulsar.getConfig().setConnectionLivenessCheckTimeoutMillis(5000);
    }

    /**
     * When a channel typed "EmbeddedChannel", once we call channel.execute(runnable), there is no background thread
     * to run it.
     * So starting a background thread to trigger the tasks in the queue.
     */
    private BackGroundExecutor startBackgroundExecutorForEmbeddedChannel(final EmbeddedChannel channel) {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        ScheduledFuture scheduledFuture = executor.scheduleWithFixedDelay(() -> {
            channel.runPendingTasks();
        }, 100, 100, TimeUnit.MILLISECONDS);
        return new BackGroundExecutor(executor, scheduledFuture);
    }

    /**
     * Auto answer `Pong` for the `Cmd-Ping`.
     * Node: This will result in additional threads pop Command from the Command queue, so do not call this
     * method if the channel needs to accept other Command.
     */
    private BackGroundExecutor autoResponseForHeartBeat(EmbeddedChannel channel,
                                                        ClientChannelHelper clientChannelHelper) {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        ScheduledFuture scheduledFuture = executor.scheduleWithFixedDelay(() -> {
            tryPeekResponse(channel, clientChannelHelper);
        }, 100, 100, TimeUnit.MILLISECONDS);
        return new BackGroundExecutor(executor, scheduledFuture);
    }

    @AllArgsConstructor
    private static class BackGroundExecutor implements Closeable {

        private ScheduledExecutorService executor;

        private ScheduledFuture scheduledFuture;

        @Override
        public void close() throws IOException {
            if (scheduledFuture != null) {
                scheduledFuture.cancel(true);
            }
            executor.shutdown();
            try {
                // Don't let a run that is still going overlap with what the test does next on the channel
                executor.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }
    }

    private class ClientChannel implements Closeable {
        private ClientChannelHelper clientChannelHelper = new ClientChannelHelper();
        private ServerCnx serverCnx = new ServerCnx(pulsar);
        private EmbeddedChannel channel = new EmbeddedChannel(DefaultChannelId.newInstance(),
                new LengthFieldBasedFrameDecoder(
                5 * 1024 * 1024,
                0,
                4,
                0,
                4),
                serverCnx);
        public ClientChannel() {
            serverCnx.setAuthRole("");
        }
        public void close(){
            if (channel != null && channel.isActive()) {
                serverCnx.close();
                channel.close();
            }
        }
    }

    @Test
    public void testHandleProducer() throws Exception {
        final String tName = "persistent://public/default/test-topic";
        final long producerId = 1;
        final MutableInt requestId = new MutableInt(1);
        final MutableInt epoch = new MutableInt(1);
        final Map<String, String> metadata = Collections.emptyMap();
        final String pName = "p1";
        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // connect.
        ByteBuf cConnect = Commands.newConnect("none", "", null);
        channel.writeInbound(cConnect);
        assertEquals(serverCnx.getState(), State.Connected);
        assertTrue(getResponse() instanceof CommandConnected);

        // There is an in-progress producer registration.
        ByteBuf cProducer1 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        CompletableFuture existingFuture1 = new CompletableFuture();
        serverCnx.getProducers().put(producerId, existingFuture1);
        channel.writeInbound(cProducer1);
        Object response1 = getResponse();
        assertTrue(response1 instanceof CommandError);
        CommandError error1 = (CommandError) response1;
        assertEquals(error1.getError().toString(), ServerError.ServiceNotReady.toString());
        assertTrue(error1.getMessage().contains("already present on the connection"));

        // There is a failed registration.
        ByteBuf cProducer2 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        CompletableFuture existingFuture2 = new CompletableFuture();
        existingFuture2.completeExceptionally(new BrokerServiceException.ProducerBusyException("123"));
        serverCnx.getProducers().put(producerId, existingFuture2);

        channel.writeInbound(cProducer2);
        Object response2 = getResponse();
        assertTrue(response2 instanceof CommandError);
        CommandError error2 = (CommandError) response2;
        assertEquals(error2.getError().toString(), ServerError.ProducerBusy.toString());
        assertTrue(error2.getMessage().contains("already failed to register present on the connection"));

        // There is an successful registration.
        ByteBuf cProducer3 = Commands.newProducer(tName, producerId, requestId.incrementAndGet(),
                pName, false, metadata, null, epoch.incrementAndGet(), false,
                ProducerAccessMode.Shared, Optional.empty(), false);
        CompletableFuture existingFuture3 = new CompletableFuture();
        org.apache.pulsar.broker.service.Producer serviceProducer =
                mock(org.apache.pulsar.broker.service.Producer.class);
        when(serviceProducer.getProducerName()).thenReturn(pName);
        when(serviceProducer.getSchemaVersion()).thenReturn(new EmptyVersion());
        existingFuture3.complete(serviceProducer);
        serverCnx.getProducers().put(producerId, existingFuture3);

        channel.writeInbound(cProducer3);
        Object response3 = getResponse();
        assertTrue(response3 instanceof CommandProducerSuccess);
        CommandProducerSuccess cProducerSuccess = (CommandProducerSuccess) response3;
        assertEquals(cProducerSuccess.getProducerName(), pName);

        // cleanup.
        channel.finish();
    }

    // This test used to be in the ServerCnxAuthorizationTest class, but it was migrated here because the mocking
    // in that class was too extensive. There is some overlap with this test and other tests in this class. The primary
    // role of this test is verifying that the correct role and AuthenticationDataSource are passed to the
    // AuthorizationService.
    public void testVerifyOriginalPrincipalWithoutAuthDataForwardedFromProxy() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(false);
        svcConfig.setProxyRoles(Collections.singleton("pass.pass"));

        svcConfig.setAuthorizationProvider("org.apache.pulsar.broker.auth.MockAuthorizationProvider");
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // Connect
        // This client role integrates with the MockAuthenticationProvider and MockAuthorizationProvider
        // to pass authentication and fail authorization
        String proxyRole = "pass.pass";
        String clientRole = "pass.fail";
        ByteBuf connect = Commands.newConnect(authMethodName, proxyRole, "test", "localhost",
                clientRole, null, null);
        channel.writeInbound(connect);
        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);
        assertThat(serverCnx.getOriginalAuthData()).isSameAs(AuthenticationDataForwarded.INSTANCE);
        assertThat(serverCnx.getAuthenticationData()).isSameAs(AuthenticationDataForwarded.INSTANCE);
        assertNull(serverCnx.getOriginalAuthState());
        assertEquals(serverCnx.getOriginalPrincipal(), clientRole);
        assertEquals(serverCnx.getAuthData().getCommandData(), proxyRole);
        assertEquals(serverCnx.getAuthRole(), proxyRole);
        assertEquals(serverCnx.getAuthState().getAuthRole(), proxyRole);

        // Lookup
        TopicName topicName = TopicName.get("persistent://public/default/test-topic");
        ByteBuf lookup = Commands.newLookup(topicName.toString(), false, 1);
        channel.writeInbound(lookup);
        Object lookupResponse = getResponse();
        assertTrue(lookupResponse instanceof CommandLookupTopicResponse);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getRequestId(), 1);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.LOOKUP, clientRole, proxyRole,
                        serverCnx.getOriginalAuthData(), serverCnx.getAuthData());

        // producer
        ByteBuf producer = Commands.newProducer(topicName.toString(), 1, 2, "test-producer", new HashMap<>(), false);
        channel.writeInbound(producer);
        Object producerResponse = getResponse();
        assertTrue(producerResponse instanceof CommandError);
        assertEquals(((CommandError) producerResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) producerResponse).getRequestId(), 2);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.PRODUCE, clientRole, proxyRole,
                        serverCnx.getOriginalAuthData(), serverCnx.getAuthData());
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.LOOKUP, clientRole, proxyRole,
                        serverCnx.getOriginalAuthData(), serverCnx.getAuthData());

        // consumer
        String subscriptionName = "test-subscribe";
        ByteBuf subscribe = Commands.newSubscribe(topicName.toString(), subscriptionName, 1, 3,
                CommandSubscribe.SubType.Shared, 0, "consumer", 0);
        channel.writeInbound(subscribe);
        Object subscribeResponse = getResponse();
        assertTrue(subscribeResponse instanceof CommandError);
        assertEquals(((CommandError) subscribeResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) subscribeResponse).getRequestId(), 3);
        verify(authorizationService, times(1)).allowTopicOperationAsync(
                eq(topicName), eq(TopicOperation.CONSUME),
                eq(clientRole), eq(proxyRole), argThat(arg -> {
                    assertTrue(arg instanceof AuthenticationDataSubscription);
                    AuthenticationDataSubscription authData = (AuthenticationDataSubscription) arg;
                    assertThat(authData.getAuthData()).isSameAs(AuthenticationDataForwarded.INSTANCE);
                    assertNull(authData.getCommandData());
                    assertEquals(authData.getSubscription(), subscriptionName);
                    return true;
                }), argThat(arg -> {
                    assertTrue(arg instanceof AuthenticationDataSubscription);
                    AuthenticationDataSubscription authData = (AuthenticationDataSubscription) arg;
                    assertEquals(authData.getCommandData(), proxyRole);
                    assertEquals(authData.getSubscription(), subscriptionName);
                    return true;
                }));
    }

    // This test used to be in the ServerCnxAuthorizationTest class, but it was migrated here because the mocking
    // in that class was too extensive. There is some overlap with this test and other tests in this class. The primary
    // role of this test is verifying that the correct role and AuthenticationDataSource are passed to the
    // AuthorizationService.
    @Test
    public void testVerifyAuthRoleAndAuthDataFromDirectConnectionBroker() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);

        svcConfig.setAuthorizationProvider("org.apache.pulsar.broker.auth.MockAuthorizationProvider");
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // connect
        // This client role integrates with the MockAuthenticationProvider and MockAuthorizationProvider
        // to pass authentication and fail authorization
        String clientRole = "pass.fail";
        ByteBuf connect = Commands.newConnect(authMethodName, clientRole, "test");
        channel.writeInbound(connect);

        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);
        assertNull(serverCnx.getOriginalAuthData());
        assertNull(serverCnx.getOriginalAuthState());
        assertNull(serverCnx.getOriginalPrincipal());
        assertEquals(serverCnx.getAuthData().getCommandData(), clientRole);
        assertEquals(serverCnx.getAuthRole(), clientRole);
        assertEquals(serverCnx.getAuthState().getAuthRole(), clientRole);

        // lookup
        TopicName topicName = TopicName.get("persistent://public/default/test-topic");
        ByteBuf lookup = Commands.newLookup(topicName.toString(), false, 1);
        channel.writeInbound(lookup);
        Object lookupResponse = getResponse();
        assertTrue(lookupResponse instanceof CommandLookupTopicResponse);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandLookupTopicResponse) lookupResponse).getRequestId(), 1);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.LOOKUP, clientRole, serverCnx.getAuthData());

        // producer
        ByteBuf producer = Commands.newProducer(topicName.toString(), 1, 2, "test-producer", new HashMap<>(), false);
        channel.writeInbound(producer);
        Object producerResponse = getResponse();
        assertTrue(producerResponse instanceof CommandError);
        assertEquals(((CommandError) producerResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) producerResponse).getRequestId(), 2);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.PRODUCE, clientRole, serverCnx.getAuthData());

        // consumer
        String subscriptionName = "test-subscribe";
        ByteBuf subscribe = Commands.newSubscribe(topicName.toString(), subscriptionName, 1, 3,
                CommandSubscribe.SubType.Shared, 0, "consumer", 0);
        channel.writeInbound(subscribe);
        Object subscribeResponse = getResponse();
        assertTrue(subscribeResponse instanceof CommandError);
        assertEquals(((CommandError) subscribeResponse).getError(), ServerError.AuthorizationError);
        assertEquals(((CommandError) subscribeResponse).getRequestId(), 3);
        verify(authorizationService, times(1)).allowTopicOperationAsync(
                eq(topicName), eq(TopicOperation.CONSUME),
                eq(clientRole), argThat(arg -> {
                    assertTrue(arg instanceof AuthenticationDataSubscription);
                    assertEquals(arg.getCommandData(), clientRole);
                    assertEquals(arg.getSubscription(), subscriptionName);
                    return true;
                }));
    }

    @DataProvider
    public Object[][] rolesOfConnection() {
        return new Object[][]{
                // original principal of the connection, role that is no longer allowed, credentials have expired
                {"pass.client", "pass.proxy", false},
                {"pass.client", "pass.client", false},
                {"pass.client", "pass.proxy", true},
                {"pass.client", "pass.client", true},
                {WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE, "pass.proxy", false},
                {null, "pass.direct", false},
                {null, "pass.direct", true},
        };
    }

    @Test(timeOut = 30000, dataProvider = "rolesOfConnection")
    public void testCheckPermissionsRequiresAllRolesOfConnection(String originalPrincipal, String removedRole,
                                                                 boolean expired) throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider =
                expired ? new MockAlwaysExpiredAuthenticationProvider() : new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Set.of("pass.proxy"));
        svcConfig.setAuthorizationProvider(MockAuthorizationProvider.class.getName());
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        String role = originalPrincipal == null ? "pass.direct" : "pass.proxy";
        // The placeholder of the WebSocket service has no permissions of its own.
        boolean checksOriginalPrincipal = "pass.client".equals(originalPrincipal);
        Set<String> allowedRoles = ConcurrentHashMap.newKeySet();
        allowedRoles.add(role);
        if (checksOriginalPrincipal) {
            allowedRoles.add(originalPrincipal);
        }
        // Once set, the proxy role is refused with the credentials it connected with.
        AtomicBoolean refuseProxyCredentials = new AtomicBoolean();
        doAnswer(invocation -> {
            String checkedRole = invocation.getArgument(2);
            boolean refused = refuseProxyCredentials.get() && checkedRole.equals("pass.proxy")
                    && !isForwardedData(invocation.getArgument(3));
            return CompletableFuture.completedFuture(!refused && allowedRoles.contains(checkedRole));
        })
                .when(authorizationService).allowTopicOperationAsync(any(TopicName.class), any(TopicOperation.class),
                        anyString(), any(AuthenticationDataSource.class));

        resetChannel();
        serverCnx.cancelKeepAliveTask();
        channel.writeInbound(originalPrincipal == null
                ? Commands.newConnect(authMethodName, role, "test")
                : Commands.newConnect(authMethodName, role, "test", "localhost", originalPrincipal,
                        originalPrincipal, authMethodName));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        channel.writeInbound(Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false));
        assertThat(getResponse()).isInstanceOf(CommandProducerSuccess.class);
        channel.writeInbound(Commands.newSubscribe(successTopicName, successSubName, 1 /* consumer id */,
                2 /* request id */, SubType.Exclusive, 0, "test" /* consumer name */, 0));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);

        PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();
        Producer producer = topic.getProducers().get("prod-name");
        Consumer consumer = topic.getSubscription(successSubName).getConsumers().get(0);

        @Cleanup
        TestLogAppender logAppender = TestLogAppender.create(ServerCnx.class);

        // Nothing changes while all roles are allowed.
        clearInvocations(authorizationService);
        refuseProxyCredentials.set(expired);
        producer.checkPermissionsAsync().get();
        consumer.checkPermissionsAsync().get();
        channel.runPendingTasks();
        assertThat(channel.outboundMessages()).isEmpty();
        assertThat(topic.getProducers()).containsKey("prod-name");
        assertThat(topic.getSubscription(successSubName).getConsumers()).containsExactly(consumer);
        assertThat(countNotAuthorizedWarnings(logAppender)).isZero();

        // Each role is checked with its own authentication data. The proxy role is also checked by its name when it is
        // refused after its credentials have expired.
        TopicName topicName = TopicName.get(successTopicName);
        verifyPermissionChecks(authorizationService, topicName, role, serverCnx.getAuthData());
        if (checksOriginalPrincipal && expired) {
            verifyPermissionChecks(authorizationService, topicName, role, AuthenticationDataForwarded.INSTANCE);
        }
        if (checksOriginalPrincipal) {
            verifyPermissionChecks(authorizationService, topicName, originalPrincipal,
                    serverCnx.getOriginalAuthData());
        } else if (originalPrincipal != null) {
            verify(authorizationService, never()).allowTopicOperationAsync(any(), any(), eq(originalPrincipal), any());
        }

        allowedRoles.remove(removedRole);
        producer.checkPermissionsAsync().get();
        assertThat(getResponse()).isInstanceOf(CommandCloseProducer.class);
        assertThat(countNotAuthorizedWarnings(logAppender)).isEqualTo(1);
        consumer.checkPermissionsAsync().get();
        assertThat(getResponse()).isInstanceOf(CommandCloseConsumer.class);
        assertThat(countNotAuthorizedWarnings(logAppender)).isEqualTo(2);
        assertThat(topic.getProducers()).isEmpty();
        assertThat(topic.getSubscription(successSubName).getConsumers()).isEmpty();
        if (!checksOriginalPrincipal || !expired) {
            verify(authorizationService, never()).allowTopicOperationAsync(any(), any(), any(),
                    argThat(ServerCnxTest::isForwardedData));
        }
        channel.finish();
    }

    @DataProvider
    public Object[][] emptyProxyRoles() {
        // An empty setting is parsed to a HashSet. The default is a TreeSet, which does not accept null.
        return new Object[][]{{new HashSet<String>()}, {new TreeSet<String>()}};
    }

    @Test(timeOut = 30000, dataProvider = "emptyProxyRoles")
    public void testCheckPermissionsOfConnectionWithoutConnectCommand(Set<String> proxyRoles) throws Exception {
        svcConfig.setProxyRoles(proxyRoles);
        svcConfig.setAuthorizationProvider(MockAuthorizationProvider.class.getName());
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);
        AtomicBoolean allowed = new AtomicBoolean(true);
        doAnswer(invocation -> CompletableFuture.completedFuture(
                allowed.get() && "pass.client".equals(invocation.getArgument(2))))
                .when(authorizationService).allowTopicOperationAsync(any(TopicName.class), any(TopicOperation.class),
                        any(), any(AuthenticationDataSource.class));

        // Like a protocol handler, the connection authenticates its client itself and only provides the data.
        AuthenticationDataSource authData = new AuthenticationDataCommand("pass.client");
        ServerCnx cnx = new ServerCnx(pulsar) {
            @Override
            public AuthenticationDataSource getAuthenticationData() {
                return authData;
            }
        };
        EmbeddedChannel cnxChannel = new EmbeddedChannel(cnx);
        cnx.cancelKeepAliveTask();
        Topic topic = mock(Topic.class);
        when(topic.getName()).thenReturn(successTopicName);
        when(topic.getBrokerService()).thenReturn(brokerService);
        HierarchyTopicPolicies policies = new HierarchyTopicPolicies();
        policies.getMaxUnackedMessagesOnConsumer().updateBrokerValue(0);
        when(topic.getHierarchyTopicPolicies()).thenReturn(policies);
        org.apache.pulsar.broker.service.Subscription subscription =
                mock(org.apache.pulsar.broker.service.Subscription.class);
        when(subscription.getTopic()).thenReturn(topic);
        when(subscription.getTopicName()).thenReturn(successTopicName);
        when(subscription.getName()).thenReturn(successSubName);
        Producer producer = spy(new Producer(topic, cnx, 1 /* producer id */, "prod-name", "pass.client", false,
                null, SchemaVersion.Latest, 0, false, org.apache.pulsar.common.api.proto.ProducerAccessMode.Shared,
                Optional.empty(), true));
        Consumer consumer = spy(new Consumer(subscription, SubType.Exclusive, successTopicName, 1 /* consumer id */,
                0, "test" /* consumer name */, true, cnx, "pass.client", Collections.emptyMap(), false,
                null, MessageId.latest, DEFAULT_CONSUMER_EPOCH));
        doReturn(CompletableFuture.completedFuture(null)).when(producer).disconnect();
        doNothing().when(consumer).disconnect();

        producer.checkPermissionsAsync().get();
        consumer.checkPermissionsAsync().get();
        verify(producer, never()).disconnect();
        verify(consumer, never()).disconnect();
        verifyPermissionChecks(authorizationService, TopicName.get(successTopicName), "pass.client", authData);

        allowed.set(false);
        producer.checkPermissionsAsync().get();
        consumer.checkPermissionsAsync().get();
        verify(producer).disconnect();
        verify(consumer).disconnect();
        cnxChannel.finish();
    }

    private static long countNotAuthorizedWarnings(TestLogAppender logAppender) {
        return logAppender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.WARN && event.getMessage().getFormattedMessage()
                        .contains("Role or OriginalRole is not authorized to perform operation on topic"))
                .count();
    }

    private static boolean isForwardedData(AuthenticationDataSource authData) {
        return authData == AuthenticationDataForwarded.INSTANCE
                || authData instanceof AuthenticationDataSubscription subscriptionData
                && subscriptionData.getAuthData() == AuthenticationDataForwarded.INSTANCE;
    }

    private void verifyPermissionChecks(AuthorizationService authorizationService, TopicName topicName, String role,
                                        AuthenticationDataSource authData) {
        verify(authorizationService, atLeastOnce()).allowTopicOperationAsync(eq(topicName),
                eq(TopicOperation.PRODUCE), eq(role),
                same(authData));
        verify(authorizationService, atLeastOnce()).allowTopicOperationAsync(eq(topicName),
                eq(TopicOperation.CONSUME), eq(role),
                argThat(arg -> arg instanceof AuthenticationDataSubscription subscriptionData
                        && subscriptionData.getAuthData() == authData
                        && successSubName.equals(subscriptionData.getSubscription())));
    }

    /**
     * PIP-460/PIP-466: ScalableTopicLookup must require {@link TopicOperation#LOOKUP} on the parent
     * topic, and ScalableTopicSubscribe must require {@link TopicOperation#CONSUME} with the
     * subscription. ScalableTopicClose carries no authorization (the session is per-connection).
     */
    @Test
    public void testScalableTopicCommandsRequireTopicAuthorization() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);

        svcConfig.setAuthorizationProvider("org.apache.pulsar.broker.auth.MockAuthorizationProvider");
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        // Pre-stub the scalable-topic prerequisites so authorization (not service availability)
        // is what determines the response. The mocks are never invoked because authorization fails first.
        when(brokerService.getScalableTopicService()).thenReturn(
                mock(org.apache.pulsar.broker.service.scalable.ScalableTopicService.class));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // Connect with a role that passes authentication and fails authorization in MockAuthorizationProvider.
        String clientRole = "pass.fail";
        ByteBuf connect = Commands.newConnect(authMethodName, clientRole, "test");
        channel.writeInbound(connect);
        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);

        String topicStr = "persistent://public/default/test-scalable-topic";
        TopicName topicName = TopicName.get(topicStr);

        // ScalableTopicLookup -> CommandScalableTopicUpdate with AuthorizationError
        long sessionId = 100L;
        ByteBuf lookup = Commands.newScalableTopicLookup(sessionId, topicStr);
        channel.writeInbound(lookup);
        Object lookupResponse = getResponse();
        assertTrue(lookupResponse instanceof CommandScalableTopicUpdate);
        CommandScalableTopicUpdate update = (CommandScalableTopicUpdate) lookupResponse;
        assertEquals(update.getSessionId(), sessionId);
        assertTrue(update.hasError());
        assertEquals(update.getError(), ServerError.AuthorizationError);
        verify(authorizationService, times(1))
                .allowTopicOperationAsync(topicName, TopicOperation.LOOKUP, clientRole, serverCnx.getAuthData());

        // ScalableTopicSubscribe -> CommandScalableTopicSubscribeResponse with AuthorizationError
        String subscriptionName = "test-scalable-sub";
        long requestId = 200L;
        ByteBuf subscribe = Commands.newScalableTopicSubscribe(requestId, topicStr, subscriptionName,
                "test-consumer", 1L, ScalableConsumerType.STREAM);
        channel.writeInbound(subscribe);
        Object subscribeResponse = getResponse();
        assertTrue(subscribeResponse instanceof CommandScalableTopicSubscribeResponse);
        CommandScalableTopicSubscribeResponse subResp = (CommandScalableTopicSubscribeResponse) subscribeResponse;
        assertEquals(subResp.getRequestId(), requestId);
        assertTrue(subResp.hasError());
        assertEquals(subResp.getError(), ServerError.AuthorizationError);
        verify(authorizationService, times(1)).allowTopicOperationAsync(
                eq(topicName), eq(TopicOperation.CONSUME), eq(clientRole), argThat(arg -> {
                    assertTrue(arg instanceof AuthenticationDataSubscription);
                    AuthenticationDataSubscription authData = (AuthenticationDataSubscription) arg;
                    assertEquals(authData.getSubscription(), subscriptionName);
                    return true;
                }));

        // ScalableTopicClose for an unknown sessionId is an idempotent no-op: no response, no error.
        ByteBuf close = Commands.newScalableTopicClose(99999L);
        channel.writeInbound(close);
        channel.runPendingTasks();
        assertTrue(channel.outboundMessages().isEmpty(),
                "ScalableTopicClose for an unknown session must not emit any response");

        channel.finish();
    }

    /**
     * PIP-486 clean leave ordering: an unsubscribe arriving while the registration is still
     * in flight must chain behind it — never answer as an idempotent no-op and let the
     * registration complete afterwards (the client's subscribe can time out while the
     * broker-side registration is still running).
     */
    @Test(timeOut = 30000)
    public void testScalableTopicUnsubscribeChainsBehindInFlightRegistration() throws Exception {
        var scalableTopicService =
                mock(org.apache.pulsar.broker.service.scalable.ScalableTopicService.class);
        when(brokerService.getScalableTopicService()).thenReturn(scalableTopicService);
        var registration = new CompletableFuture<
                org.apache.pulsar.broker.service.scalable.ConsumerAssignment>();
        when(scalableTopicService.registerConsumer(any(), anyString(), anyString(), anyLong(),
                any(), any())).thenReturn(registration);
        when(scalableTopicService.unregisterConsumer(any(), anyString(), anyString(), anyLong(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertTrue(getResponse() instanceof CommandConnected);

        channel.writeInbound(Commands.newScalableTopicSubscribe(400L,
                "topic://public/default/scalable-inflight", "sub", "c1", 7L,
                ScalableConsumerType.STREAM));
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(401L, 7L));
        channel.runPendingTasks();
        assertTrue(channel.outboundMessages().isEmpty(),
                "no response may be sent while the registration is still in flight");
        verify(scalableTopicService, times(0))
                .unregisterConsumer(any(), anyString(), anyString(), anyLong(), any());

        // The registration completes: the subscribe answers, and only then does the queued
        // unsubscribe run its unregister and answer success.
        registration.complete(new org.apache.pulsar.broker.service.scalable.ConsumerAssignment(
                1L, Collections.emptyList()));
        channel.runPendingTasks();
        // Both answers are released now (their relative order is a CompletableFuture
        // callback-ordering detail): the subscribe response, and the unsubscribe success.
        Object first = getResponse();
        Object second = getResponse();
        assertTrue(first instanceof CommandScalableTopicSubscribeResponse
                        || second instanceof CommandScalableTopicSubscribeResponse,
                first + " / " + second);
        CommandSuccess success = (CommandSuccess)
                (first instanceof CommandSuccess ? first : second);
        assertEquals(success.getRequestId(), 401L);
        verify(scalableTopicService, times(1))
                .unregisterConsumer(any(), anyString(), anyString(), eq(7L), any());

        channel.finish();
    }

    /**
     * A scalable topic controller that stops serving makes the consumers connected to it subscribe
     * again. There's no command closing a single scalable consumer session: their connection is
     * closed.
     */
    @Test(timeOut = 30000)
    public void testCloseScalableConsumerSessionClosesTheConnection() throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertTrue(getResponse() instanceof CommandConnected);

        serverCnx.closeScalableConsumerSession(7L);
        serverCnx.closeScalableConsumerSession(8L);

        assertFalse(channel.isActive());
        channel.finish();
    }

    /**
     * PIP-486 clean leave: unsubscribe for an unknown consumer id is an idempotent success; a
     * failed unregister answers an error and keeps the per-connection registration ref (so the
     * grace fallback and a retry both still work); a successful retry then removes it, and a
     * repeat unsubscribe is again an idempotent success.
     */
    @Test(timeOut = 30000)
    public void testScalableTopicUnsubscribeIdempotencyAndErrorPath() throws Exception {
        var scalableTopicService =
                mock(org.apache.pulsar.broker.service.scalable.ScalableTopicService.class);
        when(brokerService.getScalableTopicService()).thenReturn(scalableTopicService);

        resetChannel();
        ByteBuf connect = Commands.newConnect("none", "", null);
        channel.writeInbound(connect);
        assertTrue(getResponse() instanceof CommandConnected);

        // Unknown consumer id: idempotent success.
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(300L, 999L));
        Object response = getResponse();
        assertTrue(response instanceof CommandSuccess, String.valueOf(response));
        assertEquals(((CommandSuccess) response).getRequestId(), 300L);

        // Register a consumer so the connection records its registration ref.
        when(scalableTopicService.registerConsumer(any(), anyString(), anyString(), anyLong(),
                any(), any())).thenReturn(CompletableFuture.completedFuture(
                        new org.apache.pulsar.broker.service.scalable.ConsumerAssignment(
                                1L, Collections.emptyList())));
        channel.writeInbound(Commands.newScalableTopicSubscribe(301L,
                "topic://public/default/scalable-unsub", "sub", "c1", 5L,
                ScalableConsumerType.STREAM));
        assertTrue(getResponse() instanceof CommandScalableTopicSubscribeResponse);

        // Failing unregister: error response, ref retained.
        when(scalableTopicService.unregisterConsumer(any(), anyString(), anyString(), anyLong(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("store down")));
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(302L, 5L));
        response = getResponse();
        assertTrue(response instanceof CommandError, String.valueOf(response));
        assertEquals(((CommandError) response).getRequestId(), 302L);

        // Retry after the failure actually retries the unregister (the ref survived).
        when(scalableTopicService.unregisterConsumer(any(), anyString(), anyString(), anyLong(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(303L, 5L));
        response = getResponse();
        assertTrue(response instanceof CommandSuccess, String.valueOf(response));
        assertEquals(((CommandSuccess) response).getRequestId(), 303L);
        verify(scalableTopicService, times(2)).unregisterConsumer(any(), anyString(), anyString(), anyLong(), any());

        // The ref is gone now: one more unsubscribe is an idempotent success with no new call.
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(304L, 5L));
        response = getResponse();
        assertTrue(response instanceof CommandSuccess, String.valueOf(response));
        verify(scalableTopicService, times(2)).unregisterConsumer(any(), anyString(), anyString(), anyLong(), any());

        channel.finish();
    }

    /**
     * A scalable subscribe is answered with the assignment the coordinator pushes the consumer while
     * registering it, so a rebalance pushed before the registration completes (another member
     * registering) follows the response instead of overtaking it. Both carry the same layout epoch:
     * a client that got the older response last would keep it.
     */
    @Test(timeOut = 30000)
    public void testScalableTopicSubscribeAnsweredInCoordinatorOrder() throws Exception {
        ScalableTopicService scalableTopicService = mock(ScalableTopicService.class);
        when(brokerService.getScalableTopicService()).thenReturn(scalableTopicService);
        CompletableFuture<ConsumerAssignment> registration = new CompletableFuture<>();
        AtomicReference<ConsumerSession> session = new AtomicReference<>();
        // As the coordinator does: push the registering consumer its assignment, and complete the
        // registration afterwards.
        when(scalableTopicService.registerConsumer(any(), anyString(), anyString(), anyLong(), any(), any()))
                .thenAnswer(invocation -> {
                    session.set(new ConsumerSession("c1", 7L, invocation.getArgument(5),
                            Duration.ofMinutes(1), mock(ScheduledExecutorService.class), () -> {}, log));
                    session.get().sendAssignmentUpdate(scalableAssignment(0L, 1L));
                    return registration;
                });

        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertTrue(getResponse() instanceof CommandConnected);

        channel.writeInbound(Commands.newScalableTopicSubscribe(500L,
                "topic://public/default/scalable-order", "group", "c1", 7L,
                ScalableConsumerType.CHECKPOINT));
        Awaitility.await().until(() -> session.get() != null);
        // A second member registers before this registration completes: c1 keeps only segment 0.
        session.get().sendAssignmentUpdate(scalableAssignment(0L));
        registration.complete(scalableAssignment(0L, 1L));

        Object first = getResponse();
        assertTrue(first instanceof CommandScalableTopicSubscribeResponse, String.valueOf(first));
        assertEquals(((CommandScalableTopicSubscribeResponse) first).getRequestId(), 500L);
        assertEquals(((CommandScalableTopicSubscribeResponse) first).getAssignment().getSegmentsCount(), 2);
        Object second = getResponse();
        assertTrue(second instanceof CommandScalableTopicAssignmentUpdate, String.valueOf(second));
        assertEquals(((CommandScalableTopicAssignmentUpdate) second).getConsumerId(), 7L);
        assertEquals(((CommandScalableTopicAssignmentUpdate) second).getAssignment().getSegmentsCount(), 1);
        channel.runPendingTasks();
        assertTrue(channel.outboundMessages().isEmpty(),
                "the completed registration must not answer the subscribe again");

        channel.finish();
    }

    /**
     * A registration that fails after the coordinator's push answered the subscribe sends no error
     * for the already answered request, and keeps the registration ref: the coordinator holds the
     * session, so the consumer's unsubscribe must still reach it.
     */
    @Test(timeOut = 30000)
    public void testScalableTopicSubscribeFailingAfterAnswerKeepsRegistration() throws Exception {
        ScalableTopicService scalableTopicService = mock(ScalableTopicService.class);
        when(brokerService.getScalableTopicService()).thenReturn(scalableTopicService);
        when(scalableTopicService.registerConsumer(any(), anyString(), anyString(), anyLong(), any(), any()))
                .thenAnswer(invocation -> {
                    new ConsumerSession("c1", 7L, invocation.getArgument(5), Duration.ofMinutes(1),
                            mock(ScheduledExecutorService.class), () -> {}, log)
                            .sendAssignmentUpdate(scalableAssignment(0L));
                    return CompletableFuture.failedFuture(new RuntimeException("failed after registering"));
                });
        when(scalableTopicService.unregisterConsumer(any(), anyString(), anyString(), anyLong(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertTrue(getResponse() instanceof CommandConnected);

        channel.writeInbound(Commands.newScalableTopicSubscribe(600L,
                "topic://public/default/scalable-late-failure", "group", "c1", 7L,
                ScalableConsumerType.CHECKPOINT));
        Object response = getResponse();
        assertTrue(response instanceof CommandScalableTopicSubscribeResponse, String.valueOf(response));
        assertFalse(((CommandScalableTopicSubscribeResponse) response).hasError());
        channel.runPendingTasks();
        assertTrue(channel.outboundMessages().isEmpty(), "no error may follow the answered subscribe");

        // The ref was kept: the unsubscribe reaches the coordinator instead of answering as a no-op.
        channel.writeInbound(Commands.newScalableTopicUnsubscribe(601L, 7L));
        Object unsubscribed = getResponse();
        assertTrue(unsubscribed instanceof CommandSuccess, String.valueOf(unsubscribed));
        verify(scalableTopicService).unregisterConsumer(any(), anyString(), anyString(), eq(7L), any());

        channel.finish();
    }

    @DataProvider
    public Object[][] notLeaderFailures() {
        Throwable failure = new NotControllerLeaderException("not the leader");
        return new Object[][]{{failure}, {new CompletionException(new CompletionException(failure))}};
    }

    @Test(timeOut = 30000, dataProvider = "notLeaderFailures")
    public void testScalableTopicSubscribeAtBrokerThatDoesNotLeadAnswersNotReady(Throwable failure)
            throws Exception {
        ScalableTopicService scalableTopicService = mock(ScalableTopicService.class);
        when(brokerService.getScalableTopicService()).thenReturn(scalableTopicService);
        when(scalableTopicService.registerConsumer(any(), anyString(), anyString(), anyLong(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(failure));

        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertTrue(getResponse() instanceof CommandConnected);

        channel.writeInbound(Commands.newScalableTopicSubscribe(610L,
                "topic://public/default/scalable-not-leader", "group", "c1", 7L, ScalableConsumerType.STREAM));
        Object response = getResponse();
        assertTrue(response instanceof CommandScalableTopicSubscribeResponse, String.valueOf(response));
        assertEquals(((CommandScalableTopicSubscribeResponse) response).getError(), ServerError.ServiceNotReady);

        channel.finish();
    }

    private static ConsumerAssignment scalableAssignment(long... segmentIds) {
        List<ConsumerAssignment.AssignedSegment> segments = new ArrayList<>();
        for (long segmentId : segmentIds) {
            int start = (int) segmentId * 0x8000;
            segments.add(new ConsumerAssignment.AssignedSegment(segmentId, HashRange.of(start, start + 0x7FFF),
                    "segment://public/default/scalable-order/" + segmentId, List.of()));
        }
        return new ConsumerAssignment(1L, segments);
    }

    @Test
    public void testRefreshOriginalPrincipalWithAuthDataForwardedFromProxy() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockMutableAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthenticateOriginalAuthData(true);
        svcConfig.setProxyRoles(Collections.singleton("pass.proxy"));

        resetChannel();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        String proxyRole = "pass.proxy";
        String clientRole = "pass.client";
        ByteBuf connect = Commands.newConnect(authMethodName, proxyRole, "test", "localhost",
                clientRole, clientRole, authMethodName);
        channel.writeInbound(connect);
        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);
        assertEquals(serverCnx.getOriginalAuthData().getCommandData(), clientRole);
        assertEquals(serverCnx.getOriginalAuthState().getAuthRole(), clientRole);
        assertEquals(serverCnx.getOriginalPrincipal(), clientRole);
        assertEquals(serverCnx.getAuthData().getCommandData(), proxyRole);
        assertEquals(serverCnx.getAuthRole(), proxyRole);
        assertEquals(serverCnx.getAuthState().getAuthRole(), proxyRole);

        // Request refreshing the original auth.
        // Expected:
        // 1. Original role and original data equals to "pass.RefreshOriginAuthData".
        // 2. The broker disconnects the client, because the new role doesn't equal the old role.
        String newClientRole = "pass.RefreshOriginAuthData";
        ByteBuf refreshAuth = Commands.newAuthResponse(authMethodName,
                AuthData.of(newClientRole.getBytes(StandardCharsets.UTF_8)), 0, "test");
        channel.writeInbound(refreshAuth);

        assertEquals(serverCnx.getOriginalAuthData().getCommandData(), newClientRole);
        assertEquals(serverCnx.getOriginalAuthState().getAuthRole(), newClientRole);
        assertEquals(serverCnx.getAuthData().getCommandData(), proxyRole);
        assertEquals(serverCnx.getAuthRole(), proxyRole);
        assertEquals(serverCnx.getAuthState().getAuthRole(), proxyRole);

        assertFalse(channel.isOpen());
        assertFalse(channel.isActive());
    }

    @Test(timeOut = 30000)
    public void testProducerCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        // test PRODUCER success case
        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();

        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        // test PRODUCER error case
        clientCommand = Commands.newProducer(failTopicName, 2, 2,
                "prod-name-2", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        assertTrue(getResponse() instanceof CommandError);
        assertFalse(pulsar.getBrokerService().getTopicReference(failTopicName).isPresent());

        channel.finish();
        assertEquals(topicRef.getProducers().size(), 0);
    }

    @Test(timeOut = 5000)
    public void testDuplicateConcurrentProducerCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        CompletableFuture<Optional<Topic>> delayFuture = new CompletableFuture<>();
        doReturn(delayFuture).when(brokerService).getTopicCreatingIfAllowed(any(TopicName.class), any());
        // Create producer first time
        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        // Create producer second time
        clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertTrue(response instanceof CommandError);
        CommandError error = (CommandError) response;
        assertEquals(error.getError(), ServerError.ServiceNotReady);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testProducerOnNotOwnedTopic() throws Exception {
        resetChannel();
        setChannelConnected();

        // Force the case where the broker doesn't own any topic
        doReturn(CompletableFuture.failedFuture(new ServiceUnitNotReadyException("failed"))).when(brokerService)
                .checkTopicNsOwnership(any(String.class));

        // test PRODUCER failure case
        ByteBuf clientCommand = Commands.newProducer(nonOwnedTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertEquals(response.getClass(), CommandError.class);

        CommandError errorResponse = (CommandError) response;
        assertEquals(errorResponse.getError(), ServerError.ServiceNotReady);

        assertFalse(pulsar.getBrokerService().getTopicReference(nonOwnedTopicName).isPresent());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testProducerCommandWithAuthorizationPositive() throws Exception {
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationService)
                .allowTopicOperationAsync(Mockito.any(),
                        Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthenticationEnabled(true);
        resetChannel();
        setChannelConnected();

        // test PRODUCER success case
        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertEquals(getResponse().getClass(), CommandProducerSuccess.class);

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();

        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        channel.finish();
        assertEquals(topicRef.getProducers().size(), 0);
    }

    @Test(timeOut = 30000)
    public void testNonExistentTopic() throws Exception {
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgs(AuthorizationService.class, svcConfig,
                        pulsar.getPulsarResources()));
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthorizationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);
        Field providerField = AuthorizationService.class.getDeclaredField("provider");
        providerField.setAccessible(true);
        PulsarAuthorizationProvider authorizationProvider =
                ownMock(spyWithClassAndConstructorArgs(PulsarAuthorizationProvider.class, svcConfig,
                        pulsar.getPulsarResources()));
        providerField.set(authorizationService, authorizationProvider);
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationProvider)
                .isSuperUser(Mockito.anyString(), Mockito.any(), Mockito.any());

        // Test producer creation
        resetChannel();
        setChannelConnected();
        ByteBuf newProducerCmd = Commands.newProducer(nonExistentTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(newProducerCmd);
        assertTrue(getResponse() instanceof CommandError);
        channel.finish();

        // Test consumer creation
        resetChannel();
        setChannelConnected();
        ByteBuf newSubscribeCmd = Commands.newSubscribe(nonExistentTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0);
        channel.writeInbound(newSubscribeCmd);
        assertTrue(getResponse() instanceof CommandError);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testClusterAccess() throws Exception {
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgs(AuthorizationService.class, svcConfig,
                        pulsar.getPulsarResources()));
        Field providerField = AuthorizationService.class.getDeclaredField("provider");
        providerField.setAccessible(true);
        PulsarAuthorizationProvider authorizationProvider =
                ownMock(spyWithClassAndConstructorArgs(PulsarAuthorizationProvider.class, svcConfig,
                        pulsar.getPulsarResources()));
        providerField.set(authorizationService, authorizationProvider);
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthorizationEnabled(true);
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationProvider)
                .isSuperUser(Mockito.anyString(), Mockito.any(), Mockito.any());
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationProvider)
                .validateTenantAdminAccess(Mockito.anyString(), Mockito.any(), Mockito.any());
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationProvider)
                .checkPermission(any(TopicName.class), Mockito.anyString(),
                        any(AuthAction.class));

        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testNonExistentTopicSuperUserAccess() throws Exception {
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgs(AuthorizationService.class, svcConfig,
                        pulsar.getPulsarResources()));
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthorizationEnabled(true);
        Field providerField = AuthorizationService.class.getDeclaredField("provider");
        providerField.setAccessible(true);
        PulsarAuthorizationProvider authorizationProvider =
                ownMock(spyWithClassAndConstructorArgs(PulsarAuthorizationProvider.class, svcConfig,
                        pulsar.getPulsarResources()));
        providerField.set(authorizationService, authorizationProvider);
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationProvider)
                .isSuperUser(Mockito.anyString(), Mockito.any(), Mockito.any());

        // Test producer creation
        resetChannel();
        setChannelConnected();
        ByteBuf newProducerCmd = Commands.newProducer(nonExistentTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(newProducerCmd);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(nonExistentTopicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);
        channel.finish();

        // Test consumer creation
        resetChannel();
        setChannelConnected();
        ByteBuf newSubscribeCmd = Commands.newSubscribe(nonExistentTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(newSubscribeCmd);
        topicRef = (PersistentTopic) brokerService.getTopicReference(nonExistentTopicName).get();
        assertNotNull(topicRef);
        assertTrue(topicRef.getSubscriptions().containsKey(successSubName));
        assertTrue(topicRef.getSubscription(successSubName).getDispatcher().isConsumerConnected());
        assertTrue(getResponse() instanceof CommandSuccess);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testProducerCommandWithAuthorizationNegative() throws Exception {
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationService)
                .allowTopicOperationAsync(Mockito.any(),
                        Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);
        doReturn("prod1").when(brokerService).generateUniqueProducerName();
        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                null, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandError);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSendCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        // test SEND success
        sendMessage();

        assertTrue(getResponse() instanceof CommandSendReceipt);
        channel.finish();
    }

    // The pending publish bytes of each send stay counted until the managed ledger addEntry callback completes,
    // like messages that wait for bookies in a real broker. The held completions are released in a finally block
    // so the shared per-thread tracker returns to zero even when the test fails.
    private final List<Object[]> heldPublishCompletions = new ArrayList<>();

    private void holdPublishCompletions() {
        heldPublishCompletions.clear();
        doAnswer(invocation -> {
            heldPublishCompletions.add(new Object[] { invocation.getArgument(2), invocation.getArgument(3) });
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());
    }

    private void completeHeldPublishes() {
        completeHeldPublishes(Integer.MAX_VALUE);
    }

    private void completeHeldPublishes(int maxCompletions) {
        List<Object[]> held = new ArrayList<>(heldPublishCompletions);
        held = held.subList(0, Math.min(maxCompletions, held.size()));
        heldPublishCompletions.removeAll(held);
        for (Object[] completion : held) {
            ((AddEntryCallback) completion[0]).addComplete(PositionFactory.create(-1, -1), null, completion[1]);
        }
        channel.runPendingTasks();
    }

    private void sendPublishBytes(long sequenceId, int payloadSize) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("prod-name")
                .setSequenceId(sequenceId);
        ByteBuf data = Unpooled.buffer(payloadSize);
        data.writeZero(payloadSize);
        ByteBuf clientCommand = ByteBufPair.coalesce(Commands.newSend(1 /* producer id */, sequenceId,
                1 /* num messages */, ChecksumType.None, messageMetadata, data));
        channel.writeInbound(Unpooled.copiedBuffer(clientCommand));
        clientCommand.release();
    }

    private void updateMaxMessagePublishBufferSizeInMB(String value) throws Exception {
        // The runtime effect of `pulsar-admin brokers update-dynamic-config`: BrokerService#configValueChanged
        // sets the field on the live ServiceConfiguration and notifies the registered listener.
        Method method = BrokerService.class.getDeclaredMethod("configValueChanged", String.class, String.class);
        method.setAccessible(true);
        method.invoke(brokerService, "maxMessagePublishBufferSizeInMB", value);
    }

    @Test(timeOut = 30000)
    public void testPublishBytesOverPerThreadLimitThrottlesConnection() throws Exception {
        // 4 MB across the 4 IO threads: 1 MB of pending publish bytes per IO thread.
        svcConfig.setNumIOThreads(4);
        svcConfig.setMaxMessagePublishBufferSizeInMB(4);
        resetChannel();
        setChannelConnected();
        holdPublishCompletions();

        channel.writeInbound(Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false));
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        try {
            sendPublishBytes(0, 600 * 1024);
            assertFalse(serverCnx.getThrottleTracker().hasThrottled(),
                    "600 KB of pending publish bytes must stay under the 1 MB per-IO-thread limit");

            sendPublishBytes(1, 600 * 1024);
            assertTrue(serverCnx.getThrottleTracker().hasThrottled(),
                    "About 1.2 MB of pending publish bytes must exceed the 1 MB per-IO-thread limit");
        } finally {
            completeHeldPublishes();
        }
    }

    @Test(timeOut = 30000)
    public void testDynamicMaxMessagePublishBufferSizeUpdateAppliesToExistingConnection() throws Exception {
        // 4 MB across the 4 IO threads: 1 MB of pending publish bytes per IO thread.
        svcConfig.setNumIOThreads(4);
        svcConfig.setMaxMessagePublishBufferSizeInMB(4);
        resetChannel();
        setChannelConnected();
        holdPublishCompletions();

        channel.writeInbound(Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false));
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        try {
            sendPublishBytes(0, 600 * 1024);
            assertFalse(serverCnx.getThrottleTracker().hasThrottled(),
                    "600 KB of pending publish bytes must stay under the 1 MB per-IO-thread limit");

            // Simulate `pulsar-admin brokers update-dynamic-config --config
            // maxMessagePublishBufferSizeInMB --value 16` while the connection is already open.
            updateMaxMessagePublishBufferSizeInMB("16");

            // 600 KB more brings the pending publish bytes to about 1.2 MB: over the old 1 MB per-IO-thread
            // limit, but well under the new 4 MB per-IO-thread limit. The setting is dynamic, so the new limit
            // must apply to connections that are already open.
            sendPublishBytes(1, 600 * 1024);
            assertFalse(serverCnx.getThrottleTracker().hasThrottled(),
                    "maxMessagePublishBufferSizeInMB was updated from 4 to 16 while the connection was open, "
                            + "but the connection is throttled by the stale 1 MB per-IO-thread limit");
        } finally {
            completeHeldPublishes();
        }
    }

    @Test(timeOut = 30000)
    public void testDisablingMaxMessagePublishBufferSizeResumesThrottledConnection() throws Exception {
        svcConfig.setNumIOThreads(4);
        svcConfig.setMaxMessagePublishBufferSizeInMB(4);
        resetChannel();
        setChannelConnected();
        holdPublishCompletions();

        channel.writeInbound(Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false));
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        try {
            sendPublishBytes(0, 600 * 1024);
            sendPublishBytes(1, 600 * 1024);
            assertTrue(serverCnx.getThrottleTracker().hasThrottled(),
                    "About 1.2 MB of pending publish bytes must exceed the 1 MB per-IO-thread limit");

            // Disabling the limit while the connection is throttled must let it resume once a publish completes.
            updateMaxMessagePublishBufferSizeInMB("-1");

            // Complete only one of the two publishes: about 600 KB stay pending, which is still above the 512 KB
            // resume threshold of the original 1 MB limit, so only a connection that sees the disabled limit resumes.
            completeHeldPublishes(1);
            assertFalse(serverCnx.getThrottleTracker().hasThrottled(),
                    "maxMessagePublishBufferSizeInMB was disabled while the connection was throttled, "
                            + "but the connection did not resume after a publish completed");
        } finally {
            completeHeldPublishes();
        }
    }

    @Test(timeOut = 30000)
    public void testSendCommandBeforeCreatingProducer() throws Exception {
        resetChannel();
        setChannelConnected();

        // test SEND before producer is created
        sendMessage();

        // Then expect channel to close
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !channel.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSendCommandAfterBrokerClosedProducer() throws Exception {
        resetChannel();
        setChannelConnected();
        setConnectionVersion(ProtocolVersion.v5.getValue());
        serverCnx.cancelKeepAliveTask();

        String producerName = "my-producer";

        ByteBuf clientCommand1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand1);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        // Call disconnect method on producer to trigger activity similar to unloading
        Producer producer = serverCnx.getProducers().get(1).get();
        assertNotNull(producer);
        producer.disconnect();
        channel.runPendingTasks();
        assertTrue(getResponse() instanceof CommandCloseProducer);

        // Send message and expect no response
        sendMessage();

        // Move clock forward to trigger scheduled clean up task
        channel.advanceTimeBy(svcConfig.getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertTrue(channel.outboundMessages().isEmpty());
        assertTrue(channel.isActive());

        // Send message and expect closed connection
        sendMessage();

        // Then expect channel to close
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !channel.isActive());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testBrokerClosedProducerClientRecreatesProducerThenSendCommand() throws Exception {
        resetChannel();
        setChannelConnected();
        setConnectionVersion(ProtocolVersion.v5.getValue());
        serverCnx.cancelKeepAliveTask();

        String producerName = "my-producer";

        ByteBuf clientCommand1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand1);
        assertThat(getResponse()).isInstanceOf(CommandProducerSuccess.class);

        // Call disconnect method on producer to trigger activity similar to unloading
        Producer producer = serverCnx.getProducers().get(1).get();
        assertNotNull(producer);
        producer.disconnect();
        channel.runPendingTasks();
        assertThat(getResponse()).isInstanceOf(CommandCloseProducer.class);

        // Send message and expect no response
        sendMessage();

        assertTrue(channel.outboundMessages().isEmpty());

        // Move clock forward to trigger scheduled clean up task
        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        // Send message and expect success
        sendMessage();

        assertTrue(getResponse() instanceof CommandSendReceipt);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testClientClosedProducerThenSendsMessageAndGetsClosed() throws Exception {
        resetChannel();
        setChannelConnected();
        setConnectionVersion(ProtocolVersion.v5.getValue());
        serverCnx.cancelKeepAliveTask();

        String producerName = "my-producer";

        ByteBuf clientCommand1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand1);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        ByteBuf closeProducer = Commands.newCloseProducer(1, 2);
        channel.writeInbound(closeProducer);
        assertTrue(getResponse() instanceof CommandSuccess);

        // Send message and get disconnected
        sendMessage();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !channel.isActive());
        channel.finish();
    }

    private void sendMessage() {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("prod-name")
                .setSequenceId(0);
        ByteBuf data = Unpooled.buffer(1024);

        ByteBuf clientCommand = ByteBufPair.coalesce(Commands.newSend(1, 0, 1,
                ChecksumType.None, messageMetadata, data));
        channel.writeInbound(Unpooled.copiedBuffer(clientCommand));
        clientCommand.release();
    }

    @Test(timeOut = 30000)
    public void testUseSameProducerName() throws Exception {
        resetChannel();
        setChannelConnected();

        String producerName = "my-producer";

        ByteBuf clientCommand1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand1);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        ByteBuf clientCommand2 = Commands.newProducer(successTopicName, 2 /* producer id */, 2 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand2);
        assertTrue(getResponse() instanceof CommandError);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testRecreateSameProducer() throws Exception {
        resetChannel();
        setChannelConnected();

        // Recreating a producer with the same id should succeed

        String producerName = "my-producer";

        ByteBuf createProducer1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer1);

        // Producer create succeeds
        Object response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 1);

        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 2 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);

        // 2nd producer create succeeds as well
        response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 2);

        // We should not receive response for 1st producer, since it was cancelled by the close
        assertTrue(channel.outboundMessages().isEmpty());
        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSubscribeMultipleTimes() throws Exception {
        resetChannel();
        setChannelConnected();

        Object response;

        // A second subscribe command for a live consumer closes it and asks the client to retry

        ByteBuf subscribe1 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe1);

        // 1st subscribe succeeds
        response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 1);

        ByteBuf subscribe2 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 2 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe2);

        // 2nd subscribe fails with a retriable error, and the existing consumer is closed
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 2);
        assertEquals(((CommandError) response).getError(), ServerError.ServiceNotReady);
        assertFalse(serverCnx.getConsumers().containsKey(1L));

        ByteBuf subscribe3 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 3 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe3);

        // The retry creates a new consumer
        response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 3);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testDuplicateConcurrentSubscribeCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        CompletableFuture<Topic> delayFuture = new CompletableFuture<>();
        doReturn(delayFuture).when(brokerService).getOrCreateTopic(any(String.class));
        // Create subscriber first time
        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);

        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);

        // Create producer second time
        clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 2 /* consumer id */, 2 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);

        Awaitility.await().untilAsserted(() -> {
            Object response = getResponse();
            assertTrue(response instanceof CommandError, "Response is not CommandError but " + response);
            CommandError error = (CommandError) response;
            assertEquals(error.getError(), ServerError.ConsumerBusy);
        });

        // cleanup.
        backGroundExecutor.close();
        channel.finish();
    }

    @Test
    public void testCloseNotificationsNotScheduledWithoutInterceptor() throws Exception {
        assertNull(brokerService.getInterceptor());
        resetChannel();
        ServerCnx cnx = spy(serverCnx);

        cnx.scheduleNotifyProducerClosed(mock(Producer.class));
        cnx.scheduleNotifyConsumerClosed(mock(Consumer.class));

        verify(cnx, never()).execute(any());
    }

    @Test
    public void testScheduledCloseNotificationsRunInlineWhenEventLoopRejects() {
        TransportCnx cnx = mock(TransportCnx.class, CALLS_REAL_METHODS);
        doThrow(new RejectedExecutionException("event loop shut down")).when(cnx).execute(any());
        Producer producer = mock(Producer.class);
        Consumer consumer = mock(Consumer.class);

        cnx.scheduleNotifyProducerClosed(producer);
        cnx.scheduleNotifyConsumerClosed(consumer);

        verify(cnx).notifyProducerClosed(producer);
        verify(cnx).notifyConsumerClosed(consumer);
    }

    @Test(timeOut = 30000)
    public void testExclusiveProducerDisconnectedDuringEpochWriteReleasesOwnership() throws Exception {
        resetChannel();
        setChannelConnected();

        // Pause the topic epoch write so the connection closes while exclusive admission is in flight
        CompletableFuture<Runnable> epochWrite = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            UpdatePropertiesCallback callback = invocationOnMock.getArgument(2);
            Object ctx = invocationOnMock.getArgument(3);
            epochWrite.complete(() -> callback.updatePropertiesComplete(Collections.emptyMap(), ctx));
            return null;
        }).when(ledgerMock).asyncSetProperty(anyString(), anyString(), any(UpdatePropertiesCallback.class), any());

        channel.writeInbound(Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                "exclusive-producer", false, Collections.emptyMap(), null, 0, false,
                ProducerAccessMode.Exclusive, Optional.empty(), false));
        Awaitility.await().untilAsserted(() -> {
            channel.runPendingTasks();
            assertTrue(epochWrite.isDone());
        });

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();
        channel.close().get();

        // Admission completes after the disconnect; its completion path must remove the producer
        epochWrite.get().run();
        Awaitility.await().untilAsserted(() -> {
            channel.runPendingTasks();
            assertTrue(topicRef.getProducers().isEmpty());
        });

        // Exclusive ownership was released: a new producer can join
        resetChannel();
        setChannelConnected();
        channel.writeInbound(Commands.newProducer(successTopicName, 2 /* producer id */, 2 /* request id */,
                "shared-producer", false, Collections.emptyMap(), null, 0, false,
                ProducerAccessMode.Shared, Optional.empty(), false));
        assertEquals(getResponse().getClass(), CommandProducerSuccess.class);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testCreateProducerTimeout() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CompletableFuture<Runnable> openTopicFuture = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openTopicFuture.complete(
                    () -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock,
                            null));
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a create producer timeout from client side we expect to see this sequence of commands :
        // 1. create producer
        // 2. close producer (when the timeout is triggered, which may be before the producer was created on the broker
        // 3. create producer (triggered by reconnection logic)

        // These operations need to be serialized, to allow the last create producer to finally succeed
        // (There can be more create/close pairs in the sequence, depending on the client timeout

        String producerName = "my-producer";

        ByteBuf createProducer1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer1);

        ByteBuf closeProducer = Commands.newCloseProducer(1 /* producer id */, 2 /* request id */);
        channel.writeInbound(closeProducer);

        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 3 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);

        // Complete the topic opening: It will make 2nd producer creation successful
        openTopicFuture.get().run();

        // Close succeeds
        Object response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 2);

        // 2nd producer will be successfully created as topic is open by then
        response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 3);

        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testCreateProducerTimeoutThenCreateSameNamedProducerShouldFail() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CompletableFuture<Runnable> openTopicFuture = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openTopicFuture.complete(
                    () -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock,
                            null));
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a create producer timeout from client side we expect to see this sequence of commands :
        // 1. create producer
        // 2. close producer (when the timeout is triggered, which may be before the producer was created on the broker
        // 3. create producer (triggered by reconnection logic)
        // Then, when another producer is created with the same name, it should fail. Because we only have one
        // channel here, we just use a different producer id

        // These operations need to be serialized, to allow the last create producer to finally succeed
        // (There can be more create/close pairs in the sequence, depending on the client timeout

        String producerName = "my-producer";

        ByteBuf createProducer1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer1);

        // Run pending tasks to ensure the producer is registered in the producers map
        // before the close command is processed. Without this, the close command may not
        // find the producer (since registration happens in a thenApplyAsync callback),
        // causing it to skip cancellation and leading to a race between the first and
        // second producer creation.
        channel.runPendingTasks();

        ByteBuf closeProducer = Commands.newCloseProducer(1 /* producer id */, 2 /* request id */);
        channel.writeInbound(closeProducer);

        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 3 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);

        // Complete the topic opening: It will make 2nd producer creation successful
        openTopicFuture.get().run();

        // Close succeeds
        Object response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 2);

        // 2nd producer will be successfully created as topic is open by then
        response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 3);

        // Send create command after getting the CommandProducerSuccess to ensure correct ordering
        ByteBuf createProducer3 = Commands.newProducer(successTopicName, 2 /* producer id */, 4 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer3);

        // 3nd producer will fail
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 4);

        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000, enabled = false)
    public void testCreateProducerMultipleTimeouts() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CountDownLatch topicCreationDelayLatch = new CountDownLatch(1);
        doAnswer((Answer<Object>) invocationOnMock -> {
            topicCreationDelayLatch.await();

            ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock, null);
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a create producer timeout from client side we expect to see this sequence of commands :
        // 1. create producer
        // 2. close producer (when the timeout is triggered, which may be before the producer was created on the broker
        // 3. create producer (triggered by reconnection logic)

        // These operations need to be serialized, to allow the last create producer to finally succeed
        // (There can be more create/close pairs in the sequence, depending on the client timeout

        String producerName = "my-producer";

        ByteBuf createProducer1 = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer1);

        ByteBuf closeProducer1 = Commands.newCloseProducer(1 /* producer id */, 2 /* request id */);
        channel.writeInbound(closeProducer1);

        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 3 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);

        ByteBuf createProducer3 = Commands.newProducer(successTopicName, 1 /* producer id */, 4 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer3);

        ByteBuf createProducer4 = Commands.newProducer(successTopicName, 1 /* producer id */, 5 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer4);

        // Close succeeds
        Object response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 2);

        // Now allow topic creation to complete
        topicCreationDelayLatch.countDown();

        // 1st producer it's not acked

        // 2nd producer fails
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 3);

        // 3rd producer fails
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 4);

        // 4nd producer fails
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 5);

        Thread.sleep(100);

        // We should not receive response for 1st producer, since it was cancelled by the close
        assertTrue(channel.outboundMessages().isEmpty());
        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000, skipFailedInvocations = true)
    public void testCreateProducerBookieTimeout() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CompletableFuture<Runnable> openFailedTopic = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openFailedTopic.complete(
                    () -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock,
                            null));
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*fail.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a create producer timeout from client side we expect to see this sequence of commands :
        // 1. create a failure producer which will timeout creation after 100msec
        // 2. close producer
        // 3. Recreate producer (triggered by reconnection logic)
        // 4. Wait till the timeout of 1, and create producer again.

        // These operations need to be serialized, to allow the last create producer to finally succeed
        // (There can be more create/close pairs in the sequence, depending on the client timeout

        String producerName = "my-producer";

        ByteBuf createProducer1 = Commands.newProducer(failTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer1);

        ByteBuf closeProducer = Commands.newCloseProducer(1 /* producer id */, 2 /* request id */);
        channel.writeInbound(closeProducer);

        ByteBuf createProducer2 = Commands.newProducer(successTopicName, 1 /* producer id */, 3 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer2);

        // Now the topic gets opened.. It will make 2nd producer creation successful
        openFailedTopic.get().run();

        // Close succeeds
        Object response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 2);

        // 2nd producer success as topic is opened
        response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 3);

        // Wait till the failtopic timeout interval
        Thread.sleep(500);
        ByteBuf createProducer3 = Commands.newProducer(successTopicName, 1 /* producer id */, 4 /* request id */,
                producerName, Collections.emptyMap(), false);
        channel.writeInbound(createProducer3);

        // 3rd producer succeeds because 2nd is already connected
        response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        assertEquals(((CommandProducerSuccess) response).getRequestId(), 4);

        Thread.sleep(500);

        // We should not receive response for 1st producer, since it was cancelled by the close
        assertTrue(channel.outboundMessages().isEmpty());
        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSubscribeTimeout() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CompletableFuture<Runnable> openTopicTask = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openTopicTask.complete(
                    () -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock,
                            null));

            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a subscribe timeout from client side we expect to see this sequence of commands :
        // 1. Subscribe
        // 2. close consumer (when the timeout is triggered, which may be before the consumer was created on the broker)
        // 3. Subscribe (triggered by reconnection logic)

        // These operations need to be serialized, to allow the last subscribe operation to finally succeed
        // (There can be more subscribe/close pairs in the sequence, depending on the client timeout

        ByteBuf subscribe1 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe1);

        ByteBuf subscribe2 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 3 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe2);

        ByteBuf subscribe3 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 4 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe3);

        ByteBuf subscribe4 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 5 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe4);

        openTopicTask.get().run();

        Object response;

        synchronized (this) {

            // All other subscribe should fail
            response = getResponse();
            assertEquals(response.getClass(), CommandError.class);
            assertEquals(((CommandError) response).getRequestId(), 3);

            response = getResponse();
            assertEquals(response.getClass(), CommandError.class);
            assertEquals(((CommandError) response).getRequestId(), 4);

            response = getResponse();
            assertEquals(response.getClass(), CommandError.class);
            assertEquals(((CommandError) response).getRequestId(), 5);

            // We should receive response for 1st producer, since it was not cancelled by the close
            Awaitility.await().untilAsserted(() -> {
                channel.runPendingTasks();
                assertFalse(channel.outboundMessages().isEmpty());
            });

            assertTrue(channel.isActive());
            response = getResponse();
            assertEquals(response.getClass(), CommandSuccess.class);
            assertEquals(((CommandSuccess) response).getRequestId(), 1);
        }

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSubscribeBookieTimeout() throws Exception {
        resetChannel();
        setChannelConnected();

        // Delay the topic creation in a deterministic way
        CompletableFuture<Runnable> openTopicSuccess = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openTopicSuccess.complete(
                    () -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock,
                            null));
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        CompletableFuture<Runnable> openTopicFail = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            openTopicFail.complete(() -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2])
                    .openLedgerFailed(new ManagedLedgerException("Managed ledger failure"), null));
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*fail.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // In a subscribe timeout from client side we expect to see this sequence of commands :
        // 1. Subscribe against failtopic which will fail after 100msec
        // 2. close consumer
        // 3. Resubscribe (triggered by reconnection logic)
        // 4. Wait till the timeout of 1, and subscribe again.

        // These operations need to be serialized, to allow the last subscribe operation to finally succeed
        // (There can be more subscribe/close pairs in the sequence, depending on the client timeout
        ByteBuf subscribe1 = Commands.newSubscribe(failTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe1);

        ByteBuf closeConsumer = Commands.newCloseConsumer(1 /* consumer id */, 2 /* request id */,
                null /* assignedBrokerServiceUrl */, null /* assignedBrokerServiceUrlTls */);
        channel.writeInbound(closeConsumer);

        ByteBuf subscribe2 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 3 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe2);

        openTopicFail.get().run();

        Object response;

        // Close succeeds
        response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 2);

        // Subscribe fails
        response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        assertEquals(((CommandError) response).getRequestId(), 3);

        Awaitility.await().until(() -> !serverCnx.hasConsumer(1));

        ByteBuf subscribe3 = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 4 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(subscribe3);

        openTopicSuccess.get().run();

        // Subscribe succeeds
        response = getResponse();
        assertEquals(response.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response).getRequestId(), 4);

        Thread.sleep(100);

        // We should not receive response for 1st producer, since it was cancelled by the close
        assertTrue(channel.outboundMessages().isEmpty());
        assertTrue(channel.isActive());

        channel.finish();
    }

    @Test
    public void testCloseConsumerClosesConnectionWhenWriteFails() throws Exception {
        resetChannel();
        setChannelConnected();

        var ctx = ownMock(mock(ChannelHandlerContext.class));
        var writeFuture = ownMock(mock(ChannelFuture.class));
        var writeFailure = new RuntimeException("close consumer write failed");
        when(ctx.writeAndFlush(any())).thenReturn(writeFuture);
        when(writeFuture.isSuccess()).thenReturn(false);
        when(writeFuture.cause()).thenReturn(writeFailure);
        when(writeFuture.addListener(any())).thenAnswer(invocation -> {
            GenericFutureListener<Future<? super Void>>  listener = invocation.getArgument(0);
            listener.operationComplete(writeFuture);
            return writeFuture;
        });
        serverCnx.setCtx(ctx);

        var consumer = mock(Consumer.class);
        when(consumer.consumerId()).thenReturn(1L);

        serverCnx.setRemoteEndpointProtocolVersion(ProtocolVersion.v12.getValue());

        serverCnx.closeConsumer(consumer, Optional.empty());

        verify(ctx).writeAndFlush(any());
        verify(ctx).close();
    }

    @Test
    public void testToStringWithoutChannel() throws Exception {
        resetChannel();
        serverCnx.setCtx(mock(ChannelHandlerContext.class));

        assertTrue(serverCnx.toString().startsWith("[channel: null]"), serverCnx.toString());
    }

    @DataProvider(name = "consumerMetadataBudgets")
    public Object[][] consumerMetadataBudgets() {
        int instanceIdLength = Commands.MAX_CONSUMER_INSTANCE_ID_LENGTH;
        return new Object[][]{
                {SubType.Failover, 1024, instanceIdLength, true},
                {SubType.Failover, 1025, instanceIdLength, false},
                {SubType.Failover, 0, instanceIdLength + 1, false},
                {SubType.Failover, 1024, -1, true},
                {SubType.Exclusive, 1024, instanceIdLength, true},
                {SubType.Shared, 1024, instanceIdLength, true},
                {SubType.Key_Shared, 1024, instanceIdLength, true},
                {SubType.Shared, 0, instanceIdLength + 1, false}
        };
    }

    @Test(dataProvider = "consumerMetadataBudgets", timeOut = 30000)
    public void testConsumerMetadataBudget(SubType subType, int applicationSize, int instanceIdLength,
                                          boolean accepted) throws Exception {
        resetChannel();
        setChannelConnected();
        svcConfig.setAuthenticationEnabled(false);
        svcConfig.setAuthorizationEnabled(false);
        svcConfig.setMaxConsumerMetadataSize(1024);
        Map<String, String> metadata = new HashMap<>();
        if (applicationSize > 0) {
            metadata.put("k", "x".repeat(applicationSize - 1));
        }
        String instanceId = instanceIdLength >= 0 ? "i".repeat(instanceIdLength) : null;
        try {
            channel.writeInbound(Commands.newSubscribe(successTopicName, successSubName, 1, 1, subType, 0,
                    "test", true, null, metadata, false, false, InitialPosition.Latest, 0, null, true,
                    null, Map.of(), Commands.DEFAULT_CONSUMER_EPOCH, false, instanceId));
            Object response = getResponse();
            if (accepted) {
                assertThat(response).isInstanceOf(CommandSuccess.class);
            } else {
                assertThat(response).isInstanceOfSatisfying(CommandError.class,
                        error -> assertThat(error.getError()).isEqualTo(ServerError.MetadataError));
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test(timeOut = 30000)
    public void testSubscribeCommand() throws Exception {
        final String failSubName = "failSub";

        resetChannel();
        setChannelConnected();
        svcConfig.setAuthenticationEnabled(false);
        svcConfig.setAuthorizationEnabled(false);
        // test SUBSCRIBE on topic and cursor creation success
        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandSuccess);

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();

        assertNotNull(topicRef);
        assertTrue(topicRef.getSubscriptions().containsKey(successSubName));
        assertTrue(topicRef.getSubscription(successSubName).getDispatcher().isConsumerConnected());

        // test SUBSCRIBE on topic creation success and cursor failure
        clientCommand = Commands.newSubscribe(successTopicName, failSubName, 2, 2, SubType.Exclusive,
                0, "test", 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandError);

        // test SUBSCRIBE on topic creation failure
        clientCommand = Commands.newSubscribe(failTopicName, successSubName, 3, 3, SubType.Exclusive,
                0, "test", 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        assertEquals(getResponse().getClass(), CommandError.class);

        // Server will not close the connection
        assertTrue(channel.isOpen());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConsumerStatsResponseSkipsDrainingHashes() throws Exception {
        resetChannel();
        try {
            channel.writeInbound(Commands.newConnect("none", "", null));
            assertThat(getResponse()).isInstanceOf(CommandConnected.class);

            long consumerId = 1;
            long requestId = 2;
            channel.writeInbound(Commands.newSubscribe(successTopicName, successSubName, consumerId, 1,
                    SubType.Key_Shared, 0, "consumer", 0));
            assertThat(getResponse()).isInstanceOf(CommandSuccess.class);
            Consumer consumer = serverCnx.getConsumers().get(consumerId).getNow(null);

            // Cache the flow-control fields before setting different live values below.
            ConsumerStatsImpl consumerStats = consumer.getStatsWithoutDrainingHashes();
            ConsumerStatsImpl initialStats = new ConsumerStatsImpl();
            initialStats.msgOutCounter = 2;
            initialStats.bytesOutCounter = 128;
            initialStats.availablePermits = 10;
            initialStats.unackedMessages = 7;
            initialStats.blockedConsumerOnUnackedMsgs = true;
            consumer.updateStats(initialStats);
            consumer.updateRates();
            doReturn(12L).when(cursorMock).getNumberOfEntriesInBacklog(false);

            var drainingHashesUpdater = consumer.getDrainingHashesConsumerStatsUpdater();
            assertThat(drainingHashesUpdater).isNotNull();
            AtomicBoolean drainingHashesUpdated = new AtomicBoolean();
            consumer.setDrainingHashesConsumerStatsUpdater((c, stats) -> {
                drainingHashesUpdated.set(true);
                drainingHashesUpdater.accept(c, stats);
            });

            BaseCommand cmd = new BaseCommand().setType(Type.CONSUMER_STATS);
            cmd.setConsumerStats().setRequestId(requestId).setConsumerId(consumerId);
            channel.writeInbound(Commands.serializeWithSize(cmd));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandConsumerStatsResponse.class, response -> {
                assertThat(response.getRequestId()).isEqualTo(requestId);
                assertThat(response.hasErrorCode()).isFalse();
                assertThat(response.getMsgRateOut()).isEqualTo(consumerStats.msgRateOut);
                assertThat(response.getMsgThroughputOut()).isEqualTo(consumerStats.msgThroughputOut);
                assertThat(response.hasMsgRateRedeliver()).isTrue();
                assertThat(response.getMsgRateRedeliver()).isEqualTo(consumerStats.msgRateRedeliver);
                assertThat(response.getConsumerName()).isEqualTo("consumer");
                assertThat(response.getAvailablePermits()).isEqualTo(10);
                assertThat(response.getUnackedMessages()).isEqualTo(7);
                assertThat(response.isBlockedConsumerOnUnackedMsgs()).isTrue();
                assertThat(response.getAddress()).isEqualTo(consumerStats.getAddress());
                assertThat(response.getConnectedSince()).isEqualTo(consumerStats.getConnectedSince());
                assertThat(response.getMsgBacklog()).isEqualTo(12);
                assertThat(response.hasMsgRateExpired()).isTrue();
                assertThat(response.getMsgRateExpired()).isEqualTo(consumer.getSubscription().getExpiredMessageRate());
                assertThat(response.hasMessageAckRate()).isTrue();
                assertThat(response.getMessageAckRate()).isEqualTo(consumerStats.messageAckRate);
                assertThat(response.getType()).isEqualTo("Key_Shared");
            });
            assertThat(drainingHashesUpdated).as("draining hash stats updated by CONSUMER_STATS").isFalse();
            consumer.getStats();
            assertThat(drainingHashesUpdated).as("draining hash stats updated by full stats").isTrue();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test(timeOut = 30000)
    public void testSubscribeReturnsMigrationErrorWhenMigrationUrlLookupFails() throws Exception {
        resetChannel();
        try {
            channel.writeInbound(Commands.newConnect("none", "", null));
            assertThat(getResponse()).isInstanceOf(CommandConnected.class);

            doReturn(CompletableFuture.failedFuture(new TopicMigratedException("topic already migrated")))
                    .when(brokerService).getTopicCreatingIfAllowed(eq(TopicName.get(successTopicName)), any());
            var clusterPolicies = failMigrationUrlLookup();

            long requestId = 17;
            channel.writeInbound(Commands.newSubscribe(successTopicName, successSubName, 1, requestId,
                    SubType.Exclusive, 0, "consumer", 0));
            CommandError error = (CommandError) getResponse();
            verify(clusterPolicies).getClusterPoliciesAsync(svcConfig.getClusterName());
            assertThat(error.getRequestId()).isEqualTo(requestId);
            assertThat(error.getError())
                    .as("subscribe response error code after migration URL lookup failure")
                    .isEqualTo(ServerError.UnknownError);
            assertThat(error.getMessage())
                    .as("original migration error message returned to the subscriber")
                    .isEqualTo("topic already migrated");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test(timeOut = 30000)
    public void testCreateProducerReturnsMigrationErrorWhenMigrationUrlLookupFails() throws Exception {
        resetChannel();
        try {
            channel.writeInbound(Commands.newConnect("none", "", null));
            assertThat(getResponse()).isInstanceOf(CommandConnected.class);

            doReturn(CompletableFuture.failedFuture(new TopicMigratedException("topic already migrated")))
                    .when(brokerService).getTopicCreatingIfAllowed(eq(TopicName.get(successTopicName)), any());
            var clusterPolicies = failMigrationUrlLookup();

            long requestId = 17;
            channel.writeInbound(Commands.newProducer(successTopicName, 1, requestId, "producer", Map.of(), false));
            CommandError error = (CommandError) getResponse();
            verify(clusterPolicies).getClusterPoliciesAsync(svcConfig.getClusterName());
            assertThat(error.getRequestId()).isEqualTo(requestId);
            assertThat(error.getError()).as("create producer response error code").isEqualTo(ServerError.UnknownError);
            assertThat(error.getMessage()).as("original topic migration error").isEqualTo("topic already migrated");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test(timeOut = 30000)
    public void testAddProducerReturnsMigrationErrorWhenMigrationUrlLookupFails() throws Exception {
        resetChannel();
        try {
            channel.writeInbound(Commands.newConnect("none", "", null));
            assertThat(getResponse()).isInstanceOf(CommandConnected.class);

            // Topic creation ends with a call to the brokerService spy on a broker thread, after the topic future
            // completes. Wait for it before stubbing the spy, otherwise the two can race and Mockito loses the stub.
            var topicName = TopicName.get(successTopicName);
            var statsMapsUpdated = new CompletableFuture<Void>();
            doAnswer(invocation -> {
                try {
                    return invocation.callRealMethod();
                } finally {
                    statsMapsUpdated.complete(null);
                }
            }).when(brokerService).invalidateOfflineTopicStatCache(eq(topicName));
            Topic topic = ownMock(spy(brokerService.getOrCreateTopic(successTopicName).get()));
            statsMapsUpdated.get(10, TimeUnit.SECONDS);
            doReturn(CompletableFuture.completedFuture(Optional.of(topic)))
                    .when(brokerService).getTopicCreatingIfAllowed(eq(topicName), any());
            var migrationError = new TopicMigratedException("topic already migrated");
            doReturn(CompletableFuture.failedFuture(migrationError)).when(topic).addProducer(any(), any());
            var clusterPolicies = failMigrationUrlLookup();

            long requestId = 17;
            channel.writeInbound(Commands.newProducer(successTopicName, 1, requestId, "producer", Map.of(), false));
            CommandError error = (CommandError) getResponse();
            verify(clusterPolicies).getClusterPoliciesAsync(svcConfig.getClusterName());
            assertThat(error.getRequestId()).isEqualTo(requestId);
            assertThat(error.getError()).as("add producer response error code").isEqualTo(ServerError.UnknownError);
            assertThat(error.getMessage()).as("original add producer migration error")
                    .isEqualTo(migrationError.toString());

            var producer = ArgumentCaptor.forClass(Producer.class);
            verify(topic).addProducer(producer.capture(), any());
            verify(topic).removeProducer(same(producer.getValue()));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private ClusterPoliciesResources failMigrationUrlLookup() {
        var clusterResources = mock(ClusterResources.class);
        var clusterPolicies = mock(ClusterPoliciesResources.class);
        var resources = pulsar.getPulsarResources();
        doReturn(clusterResources).when(resources).getClusterResources();
        when(clusterResources.getClusterPoliciesResources()).thenReturn(clusterPolicies);
        when(clusterPolicies.getClusterPoliciesAsync(svcConfig.getClusterName()))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("metadata lookup timed out")));
        return clusterPolicies;
    }

    @Test(timeOut = 30000)
    public void testUnsupportedBatchMsgSubscribeCommand() throws Exception {
        final String failSubName = "failSub";

        resetChannel();
        setChannelConnected();
        setConnectionVersion(ProtocolVersion.v3.getValue());
        svcConfig.setAuthenticationEnabled(false);
        svcConfig.setAuthorizationEnabled(false);
        // test SUBSCRIBE on topic and cursor creation success
        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0 /* priority */,
                "test" /* consumer name */, 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandSuccess);

        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(successTopicName).get();
        topicRef.markBatchMessagePublished();
        // test SUBSCRIBE on topic and cursor creation success
        clientCommand = Commands.newSubscribe(successTopicName, failSubName, 2, 2, SubType.Exclusive, 0 /* priority */,
                "test" /* consumer name */, 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        Object response = getResponse();
        assertTrue(response instanceof CommandError);
        assertEquals(ServerError.UnsupportedVersionError, ((CommandError) response).getError());

        // Server will not close the connection
        assertTrue(channel.isOpen());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSubscribeCommandWithAuthorizationPositive() throws Exception {
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationService)
                .allowTopicOperationAsync(Mockito.any(),
                        Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationService)
                .allowTopicAutoCreationAsync(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);
        resetChannel();
        setChannelConnected();

        // test SUBSCRIBE on topic and cursor creation success
        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);

        assertTrue(getResponse() instanceof CommandSuccess);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSubscribeCommandWithAuthorizationNegative() throws Exception {
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationService)
                .allowTopicOperationAsync(Mockito.any(),
                        Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);

        resetChannel();
        setChannelConnected();

        // test SUBSCRIBE on topic and cursor creation success
        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                "test" /* consumer name */, 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandError);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAckCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, successSubName, 1 /* consumer id */,
                1 /*
                 * request id
                 */, SubType.Exclusive, 0, "test" /* consumer name */, 0 /*avoid reseting cursor*/);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandSuccess);

        Position pos = PositionFactory.create(0, 0);

        clientCommand =
                Commands.newAck(1 /* consumer id */, pos.getLedgerId(), pos.getEntryId(), null, AckType.Individual,
                        null, Collections.emptyMap(), -1);
        channel.writeInbound(clientCommand);

        // verify nothing is sent out on the wire after ack
        assertNull(channel.outboundMessages().peek());
        channel.finish();
    }

    @DataProvider
    public Object[][] unavailableAckConsumers() {
        return new Object[][] {
                {"missing", true}, {"missing", false},
                {"pending", true}, {"pending", false},
                {"failed", true}, {"failed", false},
                {"cancelled", true}, {"cancelled", false}
        };
    }

    @Test(dataProvider = "unavailableAckConsumers")
    public void testAckReceiptForUnavailableConsumer(String consumerState, boolean receiptEnabled) throws Exception {
        connectChannelForAck();
        long consumerId = 7;
        CompletableFuture<Consumer> consumerFuture = switch (consumerState) {
            case "missing" -> null;
            case "pending" -> new CompletableFuture<>();
            case "failed" -> CompletableFuture.failedFuture(new IllegalStateException("Subscription failed"));
            case "cancelled" -> {
                CompletableFuture<Consumer> cancelled = new CompletableFuture<>();
                cancelled.cancel(false);
                yield cancelled;
            }
            default -> throw new IllegalArgumentException(consumerState);
        };
        if (consumerFuture != null) {
            serverCnx.getConsumers().put(consumerId, consumerFuture);
        }
        try {
            sendAckAndAssertResponse(consumerId, receiptEnabled, ServerError.ConsumerNotFound);
            if ("pending".equals(consumerState)) {
                Consumer consumer = mock(Consumer.class);
                consumerFuture.complete(consumer);
                channel.runPendingTasks();
                verify(consumer, never()).messageAcked(any(), anyBoolean());
                assertThat(channel.outboundMessages()).isEmpty();
            }
        } finally {
            serverCnx.getConsumers().remove(consumerId);
        }
    }

    @DataProvider
    public Object[][] ackReceiptModes() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "ackReceiptModes")
    public void testAckReceiptDuringTopicTransfer(boolean receiptEnabled) throws Exception {
        connectChannelForAck();
        Consumer consumer = mockConsumerForAck(true);
        ExtensibleLoadManagerImpl loadManager = mock(ExtensibleLoadManagerImpl.class);
        AtomicLong ignoredAcks = new AtomicLong();
        when(loadManager.getIgnoredAckCount()).thenReturn(ignoredAcks);
        var previousLoadManager = pulsar.getLoadManager().getAndSet(new ExtensibleLoadManagerWrapper(loadManager));
        long consumerId = 7;
        serverCnx.getConsumers().put(consumerId, CompletableFuture.completedFuture(consumer));
        try {
            sendAckAndAssertResponse(consumerId, receiptEnabled, ServerError.ServiceNotReady);
            verify(consumer, never()).messageAcked(any(), anyBoolean());
            assertThat(ignoredAcks).hasValue(1);
        } finally {
            serverCnx.getConsumers().remove(consumerId);
            pulsar.getLoadManager().set(previousLoadManager);
        }
    }

    @DataProvider
    public Object[][] ackReceiptCompletionOutcomes() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(dataProvider = "ackReceiptCompletionOutcomes")
    public void testAckReceiptWaitsForPersistence(boolean receiptEnabled, boolean success) throws Exception {
        connectChannelForAck();
        Consumer consumer = mockConsumerForAck(false);
        CompletableFuture<Void> persistence = new CompletableFuture<>();
        when(consumer.messageAcked(any(), eq(receiptEnabled))).thenReturn(persistence);
        long consumerId = 7;
        serverCnx.getConsumers().put(consumerId, CompletableFuture.completedFuture(consumer));
        try {
            channel.writeInbound(Commands.newAck(consumerId, 1, 2, null, AckType.Individual, null,
                    Collections.emptyMap(), -1, -1, receiptEnabled ? 42 : -1));
            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).isEmpty();
            verify(consumer).messageAcked(any(), eq(receiptEnabled));
            if (success) {
                persistence.complete(null);
            } else {
                persistence.completeExceptionally(new ServiceUnitNotReadyException("Persistence unavailable"));
            }
            assertAckResponse(consumerId, receiptEnabled, success ? null : ServerError.ServiceNotReady);
        } finally {
            serverCnx.getConsumers().remove(consumerId);
        }
    }

    private void connectChannelForAck() throws Exception {
        resetChannel();
        // Its ping would be an unexpected response when a test takes longer than the keep-alive interval
        serverCnx.cancelKeepAliveTask();
        channel.writeInbound(Commands.newConnect("none", "", null));
        channel.runPendingTasks();
        assertThat(clientChannelHelper.getCommand(channel.readOutbound())).isInstanceOf(CommandConnected.class);
    }

    private Consumer mockConsumerForAck(boolean transferring) {
        Consumer consumer = mock(Consumer.class);
        // Subscription is also the name of the imported protocol message.
        var subscription = mock(org.apache.pulsar.broker.service.Subscription.class);
        Topic topic = mock(Topic.class);
        when(consumer.getSubscription()).thenReturn(subscription);
        when(subscription.getTopic()).thenReturn(topic);
        when(topic.isTransferring()).thenReturn(transferring);
        return consumer;
    }

    private void sendAckAndAssertResponse(long consumerId, boolean receiptEnabled, ServerError error) {
        channel.writeInbound(Commands.newAck(consumerId, 1, 2, null, AckType.Individual, null,
                Collections.emptyMap(), -1, -1, receiptEnabled ? 42 : -1));
        assertAckResponse(consumerId, receiptEnabled, error);
    }

    private void assertAckResponse(long consumerId, boolean receiptEnabled, ServerError error) {
        channel.runPendingTasks();
        if (receiptEnabled) {
            Object response = channel.readOutbound();
            assertThat(response).as("ACK receipt must be sent without waiting for a client timeout").isNotNull();
            assertThat(clientChannelHelper.getCommand(response))
                    .isInstanceOfSatisfying(CommandAckResponse.class, ack -> {
                        assertThat(ack.getRequestId()).isEqualTo(42);
                        assertThat(ack.getConsumerId()).isEqualTo(consumerId);
                        assertThat(ack.hasError()).isEqualTo(error != null);
                        if (error != null) {
                            assertThat(ack.getError()).isEqualTo(error);
                            assertThat(ack.getMessage()).isNotBlank();
                        }
                    });
        }
        assertThat(channel.outboundMessages()).isEmpty();
        assertThat(channel.isActive()).isTrue();
    }

    @Test(timeOut = 30000)
    public void testFlowCommand() throws Exception {
        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, successSubName, //
                1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0, "test" /* consumer name */,
                0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandSuccess);

        clientCommand = Commands.newFlow(1 /* consumer id */, 1 /* message permits */);
        channel.writeInbound(clientCommand);

        // cursor is mocked
        // verify nothing is sent out on the wire after ack
        assertNull(channel.outboundMessages().peek());
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testGetLastMessageIdAsyncFailureRepliesWithOriginalRequestId() throws Exception {
        CompletableFuture<Position> lastDispatchablePositionFuture = new CompletableFuture<>();
        doReturn(lastDispatchablePositionFuture).when(ledgerMock)
                .getLastDispatchablePosition(any(), any());

        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newSubscribe(successTopicName, successSubName, //
                1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0, "test" /* consumer name */,
                0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandSuccess);

        long getLastMessageIdRequestId = 42;
        channel.writeInbound(Commands.newGetLastMessageId(1 /* consumer id */, getLastMessageIdRequestId));
        assertNull(channel.outboundMessages().peek());

        // The next frame on the same connection makes the decoder clear and reuse its command object
        channel.writeInbound(Commands.newFlow(1 /* consumer id */, 1 /* message permits */));

        lastDispatchablePositionFuture.completeExceptionally(new RuntimeException("injected failure"));

        Object response = getResponse();
        assertThat(response).isInstanceOfSatisfying(CommandError.class, error -> {
            assertThat(error.getRequestId()).isEqualTo(getLastMessageIdRequestId);
            assertThat(error.getError()).isEqualTo(ServerError.UnknownError);
            assertThat(error.getMessage()).isEqualTo("Failed to get last message id: injected failure");
        });
        channel.finish();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 30000)
    public void testProducerSuccessOnEncryptionRequiredTopic() throws Exception {
        resetChannel();
        setChannelConnected();

        // Set encryption_required to true
        Policies policies = mock(Policies.class);
        policies.encryption_required = true;
        policies.topicDispatchRate = new HashMap<>();
        policies.clusterSubscribeRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.persistent.DispatchRateLimiter.getPoliciesDispatchRate`
        policies.clusterDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceSubscriptionDispatchRate`
        policies.subscriptionDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceReplicatorDispatchRate`
        policies.replicatorDispatchRate = new HashMap<>();
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(encryptionRequiredTopicName).getNamespaceObject(),
                        policies);

        // test success case: encrypted producer can connect
        ByteBuf clientCommand =
                Commands.newProducer(encryptionRequiredTopicName, 1 /* producer id */, 1 /* request id */,
                        "encrypted-producer", true, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertEquals(response.getClass(), CommandProducerSuccess.class);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(encryptionRequiredTopicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        channel.finish();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 30000)
    public void testProducerFailureOnEncryptionRequiredTopic() throws Exception {
        resetChannel();
        setChannelConnected();

        // Set encryption_required to true
        Policies policies = mock(Policies.class);
        policies.encryption_required = true;
        policies.topicDispatchRate = new HashMap<>();
        policies.clusterSubscribeRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.persistent.DispatchRateLimiter.getPoliciesDispatchRate`
        policies.clusterDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceSubscriptionDispatchRate`
        policies.subscriptionDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceReplicatorDispatchRate`
        policies.replicatorDispatchRate = new HashMap<>();
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(encryptionRequiredTopicName).getNamespaceObject(),
                        policies);

        // test failure case: unencrypted producer cannot connect
        ByteBuf clientCommand =
                Commands.newProducer(encryptionRequiredTopicName, 2 /* producer id */, 2 /* request id */,
                        "unencrypted-producer", false, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        CommandError errorResponse = (CommandError) response;
        assertEquals(errorResponse.getError(), ServerError.MetadataError);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(encryptionRequiredTopicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 0);

        channel.finish();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 30000)
    public void testProducerFailureOnEncryptionRequiredOnBroker() throws Exception {
        // (a) Set encryption-required at broker level
        pulsar.getConfig().setEncryptionRequireOnProducer(true);
        resetChannel();
        setChannelConnected();

        // (b) Set encryption_required to false on policy
        Policies policies = mock(Policies.class);
        // Namespace policy doesn't require encryption
        policies.encryption_required = false;
        policies.topicDispatchRate = new HashMap<>();
        policies.clusterSubscribeRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        policies.clusterDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceSubscriptionDispatchRate`
        policies.subscriptionDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceReplicatorDispatchRate`
        policies.replicatorDispatchRate = new HashMap<>();
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(encryptionRequiredTopicName).getNamespaceObject(),
                        policies);

        // test failure case: unencrypted producer cannot connect
        ByteBuf clientCommand =
                Commands.newProducer(encryptionRequiredTopicName, 2 /* producer id */, 2 /* request id */,
                        "unencrypted-producer", false, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertEquals(response.getClass(), CommandError.class);
        CommandError errorResponse = (CommandError) response;
        assertEquals(errorResponse.getError(), ServerError.MetadataError);
        PersistentTopic topicRef = (PersistentTopic) brokerService.getTopicReference(encryptionRequiredTopicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 0);

        channel.finish();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 30000)
    public void testSendSuccessOnEncryptionRequiredTopic() throws Exception {
        resetChannel();
        setChannelConnected();

        // Set encryption_required to true
        Policies policies = mock(Policies.class);
        policies.encryption_required = true;
        policies.topicDispatchRate = new HashMap<>();
        policies.clusterSubscribeRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.persistent.DispatchRateLimiter.getPoliciesDispatchRate`
        policies.clusterDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceSubscriptionDispatchRate`
        policies.subscriptionDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceReplicatorDispatchRate`
        policies.replicatorDispatchRate = new HashMap<>();
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(encryptionRequiredTopicName).getNamespaceObject(),
                        policies);

        ByteBuf clientCommand =
                Commands.newProducer(encryptionRequiredTopicName, 1 /* producer id */, 1 /* request id */,
                        "prod-name", true, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        // test success case: encrypted messages can be published
        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("prod-name")
                .setSequenceId(0);
        messageMetadata.addEncryptionKey()
                .setKey("testKey")
                .setValue("testVal".getBytes());
        ByteBuf data = Unpooled.buffer(1024);

        clientCommand = ByteBufPair.coalesce(Commands.newSend(1, 0, 1, ChecksumType.None, messageMetadata, data));
        channel.writeInbound(Unpooled.copiedBuffer(clientCommand));
        clientCommand.release();
        assertTrue(getResponse() instanceof CommandSendReceipt);
        channel.finish();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 30000)
    public void testSendFailureOnEncryptionRequiredTopic() throws Exception {
        resetChannel();
        setChannelConnected();

        // Set encryption_required to true
        Policies policies = mock(Policies.class);
        policies.encryption_required = true;
        policies.topicDispatchRate = new HashMap<>();
        policies.clusterSubscribeRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.persistent.DispatchRateLimiter.getPoliciesDispatchRate`
        policies.clusterDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceSubscriptionDispatchRate`
        policies.subscriptionDispatchRate = new HashMap<>();
        // add `clusterDispatchRate` otherwise there will be a NPE
        // `org.apache.pulsar.broker.service.AbstractTopic.updateNamespaceReplicatorDispatchRate`
        policies.replicatorDispatchRate = new HashMap<>();
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(TopicName.get(encryptionRequiredTopicName).getNamespaceObject(),
                        policies);

        ByteBuf clientCommand =
                Commands.newProducer(encryptionRequiredTopicName, 1 /* producer id */, 1 /* request id */,
                        "prod-name", true, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        // test failure case: unencrypted messages cannot be published
        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName("prod-name")
                .setSequenceId(0);
        ByteBuf data = Unpooled.buffer(1024);

        clientCommand = ByteBufPair.coalesce(Commands.newSend(1, 0, 1, ChecksumType.None, messageMetadata, data));
        channel.writeInbound(Unpooled.copiedBuffer(clientCommand));
        clientCommand.release();
        assertTrue(getResponse() instanceof CommandSendError);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testSendWithoutSchemaVersionFromAutoProduceBytesProducer() throws Exception {
        String producerName = "auto-produce-bytes-producer";
        svcConfig.setSchemaValidationEnforced(true);
        SchemaRegistryService schemaRegistryService = pulsar.getSchemaRegistryService();
        SchemaRegistry.SchemaAndMetadata topicSchema = mock(SchemaRegistry.SchemaAndMetadata.class);
        doReturn(CompletableFuture.completedFuture(topicSchema)).when(schemaRegistryService).getSchema(anyString());
        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newProducer(successTopicName, 1 /* producer id */, 1 /* request id */,
                producerName, false, Collections.emptyMap(), null /* schema */, 0, true, ProducerAccessMode.Shared,
                Optional.empty(), false, null, true /* auto produce bytes */);
        channel.writeInbound(clientCommand);
        assertTrue(getResponse() instanceof CommandProducerSuccess);

        MessageMetadata messageMetadata = new MessageMetadata()
                .setPublishTime(System.currentTimeMillis())
                .setProducerName(producerName)
                .setSequenceId(0);
        clientCommand = ByteBufPair.coalesce(Commands.newSend(1, 0, 1, ChecksumType.None, messageMetadata,
                Unpooled.buffer(1024)));
        channel.writeInbound(Unpooled.copiedBuffer(clientCommand));
        clientCommand.release();
        CommandSendError sendError = (CommandSendError) getResponse();
        assertEquals(sendError.getError(), ServerError.NotAllowedError);
        channel.finish();
    }

    @Test
    public void testWritabilityNotifiesOnlyConnectedConsumers() throws Exception {
        resetChannel();
        Consumer first = mock(Consumer.class);
        Consumer second = mock(Consumer.class);
        var pending = new CompletableFuture<Consumer>();
        var cancelled = new CompletableFuture<Consumer>();
        cancelled.cancel(false);
        serverCnx.getConsumers().put(1001, CompletableFuture.completedFuture(first));
        serverCnx.getConsumers().put(1002, CompletableFuture.completedFuture(second));
        serverCnx.getConsumers().put(1003, pending);
        serverCnx.getConsumers().put(1004, CompletableFuture.failedFuture(new IllegalStateException("closed")));
        serverCnx.getConsumers().put(1005, cancelled);
        try {
            channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false);
            channel.runPendingTasks();
            verify(first, never()).notifyChannelWritable();
            verify(second, never()).notifyChannelWritable();
            channel.unsafe().outboundBuffer().setUserDefinedWritability(1, true);
            channel.runPendingTasks();
            verify(first).notifyChannelWritable();
            verify(second).notifyChannelWritable();
            assertFalse(pending.isDone());
        } finally {
            for (long id = 1001; id <= 1005; id++) {
                serverCnx.getConsumers().remove(id);
            }
        }
    }

    @Test
    public void testWritabilityChangingDuringNotifications() throws Exception {
        resetChannel();
        Consumer first = mock(Consumer.class);
        Consumer second = mock(Consumer.class);
        AtomicInteger notifications = new AtomicInteger();
        for (Consumer consumer : List.of(first, second)) {
            doAnswer(inv -> {
                if (notifications.incrementAndGet() == 1) {
                    channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false);
                }
                return null;
            }).when(consumer).notifyChannelWritable();
        }
        serverCnx.getConsumers().put(1001, CompletableFuture.completedFuture(first));
        serverCnx.getConsumers().put(1002, CompletableFuture.completedFuture(second));
        try {
            channel.pipeline().fireChannelWritabilityChanged();
            channel.runPendingTasks();
            assertFalse(channel.isWritable());
            assertEquals(notifications.get(), 1, "skip the remaining consumer when writability changes");
            channel.unsafe().outboundBuffer().setUserDefinedWritability(1, true);
            channel.runPendingTasks();
            assertEquals(notifications.get(), 3, "the next writable transition must notify both consumers");
        } finally {
            serverCnx.getConsumers().remove(1001);
            serverCnx.getConsumers().remove(1002);
        }
    }

    @Test
    public void testWritabilityNotificationsDoNotReenterWhenHandlerWrites() throws Exception {
        resetChannel();
        channel.config().setWriteBufferWaterMark(new WriteBufferWaterMark(16, 32));
        Consumer first = mock(Consumer.class);
        Consumer second = mock(Consumer.class);
        AtomicInteger notifications = new AtomicInteger();
        AtomicInteger depth = new AtomicInteger();
        AtomicInteger maxDepth = new AtomicInteger();
        for (Consumer consumer : List.of(first, second)) {
            doAnswer(inv -> {
                maxDepth.accumulateAndGet(depth.incrementAndGet(), Math::max);
                try {
                    if (notifications.incrementAndGet() == 1) {
                        // Real writes and flushes cross both watermarks synchronously inside
                        // the notification handler, producing three nested writable events.
                        for (int i = 0; i < 3; i++) {
                            channel.write(Unpooled.buffer(128).writeZero(128));
                            assertFalse(channel.isWritable());
                            channel.flush();
                            assertTrue(channel.isWritable());
                        }
                    }
                } finally {
                    depth.decrementAndGet();
                }
                return null;
            }).when(consumer).notifyChannelWritable();
        }
        serverCnx.getConsumers().put(1001, CompletableFuture.completedFuture(first));
        serverCnx.getConsumers().put(1002, CompletableFuture.completedFuture(second));
        try {
            channel.pipeline().fireChannelWritabilityChanged();
            assertEquals(notifications.get(), 2, "nested writable events must not notify inline");
            channel.runPendingTasks();
            assertEquals(maxDepth.get(), 1, "a notification handler must not be called recursively");
            assertEquals(notifications.get(), 4, "nested events should share one deferred follow-up pass");
        } finally {
            serverCnx.getConsumers().remove(1001);
            serverCnx.getConsumers().remove(1002);
            ByteBuf outbound;
            while ((outbound = channel.readOutbound()) != null) {
                outbound.release();
            }
        }
    }

    protected void resetChannel() throws Exception {
        int maxMessageSize = 5 * 1024 * 1024;
        if (channel != null && channel.isActive()) {
            serverCnx.close();
            channel.close().get();
        }
        serverCnx = new ServerCnx(pulsar);
        serverCnx.setAuthRole("");
        channel = new EmbeddedChannel(new LengthFieldBasedFrameDecoder(
                maxMessageSize,
                0,
                4,
                0,
                4),
                (ChannelHandler) serverCnx);
    }

    protected void setChannelConnected() throws Exception {
        setChannelConnected(serverCnx);
    }

    protected void setChannelConnected(ServerCnx serverCnx) throws Exception {
        Field channelState = ServerCnx.class.getDeclaredField("state");
        channelState.setAccessible(true);
        channelState.set(serverCnx, State.Connected);
    }

    private void setConnectionVersion(int version) throws Exception {
        PulsarHandler cnx = serverCnx;
        Field versionField = PulsarHandler.class.getDeclaredField("remoteEndpointProtocolVersion");
        versionField.setAccessible(true);
        versionField.set(cnx, version);
    }

    protected Object getResponse() throws Exception {
        return getResponse(channel, clientChannelHelper);
    }

    protected Object getResponse(EmbeddedChannel channel, ClientChannelHelper clientChannelHelper) throws Exception {
        // Wait at most for 10s to get a response
        final long sleepTimeMs = 10;
        final long iterations = TimeUnit.SECONDS.toMillis(10) / sleepTimeMs;
        for (int i = 0; i < iterations; i++) {
            // Execute tasks submitted to ctx.executor() via thenAcceptAsync/thenRunAsync etc.
            channel.runPendingTasks();
            if (!channel.outboundMessages().isEmpty()) {
                Object outObject = channel.outboundMessages().remove();
                Object cmd = clientChannelHelper.getCommand(outObject);
                if (cmd instanceof CommandPing) {
                    if (channelsStoppedAnswerHealthCheck.contains(channel)) {
                        continue;
                    }
                    channel.writeInbound(Commands.newPong());
                    continue;
                }
                return cmd;
            } else {
                Thread.sleep(sleepTimeMs);
            }
        }

        throw new IOException("Failed to get response from socket within 10s");
    }

    protected Object tryPeekResponse(EmbeddedChannel channel, ClientChannelHelper clientChannelHelper) {
        while (true) {
            if (channel.outboundMessages().isEmpty()) {
                return null;
            } else {
                Object outObject = channel.outboundMessages().peek();
                Object cmd = clientChannelHelper.getCommand(outObject);
                if (cmd instanceof CommandPing) {
                    if (channelsStoppedAnswerHealthCheck.contains(channel)) {
                        continue;
                    }
                    channel.writeInbound(Commands.newPong());
                    channel.outboundMessages().remove();
                    continue;
                }
                return cmd;
            }
        }
    }

    private void setupMLAsyncCallbackMocks() {
        ledgerMock = ownMock(mock(ManagedLedger.class));
        cursorMock = ownMock(mock(ManagedCursor.class));
        doReturn(new ArrayList<>()).when(ledgerMock).getCursors();
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();

        // call openLedgerComplete with ledgerMock on ML factory asyncOpen
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenLedgerCallback) invocationOnMock.getArguments()[2]).openLedgerComplete(ledgerMock, null);
            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*success.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // call openLedgerFailed on ML factory asyncOpen
        doAnswer((Answer<Object>) invocationOnMock -> {
            new Thread(() -> ((OpenLedgerCallback) invocationOnMock.getArguments()[2])
                    .openLedgerFailed(new ManagedLedgerException("Managed ledger failure"), null)).start();

            return null;
        }).when(managedLedgerFactory)
                .asyncOpen(matches(".*fail.*"), any(ManagedLedgerConfig.class),
                        any(OpenLedgerCallback.class), any(Supplier.class), any());

        // call addComplete on ledger asyncAddEntry
        doAnswer((Answer<Object>) invocationOnMock -> {
            ((AddEntryCallback) invocationOnMock.getArguments()[2]).addComplete(
                    PositionFactory.create(-1, -1),
                    null,
                    invocationOnMock.getArguments()[3]);
            return null;
        }).when(ledgerMock).asyncAddEntry(any(ByteBuf.class), anyInt(), any(AddEntryCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> true).when(cursorMock).isDurable();

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[3]).openCursorComplete(cursorMock, null);
            return null;
        }).when(ledgerMock)
                .asyncOpenCursor(matches(".*success.*"), any(InitialPosition.class), any(OpenCursorCallback.class),
                        any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[4]).openCursorComplete(cursorMock, null);
            return null;
        }).when(ledgerMock)
                .asyncOpenCursor(matches(".*success.*"), any(InitialPosition.class), any(Map.class), any(Map.class),
                        any(OpenCursorCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[3])
                    .openCursorFailed(new ManagedLedgerException("Managed ledger failure"), null);
            return null;
        }).when(ledgerMock)
                .asyncOpenCursor(matches(".*fail.*"), any(InitialPosition.class), any(OpenCursorCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((OpenCursorCallback) invocationOnMock.getArguments()[3])
                    .openCursorFailed(new ManagedLedgerException("Managed ledger failure"), null);
            return null;
        }).when(ledgerMock)
                .asyncOpenCursor(matches(".*fail.*"), any(InitialPosition.class), any(Map.class), any(Map.class),
                        any(OpenCursorCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((DeleteCursorCallback) invocationOnMock.getArguments()[1]).deleteCursorComplete(null);
            return null;
        }).when(ledgerMock).asyncDeleteCursor(matches(".*success.*"), any(DeleteCursorCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((DeleteCursorCallback) invocationOnMock.getArguments()[1])
                    .deleteCursorFailed(new ManagedLedgerException("Managed ledger failure"), null);
            return null;
        }).when(ledgerMock).asyncDeleteCursor(matches(".*fail.*"), any(DeleteCursorCallback.class), any());

        doAnswer((Answer<Object>) invocationOnMock -> {
            ((CloseCallback) invocationOnMock.getArguments()[0]).closeComplete(null);
            return null;
        }).when(cursorMock).asyncClose(any(CloseCallback.class), any());

        doReturn(successSubName).when(cursorMock).getName();
    }

    @Test(timeOut = 30000)
    public void testInvalidTopicOnLookup() throws Exception {
        resetChannel();
        setChannelConnected();

        String invalidTopicName = "xx/ass/aa/aaa";

        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newLookup(invalidTopicName, true, 1));
        Object obj = getResponse();
        assertEquals(obj.getClass(), CommandLookupTopicResponse.class);
        CommandLookupTopicResponse res = (CommandLookupTopicResponse) obj;
        assertEquals(res.getError(), ServerError.InvalidTopicName);

        channel.finish();
    }

    @DataProvider
    public Object[][] lookupValidationFailures() {
        String namespace = "persistent://tenant/missing/";
        return new Object[][]{
                {namespace + "-partition-0", null, null},
                {namespace + "topic", ServerError.TopicNotFound, "Namespace not found"}
        };
    }

    @Test(dataProvider = "lookupValidationFailures", timeOut = 30000)
    public void testLookupValidationFailure(String topic, ServerError expectedError, String expectedMessage)
            throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int permits = lookupSemaphore.availablePermits();

        channel.writeInbound(Commands.newLookup(topic, false, 17));
        CommandLookupTopicResponse response = (CommandLookupTopicResponse) getResponse();
        assertThat(response.getRequestId()).isEqualTo(17L);
        assertThat(response.getResponse()).isEqualTo(LookupType.Failed);
        // The malformed partition row only exercises the response and permit release.
        if (expectedError != null) {
            assertThat(response.getError()).isEqualTo(expectedError);
            assertThat(response.getMessage()).isEqualTo(expectedMessage);
        }
        Awaitility.await().untilAsserted(() -> assertThat(lookupSemaphore.availablePermits()).isEqualTo(permits));
    }

    @DataProvider
    public Object[][] lookupTopicHelperAuthorizationFailures() {
        return new Object[][]{
                {CompletableFuture.completedFuture(false), ServerError.AuthorizationError,
                        "Don't have permission to connect to this namespace"},
                {CompletableFuture.failedFuture(new RuntimeException("Provider failed")), ServerError.ServiceNotReady,
                        "Provider failed"}
        };
    }

    @Test(dataProvider = "lookupTopicHelperAuthorizationFailures")
    public void testLookupTopicHelperPreservesAuthorizationErrors(CompletableFuture<Boolean> authorization,
                                                                  ServerError expectedError, String expectedMessage)
            throws Exception {
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        TopicName topic = TopicName.get(successTopicName);
        String role = "client";
        AuthenticationDataSource authData = AuthenticationDataAnonymous.INSTANCE;
        doReturn(authorization).when(authorizationService)
                .allowTopicOperationAsync(topic, TopicOperation.LOOKUP, null, role, null, authData);

        ByteBuf frame = TopicLookupBase.lookupTopicAsync(pulsar, topic, false, role, null, authData, null, 18,
                null, Collections.emptyMap()).get(10, TimeUnit.SECONDS);
        CommandLookupTopicResponse response = (CommandLookupTopicResponse) clientChannelHelper.getCommand(frame);
        assertThat(response.getRequestId()).isEqualTo(18L);
        assertThat(response.getResponse()).isEqualTo(LookupType.Failed);
        assertThat(response.getError()).isEqualTo(expectedError);
        assertThat(response.getMessage()).isEqualTo(expectedMessage);
        verify(authorizationService).allowTopicOperationAsync(topic, TopicOperation.LOOKUP, null, role, null, authData);
        verify(namespaceService, never()).getBrokerServiceUrlAsync(eq(topic), any());
    }

    @Test
    public void testLookupTopicHelperRejectsDisabledScalableTopicBeforeAuthorization() throws Exception {
        svcConfig.setScalableTopicsEnabled(false);
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(authorizationService).when(brokerService).getAuthorizationService();

        TopicName topic = TopicName.get("topic://tenant/namespace/scalable");
        ByteBuf frame = TopicLookupBase.lookupTopicAsync(pulsar, topic, false, "client", null,
                AuthenticationDataAnonymous.INSTANCE, null, 18, null, Collections.emptyMap())
                .get(10, TimeUnit.SECONDS);
        CommandLookupTopicResponse response = (CommandLookupTopicResponse) clientChannelHelper.getCommand(frame);
        assertThat(response.getResponse()).isEqualTo(LookupType.Failed);
        assertThat(response.getError()).isEqualTo(ServerError.InvalidTopicName);
        verifyNoInteractions(authorizationService);
    }

    @Test(timeOut = 30000)
    public void testInvalidTopicOnProducer() throws Exception {
        resetChannel();
        setChannelConnected();

        String invalidTopicName = "xx/ass/aa/aaa";

        resetChannel();
        setChannelConnected();

        ByteBuf clientCommand = Commands.newProducer(invalidTopicName, 1 /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);
        Object obj = getResponse();
        assertEquals(obj.getClass(), CommandError.class);
        CommandError res = (CommandError) obj;
        assertEquals(res.getError(), ServerError.InvalidTopicName);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testInvalidTopicOnSubscribe() throws Exception {
        resetChannel();
        setChannelConnected();

        String invalidTopicName = "xx/ass/aa/aaa";

        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newSubscribe(invalidTopicName, "test-subscription", 1, 1, SubType.Exclusive, 0,
                "consumerName", 0 /*avoid reseting cursor*/));
        Object obj = getResponse();
        assertEquals(obj.getClass(), CommandError.class);
        CommandError res = (CommandError) obj;
        assertEquals(res.getError(), ServerError.InvalidTopicName);

        channel.finish();
    }

    @Test
    public void testDelayedClosedProducer() throws Exception {
        resetChannel();
        setChannelConnected();

        CompletableFuture<Optional<Topic>> delayFuture = new CompletableFuture<>();
        doReturn(delayFuture).when(brokerService).getTopicCreatingIfAllowed(any(TopicName.class), any());
        // Create producer first time
        int producerId = 1;
        ByteBuf clientCommand = Commands.newProducer(successTopicName, producerId /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        ByteBuf closeProducerCmd = Commands.newCloseProducer(producerId, 2);
        channel.writeInbound(closeProducerCmd);

        Topic topic = mock(Topic.class);
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicCreatingIfAllowed(any(TopicName.class), any());
        doReturn(CompletableFuture.completedFuture(false)).when(topic).hasSchema();

        clientCommand = Commands.newProducer(successTopicName, producerId /* producer id */, 1 /* request id */,
                "prod-name", Collections.emptyMap(), false);
        channel.writeInbound(clientCommand);

        Object response = getResponse();
        assertTrue(response instanceof CommandSuccess);

        channel.finishAndReleaseAll();
    }

    @Test(timeOut = 30000)
    public void testTopicIsNotReady() throws Exception {
        resetChannel();
        setChannelConnected();

        // 1st subscribe command to load the topic
        ByteBuf clientCommand1 = Commands.newSubscribe(successTopicName, successSubName, 1 /* consumer id */,
                1 /* request id */, SubType.Shared, 0 /* priority level */, "c1" /* consumer name */,
                0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand1);

        Object response1 = getResponse();
        assertEquals(response1.getClass(), CommandSuccess.class);
        assertEquals(((CommandSuccess) response1).getRequestId(), 1);

        // Force the checkTopicNsOwnership method to throw ServiceUnitNotReadyException
        doReturn(FutureUtil.failedFuture(new ServiceUnitNotReadyException("Service unit is not ready")))
                .when(brokerService).checkTopicNsOwnership(anyString());

        // 2nd subscribe command when the service unit is not ready
        ByteBuf clientCommand2 = Commands.newSubscribe(successTopicName, successSubName, 2 /* consumer id */,
                2 /* request id */, SubType.Shared, 0 /* priority level */, "c2" /* consumer name */,
                0 /* avoid reseting cursor */);
        channel.writeInbound(clientCommand2);

        Object response2 = getResponse();
        assertEquals(response2.getClass(), CommandError.class);
        assertEquals(((CommandError) response2).getError(), ServerError.ServiceNotReady);
        assertEquals(((CommandError) response2).getRequestId(), 2);

        // Producer command when the service unit is not ready
        ByteBuf clientCommand3 = Commands.newProducer(successTopicName, 1 /* producer id */, 3 /* request id */,
                "p1" /* producer name */, Collections.emptyMap(), false);
        channel.writeInbound(clientCommand3);

        Object response3 = getResponse();
        assertEquals(response3.getClass(), CommandError.class);
        assertEquals(((CommandError) response3).getError(), ServerError.ServiceNotReady);
        assertEquals(((CommandError) response3).getRequestId(), 3);

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespace() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, null, null, null);
        channel.writeInbound(clientCommand);
        CommandGetTopicsOfNamespaceResponse response = (CommandGetTopicsOfNamespaceResponse) getResponse();

        assertEquals(response.getTopicsList(), topics);
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(topics));
        assertTrue(response.isChanged());
        assertFalse(response.isFiltered());

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceDisabledFiltering() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(false);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL,
                "use/ns-abc/topic-.*", null, null);
        channel.writeInbound(clientCommand);
        CommandGetTopicsOfNamespaceResponse response = (CommandGetTopicsOfNamespaceResponse) getResponse();

        assertEquals(response.getTopicsList(), topics);
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(topics));
        assertTrue(response.isChanged());
        assertFalse(response.isFiltered());

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceLongPattern() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setSubscriptionPatternMaxLength(10);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL,
                "use/ns-abc/(t|o|to|p|i|c)+-?)+!", null, null);
        channel.writeInbound(clientCommand);
        CommandGetTopicsOfNamespaceResponse response = (CommandGetTopicsOfNamespaceResponse) getResponse();

        assertEquals(response.getTopicsList(), topics);
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(topics));
        assertTrue(response.isChanged());
        assertFalse(response.isFiltered());

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceInvalidPattern() throws Exception {
        resetChannel();
        setChannelConnected();
        for (var implementation : TopicsPattern.RegexImplementation.values()) {
            svcConfig.setTopicsPatternRegexImplementation(implementation);
            channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                    "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, "use/ns-abc/[", null, null));
            CommandError error = (CommandError) getResponse();
            assertThat(error.getError()).as("Invalid pattern with %s", implementation)
                    .isEqualTo(ServerError.InvalidTopicName);
            assertThat(error.getMessage()).startsWith("Invalid topics pattern: ");
        }
        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceFiltering() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL,
                "use/ns-abc/topic-.*", "SOME_HASH", null);
        channel.writeInbound(clientCommand);
        CommandGetTopicsOfNamespaceResponse response = (CommandGetTopicsOfNamespaceResponse) getResponse();

        assertEquals(response.getTopicsList(), matchingTopics);
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(matchingTopics));
        assertTrue(response.isChanged());
        assertTrue(response.isFiltered());

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceNoChange() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL,
                "use/ns-abc/topic-.*", TopicList.calculateHash(matchingTopics), null);
        channel.writeInbound(clientCommand);
        CommandGetTopicsOfNamespaceResponse response = (CommandGetTopicsOfNamespaceResponse) getResponse();

        assertEquals(response.getTopicsList(), Collections.emptyList());
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(matchingTopics));
        assertFalse(response.isChanged());
        assertTrue(response.isFiltered());

        channel.finish();
    }

    @DataProvider(name = "unsupportedTopicDomainPatterns")
    public Object[][] unsupportedTopicDomainPatterns() {
        return new Object[][]{{"foo://public/default/.*"}, {"://public/default/.*"}, {"persistent://"}};
    }

    @Test(timeOut = 30000, dataProvider = "unsupportedTopicDomainPatterns")
    public void testGetTopicsOfNamespaceWithUnsupportedTopicDomainPatternReturnsInvalidTopicName(String pattern)
            throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        setChannelConnected();
        // The pattern is invalid. It must be rejected with the non-retriable InvalidTopicName error, like a pattern
        // with a regex syntax error, and not with the retriable MetadataError of the generic failure branch: a
        // client that retries retriable errors would retry this request that can never succeed.
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        Object response = getResponse();
        assertTrue(response instanceof CommandError, "expected a CommandError but got " + response);
        CommandError error = (CommandError) response;
        assertEquals(error.getRequestId(), 1);
        assertEquals(error.getError(), ServerError.InvalidTopicName);
        assertThat(error.getMessage()).startsWith("Invalid topics pattern: ");
        channel.finish();
    }

    @Test(timeOut = 30000, dataProvider = "unsupportedTopicDomainPatterns")
    public void testWatchTopicListWithUnsupportedTopicDomainPatternReturnsInvalidTopicName(String pattern)
            throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        setChannelConnected();
        // The error must be InvalidTopicName, like for a pattern with a regex syntax error, and not the
        // AuthorizationError of the generic failure branch.
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(1, 2, "use/ns-abc", pattern, null)));
        Object response = getResponse();
        assertTrue(response instanceof CommandError, "expected a CommandError but got " + response);
        CommandError error = (CommandError) response;
        assertEquals(error.getRequestId(), 1);
        assertEquals(error.getError(), ServerError.InvalidTopicName);
        assertThat(error.getMessage()).startsWith("Invalid topics pattern: ");
        channel.finish();
    }

    @Test
    public void testWatchTopicList() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        resetChannel();
        @Cleanup
        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        setChannelConnected();
        BaseCommand command = Commands.newWatchTopicList(1, 3, "use/ns-abc", "use/ns-abc/topic-.*", null);
        ByteBuf serializedCommand = Commands.serializeWithSize(command);

        channel.writeInbound(serializedCommand);
        Object resp = getResponse();
        System.out.println(resp);
        CommandWatchTopicListSuccess response = (CommandWatchTopicListSuccess) resp;

        assertEquals(response.getTopicsList(), matchingTopics);
        assertEquals(response.getTopicsHash(), TopicList.calculateHash(matchingTopics));
        assertEquals(response.getWatcherId(), 3);

        channel.finish();
    }

    @Test
    public void testDynamicSubscriptionPatternConfigsOnExistingConnection() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setEnableBrokerTopicListWatcher(true);
        svcConfig.setSubscriptionPatternMaxLength(50);
        svcConfig.setTopicsPatternRegexImplementation(TopicsPattern.RegexImplementation.RE2J_WITH_JDK_FALLBACK);
        resetChannel();
        @Cleanup
        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        setChannelConnected();

        String pattern = "use/ns-abc/topic-.*";
        String jdkOnlyPattern = "use/ns-abc/topic-(?!2).*";

        // 1. Dynamically disable and re-enable enableBrokerSideSubscriptionPatternEvaluation on existing connection
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        CommandGetTopicsOfNamespaceResponse resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertTrue(resp.isFiltered());
        assertEquals(resp.getTopicsList(), matchingTopics);

        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(false);
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 2, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertFalse(resp.isFiltered());
        assertEquals(resp.getTopicsList(), topics);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(3, 10, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 3);
            assertEquals(err.getError(), ServerError.NotAllowedError);
        });

        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 4, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertTrue(resp.isFiltered());
        assertEquals(resp.getTopicsList(), matchingTopics);

        // 2. Dynamically change subscriptionPatternMaxLength on existing connection
        svcConfig.setSubscriptionPatternMaxLength(10);
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 5, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertFalse(resp.isFiltered());
        assertEquals(resp.getTopicsList(), topics);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(6, 11, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 6);
            assertEquals(err.getError(), ServerError.NotAllowedError);
        });

        svcConfig.setSubscriptionPatternMaxLength(50);
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(7, 12, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, success -> {
            assertEquals(success.getWatcherId(), 12);
            assertEquals(success.getTopicsList(), matchingTopics);
        });

        // 3. Dynamically disable and re-enable enableBrokerTopicListWatcher on existing connection:
        //    existing active watcher (12) can still reconcile, while new watcher registration (13) is rejected
        svcConfig.setEnableBrokerTopicListWatcher(false);
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(8, 12, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, success -> {
            assertEquals(success.getWatcherId(), 12);
            assertEquals(success.getTopicsList(), matchingTopics);
        });
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(12, 18)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(9, 13, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 9);
            assertEquals(err.getError(), ServerError.NotAllowedError);
            assertThat(err.getMessage()).contains("Topic list watcher is disabled");
        });

        // GetTopicsOfNamespace filtering still works when only topic list watcher is disabled
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 10, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertTrue(resp.isFiltered());
        assertEquals(resp.getTopicsList(), matchingTopics);

        svcConfig.setEnableBrokerTopicListWatcher(true);
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(11, 14, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, success -> {
            assertEquals(success.getWatcherId(), 14);
            assertEquals(success.getTopicsList(), matchingTopics);
        });
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(14, 12)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);

        // 4. Dynamically change topicsPatternRegexImplementation on existing connection
        svcConfig.setTopicsPatternRegexImplementation(TopicsPattern.RegexImplementation.RE2J);
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(13, 15, "use/ns-abc", jdkOnlyPattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 13);
            assertEquals(err.getError(), ServerError.InvalidTopicName);
        });

        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 14, CommandGetTopicsOfNamespace.Mode.ALL, jdkOnlyPattern, null, null));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertThat(err.getRequestId()).isEqualTo(14);
            assertThat(err.getError()).isEqualTo(ServerError.InvalidTopicName);
            assertThat(err.getMessage()).startsWith("Invalid topics pattern: ");
        });

        svcConfig.setTopicsPatternRegexImplementation(TopicsPattern.RegexImplementation.JDK);
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(15, 16, "use/ns-abc", jdkOnlyPattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, success -> {
            assertEquals(success.getWatcherId(), 16);
            assertEquals(success.getTopicsList(), List.of("persistent://use/ns-abc/topic-1"));
        });
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(16, 16)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);

        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 17, CommandGetTopicsOfNamespace.Mode.ALL, jdkOnlyPattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertTrue(resp.isFiltered());
        assertEquals(resp.getTopicsList(), List.of("persistent://use/ns-abc/topic-1"));

        channel.finish();
    }

    @Test
    public void testDynamicEnableBrokerTopicListWatcherOnNewConnection() throws Exception {
        svcConfig.setEnableBrokerTopicListWatcher(false);
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandConnected.class, connected -> {
            assertFalse(connected.getFeatureFlags().isSupportsTopicWatchers());
            assertFalse(connected.getFeatureFlags().isSupportsTopicWatcherReconcile());
        });
        channel.finish();

        svcConfig.setEnableBrokerTopicListWatcher(true);
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandConnected.class, connected -> {
            assertTrue(connected.getFeatureFlags().isSupportsTopicWatchers());
            assertTrue(connected.getFeatureFlags().isSupportsTopicWatcherReconcile());
        });
        channel.finish();
    }

    @Test
    public void testSubscriptionPatternNamespacePolicyOverrides() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setSubscriptionPatternMaxLength(50);
        resetChannel();
        @Cleanup
        BackGroundExecutor backGroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        setChannelConnected();

        NamespaceName ns = NamespaceName.get("use/ns-abc");
        String pattern = "use/ns-abc/topic-.*";

        // 1. Namespace policy disables evaluation
        Policies disabledPolicies = new Policies();
        disabledPolicies.enableBrokerSideSubscriptionPatternEvaluation = false;
        pulsarTestContext.getPulsarResources().getNamespaceResources().createPolicies(ns, disabledPolicies);

        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        CommandGetTopicsOfNamespaceResponse resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertFalse(resp.isFiltered());
        assertEquals(resp.getTopicsList(), topics);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(2, 10, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 2);
            assertEquals(err.getError(), ServerError.NotAllowedError);
        });

        // 2. Namespace policy re-enables evaluation but lowers max length below pattern length
        pulsarTestContext.getPulsarResources().getNamespaceResources().setPolicies(ns, p -> {
            p.enableBrokerSideSubscriptionPatternEvaluation = true;
            p.subscriptionPatternMaxLength = 10;
            return p;
        });
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 3, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertFalse(resp.isFiltered());
        assertEquals(resp.getTopicsList(), topics);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(4, 11, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class, err -> {
            assertEquals(err.getRequestId(), 4);
            assertEquals(err.getError(), ServerError.NotAllowedError);
        });

        // 3. Namespace policy raises max length -> filtering and watcher both succeed
        pulsarTestContext.getPulsarResources().getNamespaceResources().setPolicies(ns, p -> {
            p.subscriptionPatternMaxLength = 100;
            return p;
        });
        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 5, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));
        resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertTrue(resp.isFiltered());
        assertEquals(resp.getTopicsList(), matchingTopics);

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(6, 12, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, success -> {
            assertEquals(success.getWatcherId(), 12);
            assertEquals(success.getTopicsList(), matchingTopics);
        });
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(12, 7)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);

        channel.finish();
    }

    @Test
    public void testGetTopicsOfNamespaceResolvesPoliciesBeforeFetchingTopics() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setSubscriptionPatternMaxLength(50);
        resetChannel();
        setChannelConnected();

        NamespaceName ns = NamespaceName.get("use/ns-abc");
        String pattern = "use/ns-abc/topic-.*";
        NamespaceResources mockNamespaceResources = ownMock(mock(NamespaceResources.class));
        PulsarResources mockPulsarResources = ownMock(mock(PulsarResources.class));
        doReturn(mockNamespaceResources).when(mockPulsarResources).getNamespaceResources();
        doReturn(pulsarTestContext.getPulsarResources().getTopicResources())
                .when(mockPulsarResources).getTopicResources();
        doReturn(mockPulsarResources).when(pulsar).getPulsarResources();

        CompletableFuture<Optional<Policies>> pendingPolicies = new CompletableFuture<>();
        doReturn(pendingPolicies).when(mockNamespaceResources).getPoliciesAsync(ns);

        channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, pattern, null, null));

        // While policy metadata is still pending, topics must not be fetched and no response sent
        verify(namespaceService, never()).getListOfUserTopicsByProperties(eq(ns), any(), any());
        assertNull(channel.readOutbound());

        // Completing the policy future triggers topic listing and applies the namespace override
        Policies disabledPolicies = new Policies();
        disabledPolicies.enableBrokerSideSubscriptionPatternEvaluation = false;
        pendingPolicies.complete(Optional.of(disabledPolicies));

        verify(namespaceService).getListOfUserTopicsByProperties(eq(ns), any(), any());
        CommandGetTopicsOfNamespaceResponse resp = (CommandGetTopicsOfNamespaceResponse) getResponse();
        assertFalse(resp.isFiltered());
        assertEquals(resp.getTopicsList(), topics);

        channel.finish();
    }

    @DataProvider
    public Object[][] retryWatchBeforeOldAuthorizationCompletes() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @DataProvider
    public Object[][] delayedWatchAuthorizationResults() {
        return new Object[][] {{"allowed"}, {"denied"}, {"exception"}};
    }

    @Test(dataProvider = "delayedWatchAuthorizationResults", timeOut = 30000)
    public void testSameIdWatchRetryDoesNotWaitForOldAuthorization(String authorizationResult) throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setAuthorizationEnabled(true);
        CompletableFuture<Boolean> delayedAuthorization = new CompletableFuture<>();
        AuthorizationService authorization = mock(AuthorizationService.class);
        doReturn(delayedAuthorization, CompletableFuture.completedFuture(true)).when(authorization)
                .allowNamespaceOperationAsync(any(), any(), any(), any());
        doReturn(authorization).when(brokerService).getAuthorizationService();
        var pulsarResources = pulsar.getPulsarResources();
        TopicResources resources = ownMock(spy(pulsarResources.getTopicResources()));
        doReturn(resources).when(pulsarResources).getTopicResources();
        resetChannel();
        @Cleanup
        BackGroundExecutor backgroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        try {
            channel.writeInbound(Commands.newConnect("none", "", null));
            assertThat(getResponse()).isInstanceOf(CommandConnected.class);
            var lookupSemaphore = brokerService.getLookupRequestSemaphore();
            int lookupPermits = lookupSemaphore.availablePermits();

            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(1, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
            assertThat(delayedAuthorization).isNotDone();
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(lookupPermits - 1);
            verify(resources, never()).registerPersistentTopicListener(any(TopicListener.class));

            // Older clients retry the same watcher id without sending CLOSE after a local request timeout.
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(2, 3, "use/ns-abc", "use/ns-abc/topic-1", null)));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, response -> {
                assertThat(response.getRequestId()).isEqualTo(2);
                assertThat(response.getTopicsList()).containsExactly(matchingTopics.get(0));
            });
            assertThat(delayedAuthorization).as("Retry must complete before the old authorization").isNotDone();
            assertThat(lookupSemaphore.availablePermits()).as("Only the old authorization keeps a permit")
                    .isEqualTo(lookupPermits - 1);
            ArgumentCaptor<TopicListener> listeners = ArgumentCaptor.forClass(TopicListener.class);
            verify(resources).registerPersistentTopicListener(listeners.capture());
            TopicListener initializedWatcher = listeners.getValue();

            if ("exception".equals(authorizationResult)) {
                delayedAuthorization.completeExceptionally(new IllegalStateException("Authorization failed"));
            } else {
                delayedAuthorization.complete("allowed".equals(authorizationResult));
            }
            if ("allowed".equals(authorizationResult)) {
                assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, response -> {
                    assertThat(response.getRequestId()).isEqualTo(1);
                    assertThat(response.getTopicsList()).containsExactly(matchingTopics.get(0));
                });
            } else {
                assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class,
                        response -> assertThat(response.getRequestId()).isEqualTo(1));
            }
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(lookupPermits);
            verify(resources).registerPersistentTopicListener(any(TopicListener.class));
            verify(resources, never()).deregisterPersistentTopicListener(any(TopicListener.class));

            // A late success, denial or failure must leave the initialized watcher usable with the retry's pattern.
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(3, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class, response -> {
                assertThat(response.getRequestId()).isEqualTo(3);
                assertThat(response.getTopicsList()).containsExactly(matchingTopics.get(0));
            });
            verify(resources).registerPersistentTopicListener(any(TopicListener.class));
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(lookupPermits);
            channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(3, 4)));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandSuccess.class,
                    response -> assertThat(response.getRequestId()).isEqualTo(4));
            verify(resources).deregisterPersistentTopicListener(same(initializedWatcher));
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(lookupPermits);
            assertThat(channel.isActive()).isTrue();
        } finally {
            delayedAuthorization.complete(false);
            channel.finishAndReleaseAll();
        }
    }

    @Test(dataProvider = "retryWatchBeforeOldAuthorizationCompletes", timeOut = 30000)
    public void testWatchCloseBeforeAuthorizationPreventsLateRegistration(boolean alreadyRegistered,
                                                                         boolean retryBeforeAuthorization)
            throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setAuthorizationEnabled(true);
        CompletableFuture<Boolean> delayedAuthorization = new CompletableFuture<>();
        AuthorizationService authorization = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(true)).when(authorization)
                .allowNamespaceOperationAsync(any(), any(), any(), any());
        doReturn(authorization).when(brokerService).getAuthorizationService();
        TopicResources resources = ownMock(spy(pulsar.getPulsarResources().getTopicResources()));
        var pulsarResources = pulsar.getPulsarResources();
        doReturn(resources).when(pulsarResources).getTopicResources();
        resetChannel();
        @Cleanup
        BackGroundExecutor backgroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        int lookupPermits = brokerService.getLookupRequestSemaphore().availablePermits();

        // Another handler keeps this pooled connection alive throughout the abandoned WATCH request.
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(10, 99, "use/ns-abc", "use/ns-abc/topic-.*", null)));
        assertThat(getResponse()).isInstanceOf(CommandWatchTopicListSuccess.class);
        ArgumentCaptor<TopicListener> listeners = ArgumentCaptor.forClass(TopicListener.class);
        verify(resources).registerPersistentTopicListener(listeners.capture());
        TopicListener otherWatcher = listeners.getValue();
        if (alreadyRegistered) {
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(11, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
            assertThat(getResponse()).isInstanceOf(CommandWatchTopicListSuccess.class);
        }
        doReturn(delayedAuthorization, CompletableFuture.completedFuture(true)).when(authorization)
                .allowNamespaceOperationAsync(any(), any(), any(), any());

        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(1, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
        assertThat(delayedAuthorization).isNotDone();
        assertThat(brokerService.getLookupRequestSemaphore().availablePermits()).isEqualTo(lookupPermits - 1);
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(3, 2)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandSuccess.class,
                response -> assertThat(response.getRequestId()).isEqualTo(2));
        assertThat(channel.isActive()).isTrue();

        if (retryBeforeAuthorization) {
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(3, 3, "use/ns-abc", "use/ns-abc/topic-1", null)));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class,
                    response -> assertThat(response.getTopicsList()).containsExactly(matchingTopics.get(0)));
        }

        // The client may already have timed out and discarded request 1. A late authorization must not revive it.
        delayedAuthorization.complete(true);
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class,
                response -> assertThat(response.getRequestId()).isEqualTo(1));
        verify(resources, times(1 + (alreadyRegistered ? 1 : 0) + (retryBeforeAuthorization ? 1 : 0)))
                .registerPersistentTopicListener(any(TopicListener.class));
        verify(resources, never()).deregisterPersistentTopicListener(same(otherWatcher));
        assertThat(brokerService.getLookupRequestSemaphore().availablePermits()).isEqualTo(lookupPermits);
        assertThat(channel.isActive()).isTrue();

        if (retryBeforeAuthorization) {
            // The old authorization callback must neither initialize nor remove the new generation.
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(4, 3, "use/ns-abc", "use/ns-abc/topic-1", null)));
            assertThat(getResponse()).isInstanceOfSatisfying(CommandWatchTopicListSuccess.class,
                    response -> assertThat(response.getTopicsList()).containsExactly(matchingTopics.get(0)));
            channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(3, 5)));
            assertThat(getResponse()).isInstanceOf(CommandSuccess.class);
            verify(resources, times(alreadyRegistered ? 2 : 1))
                    .deregisterPersistentTopicListener(any(TopicListener.class));
        }
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(6, 99, "use/ns-abc", "use/ns-abc/topic-.*", null)));
        assertThat(getResponse()).isInstanceOf(CommandWatchTopicListSuccess.class);
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(99, 7)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);
        verify(resources).deregisterPersistentTopicListener(same(otherWatcher));
        assertThat(channel.isActive()).isTrue();
        channel.finish();
    }

    @DataProvider
    public Object[][] rejectedWatchRequests() {
        return new Object[][] {{false, "denied"}, {true, "denied"}, {false, "exception"}, {true, "exception"},
                {false, "invalid-pattern"}, {true, "invalid-pattern"},
                {false, "not-allowed"}, {true, "not-allowed"}};
    }

    @Test(dataProvider = "rejectedWatchRequests", timeOut = 30000)
    public void testRejectedWatchRequestReleasesPermitAndOnlyItsReservation(boolean alreadyRegistered, String failure)
            throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setSubscriptionPatternMaxLength(64);
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorization = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(true)).when(authorization)
                .allowNamespaceOperationAsync(any(), any(), any(), any());
        doReturn(authorization).when(brokerService).getAuthorizationService();
        var pulsarResources = pulsar.getPulsarResources();
        TopicResources resources = ownMock(spy(pulsarResources.getTopicResources()));
        doReturn(resources).when(pulsarResources).getTopicResources();
        resetChannel();
        @Cleanup
        BackGroundExecutor backgroundExecutor = startBackgroundExecutorForEmbeddedChannel(channel);
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        int permits = brokerService.getLookupRequestSemaphore().availablePermits();
        if (alreadyRegistered) {
            channel.writeInbound(Commands.serializeWithSize(
                    Commands.newWatchTopicList(10, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
            assertThat(getResponse()).isInstanceOf(CommandWatchTopicListSuccess.class);
        }
        CompletableFuture<Boolean> authorizationResult = switch (failure) {
            case "denied" -> CompletableFuture.completedFuture(false);
            case "exception" -> CompletableFuture.failedFuture(new IllegalStateException("Authorization failed"));
            default -> CompletableFuture.completedFuture(true);
        };
        doReturn(authorizationResult).when(authorization).allowNamespaceOperationAsync(any(), any(), any(), any());
        String pattern = switch (failure) {
            case "invalid-pattern" -> "use/ns-abc/[";
            case "not-allowed" -> "use/ns-abc/" + "a".repeat(65);
            default -> "use/ns-abc/topic-.*";
        };
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(20, 3, "use/ns-abc", pattern, null)));
        assertThat(getResponse()).isInstanceOfSatisfying(CommandError.class,
                response -> assertThat(response.getRequestId()).isEqualTo(20));
        assertThat(brokerService.getLookupRequestSemaphore().availablePermits()).isEqualTo(permits);
        verify(resources, times(alreadyRegistered ? 1 : 0)).registerPersistentTopicListener(any(TopicListener.class));
        verify(resources, never()).deregisterPersistentTopicListener(any(TopicListener.class));

        doReturn(CompletableFuture.completedFuture(true)).when(authorization)
                .allowNamespaceOperationAsync(any(), any(), any(), any());
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(30, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
        assertThat(getResponse()).isInstanceOf(CommandWatchTopicListSuccess.class);
        verify(resources).registerPersistentTopicListener(any(TopicListener.class));
        assertThat(brokerService.getLookupRequestSemaphore().availablePermits()).isEqualTo(permits);
        channel.writeInbound(Commands.serializeWithSize(Commands.newWatchTopicListClose(3, 31)));
        assertThat(getResponse()).isInstanceOf(CommandSuccess.class);
        verify(resources).deregisterPersistentTopicListener(any(TopicListener.class));
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testConnectionInactiveCancelsWatchAwaitingAuthorization() throws Exception {
        svcConfig.setEnableBrokerSideSubscriptionPatternEvaluation(true);
        svcConfig.setAuthorizationEnabled(true);
        CompletableFuture<Boolean> authorizationResult = new CompletableFuture<>();
        AuthorizationService authorization = mock(AuthorizationService.class);
        doReturn(authorizationResult).when(authorization).allowNamespaceOperationAsync(any(), any(), any(), any());
        doReturn(authorization).when(brokerService).getAuthorizationService();
        var pulsarResources = pulsar.getPulsarResources();
        TopicResources resources = ownMock(spy(pulsarResources.getTopicResources()));
        doReturn(resources).when(pulsarResources).getTopicResources();
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        int permits = brokerService.getLookupRequestSemaphore().availablePermits();
        channel.writeInbound(Commands.serializeWithSize(
                Commands.newWatchTopicList(1, 3, "use/ns-abc", "use/ns-abc/topic-.*", null)));
        channel.close().sync();
        authorizationResult.complete(true);
        // the permit is returned after the namespace policies have been read asynchronously
        Awaitility.await().untilAsserted(
                () -> assertThat(brokerService.getLookupRequestSemaphore().availablePermits()).isEqualTo(permits));
        verify(resources, never()).registerPersistentTopicListener(any(TopicListener.class));
    }

    @Test
    public void testNeverDelayConsumerFutureWhenNotFail() throws Exception {
        // Mock ServerCnx.field: consumers
        ConcurrentLongHashMap.Builder mapBuilder = ownMock(Mockito.mock(ConcurrentLongHashMap.Builder.class));
        Mockito.when(mapBuilder.expectedItems(Mockito.anyInt())).thenReturn(mapBuilder);
        Mockito.when(mapBuilder.concurrencyLevel(Mockito.anyInt())).thenReturn(mapBuilder);
        ConcurrentLongHashMap consumers = ownMock(Mockito.mock(ConcurrentLongHashMap.class));
        Mockito.when(mapBuilder.build()).thenReturn(consumers);
        ArgumentCaptor<Long> ignoreArgumentCaptor = ArgumentCaptor.forClass(Long.class);
        final ArgumentCaptor<CompletableFuture> deleteTimesMark = ArgumentCaptor.forClass(CompletableFuture.class);
        Mockito.when(consumers.remove(ignoreArgumentCaptor.capture())).thenReturn(true);
        Mockito.when(consumers.remove(ignoreArgumentCaptor.capture(), deleteTimesMark.capture())).thenReturn(true);
        // case1: exists existingConsumerFuture, already complete or delay done after execute 'isDone()' many times
        // case2: exists existingConsumerFuture, delay complete after execute 'isDone()' many times
        // Why is the design so complicated, see: https://github.com/apache/pulsar/pull/15051
        // Try a delay of 3 stages. The simulation is successful after repeated judgments.
        for (AtomicInteger futureWillDoneAfterDelayTimes = new AtomicInteger(1);
             futureWillDoneAfterDelayTimes.intValue() <= 3;
             futureWillDoneAfterDelayTimes.incrementAndGet()) {
            final AtomicInteger futureCallTimes = new AtomicInteger();
            final Consumer mockConsumer = Mockito.mock(Consumer.class);
            CompletableFuture existingConsumerFuture = new CompletableFuture<Consumer>() {

                private boolean complete;

                // delay complete after execute 'isDone()' many times
                @Override
                public boolean isDone() {
                    if (complete) {
                        return true;
                    }
                    int executeIsDoneCommandTimes = futureCallTimes.incrementAndGet();
                    return executeIsDoneCommandTimes >= futureWillDoneAfterDelayTimes.intValue();
                }

                // if trig "getNow()", then complete
                @Override
                public Consumer get() {
                    complete = true;
                    return mockConsumer;
                }

                // if trig "get()", then complete
                @Override
                public Consumer get(long timeout, TimeUnit unit) {
                    complete = true;
                    return mockConsumer;
                }

                // if trig "get()", then complete
                @Override
                public Consumer getNow(Consumer ifAbsent) {
                    complete = true;
                    return mockConsumer;
                }

                // never fail
                public boolean isCompletedExceptionally() {
                    return false;
                }
            };
            Mockito.when(consumers.putIfAbsent(anyLong(), Mockito.any())).thenReturn(existingConsumerFuture);
            // do test: delay complete after execute 'isDone()' many times
            // Why is the design so complicated, see: https://github.com/apache/pulsar/pull/15051
            try (MockedStatic<ConcurrentLongHashMap> theMock = Mockito.mockStatic(ConcurrentLongHashMap.class)) {
                // Inject consumers to ServerCnx
                theMock.when(ConcurrentLongHashMap::newBuilder).thenReturn(mapBuilder);
                // reset channels( serverChannel, clientChannel )
                resetChannel();
                setChannelConnected();
                // auth check disable
                svcConfig.setAuthenticationEnabled(false);
                svcConfig.setAuthorizationEnabled(false);
                // do subscribe
                ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                        successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                        "test" /* consumer name */, 0 /* avoid reseting cursor */);
                channel.writeInbound(clientCommand);
                Object responseObj = getResponse();
                Predicate<Object> responseAssert = obj -> {
                    if (responseObj instanceof CommandSuccess) {
                        return true;
                    }
                    if (responseObj instanceof CommandError) {
                        CommandError commandError = (CommandError) responseObj;
                        return ServerError.ServiceNotReady == commandError.getError();
                    }
                    return false;
                };
                if (futureWillDoneAfterDelayTimes.intValue() == 1) {
                    // already complete: the existing consumer is closed before its future is removed
                    Mockito.verify(mockConsumer).close();
                    assertTrue(deleteTimesMark.getAllValues().contains(existingConsumerFuture));
                } else {
                    // not complete yet: assert no consumer-delete event occur
                    assertFalse(deleteTimesMark.getAllValues().contains(existingConsumerFuture));
                }
                // assert without another error occur
                assertTrue(responseAssert.test(responseAssert));
                // Server will not close the connection
                assertTrue(channel.isOpen());
                channel.finish();
            }
        }
        // case3: exists existingConsumerFuture, already complete and exception
        CompletableFuture existingConsumerFuture = Mockito.mock(CompletableFuture.class);
        Mockito.when(consumers.putIfAbsent(anyLong(), Mockito.any())).thenReturn(existingConsumerFuture);
        // make consumerFuture delay finish
        Mockito.when(existingConsumerFuture.isDone()).thenReturn(true);
        // when sync get return, future will return success value.
        Mockito.when(existingConsumerFuture.get()).thenThrow(new NullPointerException());
        Mockito.when(existingConsumerFuture.get(anyLong(), Mockito.any())).
                thenThrow(new NullPointerException());
        Mockito.when(existingConsumerFuture.isCompletedExceptionally()).thenReturn(true);
        Mockito.when(existingConsumerFuture.getNow(Mockito.any())).thenThrow(new NullPointerException());
        try (MockedStatic<ConcurrentLongHashMap> theMock = Mockito.mockStatic(ConcurrentLongHashMap.class)) {
            // Inject consumers to ServerCnx
            theMock.when(ConcurrentLongHashMap::newBuilder).thenReturn(mapBuilder);
            // reset channels( serverChannel, clientChannel )
            resetChannel();
            setChannelConnected();
            // auth check disable
            svcConfig.setAuthenticationEnabled(false);
            svcConfig.setAuthorizationEnabled(false);
            // do subscribe
            ByteBuf clientCommand = Commands.newSubscribe(successTopicName, //
                    successSubName, 1 /* consumer id */, 1 /* request id */, SubType.Exclusive, 0,
                    "test" /* consumer name */, 0 /* avoid reseting cursor */);
            channel.writeInbound(clientCommand);
            Object responseObj = getResponse();
            Predicate<Object> responseAssert = obj -> {
                if (responseObj instanceof CommandError) {
                    CommandError commandError = (CommandError) responseObj;
                    return ServerError.ServiceNotReady != commandError.getError();
                }
                return false;
            };
            // assert error response
            assertTrue(responseAssert.test(responseAssert));
            // The delete event will only occur after the future is completed.
            // assert consumer-delete event will not occur.
            assertEquals(0L,
                    deleteTimesMark.getAllValues().stream().filter(f -> f == existingConsumerFuture).count());
            // Server will not close the connection
            assertTrue(channel.isOpen());
            channel.finish();
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testHandleAuthResponseWithoutClientVersion() throws Exception {
        resetChannel();
        // use a dummy authentication provider
        AuthenticationProvider authenticationProvider = new AuthenticationProvider() {
            @Override
            public void initialize(ServiceConfiguration config) throws IOException {

            }

            @Override
            public String authenticate(AuthenticationDataSource authData) throws AuthenticationException {
                return "role";
            }

            @Override
            public String getAuthMethodName() {
                return "dummy";
            }

            @Override
            public void close() throws IOException {

            }
        };
        AuthData clientData = AuthData.of(new byte[0]);
        AuthenticationState authenticationState =
                authenticationProvider.newAuthState(clientData, null, null);
        // inject the AuthenticationState instance so that auth response can be processed
        serverCnx.setAuthState(authenticationState);
        // send the auth response with no client version
        String clientVersion = null;
        ByteBuf authResponse =
                Commands.newAuthResponse("token", clientData, Commands.getCurrentProtocolVersion(), clientVersion);
        channel.writeInbound(authResponse);
        CommandConnected response = (CommandConnected) getResponse();
        assertNotNull(response);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleLookup() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleLookup(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandlePartitionMetadataRequest() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handlePartitionMetadataRequest(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleConsumerStats() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleConsumerStats(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleGetTopicsOfNamespace() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleGetTopicsOfNamespace(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleGetSchema() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleGetSchema(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleGetOrCreateSchema() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleGetOrCreateSchema(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleTcClientConnectRequest() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleTcClientConnectRequest(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleNewTxn() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleNewTxn(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleAddPartitionToTxn() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleAddPartitionToTxn(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleEndTxn() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleEndTxn(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleEndTxnOnPartition() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleEndTxnOnPartition(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleEndTxnOnSubscription() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleEndTxnOnSubscription(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleAddSubscriptionToTxn() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleAddSubscriptionToTxn(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleCommandWatchTopicList() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleCommandWatchTopicList(any());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void shouldFailHandleCommandWatchTopicListClose() throws Exception {
        ServerCnx serverCnx = mock(ServerCnx.class, CALLS_REAL_METHODS);
        Field stateUpdater = ServerCnx.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(serverCnx, ServerCnx.State.Failed);
        serverCnx.handleCommandWatchTopicListClose(any());
    }

    @Test(timeOut = 30000)
    public void handleConnectWithServiceNotReady() throws Exception {
        resetChannel();
        doReturn(false).when(pulsar).isRunning();
        assertTrue(channel.isActive());
        assertEquals(serverCnx.getState(), State.Start);

        // test server response to CONNECT
        ByteBuf clientCommand = Commands.newConnect("none", "", null);
        channel.writeInbound(clientCommand);

        assertEquals(serverCnx.getState(), State.Start);
        Object response = getResponse();
        assertTrue(response instanceof CommandError);
        CommandError error = (CommandError) response;
        assertEquals(error.getError(), ServerError.ServiceNotReady);
        channel.finish();
    }

    @Test(timeOut = 30000)
    public void handlePartitionMetadataRequestWithServiceNotReady() throws Exception {
        resetChannel();
        setChannelConnected();
        doReturn(false).when(pulsar).isRunning();
        assertTrue(channel.isActive());

        ByteBuf clientCommand = Commands.newPartitionMetadataRequest(successTopicName, 1, true);
        channel.writeInbound(clientCommand);
        Object response = getResponse();
        assertTrue(response instanceof CommandPartitionedTopicMetadataResponse);
        assertEquals(((CommandPartitionedTopicMetadataResponse) response).getError(), ServerError.ServiceNotReady);
        channel.finish();
    }

    @DataProvider
    public Object[][] partitionMetadataPolicyFailures() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "partitionMetadataPolicyFailures", timeOut = 30000)
    public void testPartitionMetadataPolicyFailure(boolean alreadyFailed) throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);

        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        TopicName topicName = TopicName.get(successTopicName);
        for (long requestId = 1; requestId <= 3; requestId++) {
            CompletableFuture<Boolean> policyFuture = new CompletableFuture<>();
            doReturn(policyFuture).when(brokerService).isAllowAutoTopicCreationAsync(topicName);
            MetadataStoreException failure = new MetadataStoreException("Namespace policy read failed");
            if (alreadyFailed) {
                policyFuture.completeExceptionally(failure);
            }

            channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, requestId, true));
            if (!alreadyFailed) {
                assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits - 1);
                assertThat(channel.outboundMessages()).isEmpty();
                policyFuture.completeExceptionally(failure);
            }

            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).as("Immediate and single error response").hasSize(1);
            CommandPartitionedTopicMetadataResponse response =
                    (CommandPartitionedTopicMetadataResponse) getResponse();
            assertThat(response.getRequestId()).isEqualTo(requestId);
            assertThat(response.getError()).isEqualTo(ServerError.MetadataError);
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
            assertThat(channel.outboundMessages()).isEmpty();
        }
        verify(namespaceService, never()).checkTopicExistsAsync(topicName);
        channel.finishAndReleaseAll();
    }

    @Test(timeOut = 30000)
    public void testPartitionMetadataWithoutAutoCreationSkipsCreationPolicy() throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);

        TopicName topicName = TopicName.get(successTopicName);
        // Consulting the auto-creation policy would fail the request with a MetadataError.
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("Namespace policy read failed")))
                .when(brokerService).isAllowAutoTopicCreationAsync(topicName);
        TopicExistsInfo topicExistsInfo = mock(TopicExistsInfo.class);
        when(topicExistsInfo.isExists()).thenReturn(true);
        when(topicExistsInfo.getTopicType()).thenReturn(TopicType.PARTITIONED);
        when(topicExistsInfo.getPartitions()).thenReturn(3);
        doReturn(CompletableFuture.completedFuture(topicExistsInfo)).when(namespaceService)
                .checkTopicExistsAsync(topicName);

        channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, false));
        channel.runPendingTasks();
        CommandPartitionedTopicMetadataResponse response = (CommandPartitionedTopicMetadataResponse) getResponse();
        assertThat(response.hasError()).as("error of a lookup that does not ask for auto-creation").isFalse();
        assertThat(response.getPartitions()).isEqualTo(3);
        channel.finishAndReleaseAll();
    }

    @Test(timeOut = 30000)
    public void testPartitionMetadataResponseCleanupFailure() throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);

        TopicName topicName = TopicName.get(successTopicName);
        doReturn(CompletableFuture.completedFuture(false)).when(brokerService)
                .isAllowAutoTopicCreationAsync(topicName);
        TopicExistsInfo topicExistsInfo = mock(TopicExistsInfo.class);
        when(topicExistsInfo.isExists()).thenReturn(true);
        when(topicExistsInfo.getTopicType()).thenReturn(TopicType.PARTITIONED);
        when(topicExistsInfo.getPartitions()).thenReturn(3);
        IllegalStateException cleanupFailure = new IllegalStateException("Recycle failed");
        Mockito.doThrow(cleanupFailure).when(topicExistsInfo).recycle();
        doReturn(CompletableFuture.completedFuture(topicExistsInfo)).when(namespaceService)
                .checkTopicExistsAsync(topicName);

        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        try (TestLogAppender appender = TestLogAppender.create(ServerCnx.class)) {
            channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, false));
            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).as("Cleanup must not send a second response").hasSize(1);
            CommandPartitionedTopicMetadataResponse response =
                    (CommandPartitionedTopicMetadataResponse) getResponse();
            assertThat(response.hasError()).isFalse();
            assertThat(response.getPartitions()).isEqualTo(3);
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
            verify(topicExistsInfo).recycle();
            assertThat(channel.outboundMessages()).isEmpty();
            assertThat(appender.getEvents())
                    .filteredOn(event -> event.getThrown() == cleanupFailure)
                    .as("Unexpected cleanup failures must remain visible")
                    .hasSize(1);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @DataProvider
    public Object[][] partitionMetadataAuthorizationResults() {
        return new Object[][]{
                {CompletableFuture.completedFuture(false), ServerError.AuthorizationError},
                {CompletableFuture.failedFuture(new IllegalStateException("Authorization failed")),
                        ServerError.AuthorizationError},
                {CompletableFuture.failedFuture(new RestException(Response.Status.NOT_FOUND, "Namespace not found")),
                        ServerError.TopicNotFound}
        };
    }

    @Test(dataProvider = "partitionMetadataAuthorizationResults", timeOut = 30000)
    public void testPartitionMetadataAuthorizationResult(CompletableFuture<Boolean> authorizationFuture,
                                                         ServerError expectedError) throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        doReturn(authorizationFuture).when(authorizationService)
                .allowTopicOperationAsync(any(), any(), any(), any(), any(), any());

        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, true));
        channel.runPendingTasks();
        assertThat(channel.outboundMessages()).hasSize(1);
        CommandPartitionedTopicMetadataResponse response =
                (CommandPartitionedTopicMetadataResponse) getResponse();
        assertThat(response.getError()).isEqualTo(expectedError);
        assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
        verify(authorizationService).allowTopicOperationAsync(any(), any(), any(), any(), any(), any());
        verify(namespaceService, never()).checkTopicExistsAsync(any());
        assertThat(channel.outboundMessages()).isEmpty();
        channel.finishAndReleaseAll();
    }

    @DataProvider
    public Object[][] partitionMetadataExistingTopics() {
        return new Object[][]{{true, 3}, {true, 0}, {false, 0}};
    }

    @Test(dataProvider = "partitionMetadataExistingTopics", timeOut = 30000)
    public void testPartitionMetadataExistingTopicResult(boolean exists, int partitions) throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);

        TopicName topicName = TopicName.get(successTopicName);
        // The client disables creation even though the broker allows it.
        doReturn(CompletableFuture.completedFuture(true)).when(brokerService)
                .isAllowAutoTopicCreationAsync(topicName);
        CompletableFuture<TopicExistsInfo> lookupFuture = new CompletableFuture<>();
        doReturn(lookupFuture).when(namespaceService).checkTopicExistsAsync(topicName);
        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        try {
            channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, false));
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits - 1);
            assertThat(channel.outboundMessages()).isEmpty();

            TopicExistsInfo info = mock(TopicExistsInfo.class);
            when(info.isExists()).thenReturn(exists);
            when(info.getTopicType()).thenReturn(partitions > 0 ? TopicType.PARTITIONED : TopicType.NON_PARTITIONED);
            when(info.getPartitions()).thenReturn(partitions);
            lookupFuture.complete(info);
            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).hasSize(1);
            CommandPartitionedTopicMetadataResponse response =
                    (CommandPartitionedTopicMetadataResponse) getResponse();
            assertThat(response.getRequestId()).isEqualTo(1);
            assertThat(response.hasError()).isEqualTo(!exists);
            if (exists) {
                assertThat(response.getPartitions()).isEqualTo(partitions);
            } else {
                assertThat(response.getError()).isEqualTo(ServerError.TopicNotFound);
            }
            verify(info).recycle();
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
            assertThat(channel.outboundMessages()).isEmpty();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @DataProvider
    public Object[][] partitionMetadataCreationPolicies() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "partitionMetadataCreationPolicies", timeOut = 30000)
    public void testPartitionMetadataDelayedStages(boolean brokerAllowAutoCreate) throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);
        svcConfig.setAuthorizationEnabled(true);
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        CompletableFuture<Boolean> authorizationFuture = new CompletableFuture<>();
        doReturn(authorizationFuture).when(authorizationService)
                .allowTopicOperationAsync(any(), any(), any(), any(), any(), any());
        doReturn(CompletableFuture.completedFuture(true)).when(authorizationService)
                .allowTopicAutoCreationAsync(any(), any(), any(), any(), any());

        TopicName topicName = TopicName.get(successTopicName);
        Policies policies = new Policies();
        policies.replication_clusters.add(svcConfig.getClusterName());
        pulsarTestContext.getPulsarResources().getNamespaceResources()
                .createPolicies(topicName.getNamespaceObject(), policies);
        CompletableFuture<Boolean> policyFuture = new CompletableFuture<>();
        AtomicInteger policyReads = new AtomicInteger();
        doAnswer(invocation -> {
            policyReads.incrementAndGet();
            return policyFuture;
        }).when(brokerService).isAllowAutoTopicCreationAsync(topicName);
        CompletableFuture<Void> lookupStarted = new CompletableFuture<>();
        CompletableFuture<TopicExistsInfo> existingTopicFuture = new CompletableFuture<>();
        CompletableFuture<PartitionedTopicMetadata> metadataFuture = new CompletableFuture<>();
        doAnswer(invocation -> {
            lookupStarted.complete(null);
            return existingTopicFuture;
        }).when(namespaceService).checkTopicExistsAsync(topicName);
        doAnswer(invocation -> {
            lookupStarted.complete(null);
            return metadataFuture;
        }).when(brokerService).fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(eq(topicName), any());

        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        try {
            channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, true));
            assertThat(policyReads.get()).as("Policy lookup must wait for authorization").isZero();
            assertThat(lookupStarted.isDone()).isFalse();
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits - 1);
            assertThat(channel.outboundMessages()).isEmpty();

            authorizationFuture.complete(true);
            assertThat(policyReads.get()).isEqualTo(1);
            assertThat(lookupStarted.isDone()).as("Metadata lookup must wait for the policy").isFalse();
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits - 1);
            assertThat(channel.outboundMessages()).isEmpty();

            policyFuture.complete(brokerAllowAutoCreate);
            lookupStarted.get(10, TimeUnit.SECONDS);
            assertThat(lookupSemaphore.availablePermits()).as("Lookup still owns the permit")
                    .isEqualTo(initialPermits - 1);
            assertThat(channel.outboundMessages()).isEmpty();
            if (brokerAllowAutoCreate) {
                verify(namespaceService, never()).checkTopicExistsAsync(topicName);
                metadataFuture.complete(new PartitionedTopicMetadata(3));
            } else {
                verify(namespaceService).checkTopicExistsAsync(topicName);
                existingTopicFuture.complete(TopicExistsInfo.newPartitionedTopicExists(3));
            }

            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).hasSize(1);
            CommandPartitionedTopicMetadataResponse response =
                    (CommandPartitionedTopicMetadataResponse) getResponse();
            assertThat(response.getRequestId()).isEqualTo(1);
            assertThat(response.hasError()).isFalse();
            assertThat(response.getPartitions()).isEqualTo(3);
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
            assertThat(channel.outboundMessages()).isEmpty();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @DataProvider
    public Object[][] partitionMetadataLookupFailures() {
        Object[][] failures = {
                {new RestException(Response.Status.NOT_FOUND, "Not found"), ServerError.TopicNotFound},
                {new RestException(Response.Status.BAD_REQUEST, "Invalid metadata"), ServerError.MetadataError},
                {new RestException(Response.Status.INTERNAL_SERVER_ERROR, "Unavailable"), ServerError.ServiceNotReady},
                {new MetadataStoreException("Metadata read failed"), ServerError.MetadataError},
                {new PulsarClientException.AuthorizationException("Denied"), ServerError.AuthorizationError},
                {new IllegalStateException("Lookup failed"), ServerError.ServiceNotReady}
        };
        List<Object[]> cases = new ArrayList<>();
        for (Object[] failure : failures) {
            // The same cause maps differently in the existing-topic and auto-creation paths.
            cases.add(new Object[]{false, new CompletionException((Throwable) failure[0]), ServerError.MetadataError});
            cases.add(new Object[]{true, new CompletionException((Throwable) failure[0]), failure[1]});
        }
        return cases.toArray(new Object[0][]);
    }

    @Test(dataProvider = "partitionMetadataLookupFailures", timeOut = 30000)
    public void testPartitionMetadataLookupFailure(boolean brokerAllowAutoCreate, Throwable failure,
                                                   ServerError expectedError) throws Exception {
        resetChannel();
        channel.writeInbound(Commands.newConnect("none", "", null));
        assertThat(getResponse()).isInstanceOf(CommandConnected.class);

        TopicName topicName = TopicName.get(successTopicName);
        doReturn(CompletableFuture.completedFuture(brokerAllowAutoCreate)).when(brokerService)
                .isAllowAutoTopicCreationAsync(topicName);
        CompletableFuture<TopicExistsInfo> existingTopicFuture = new CompletableFuture<>();
        CompletableFuture<PartitionedTopicMetadata> metadataFuture = new CompletableFuture<>();
        CompletableFuture<Void> lookupStarted = new CompletableFuture<>();
        if (brokerAllowAutoCreate) {
            Policies policies = new Policies();
            policies.replication_clusters.add(svcConfig.getClusterName());
            pulsarTestContext.getPulsarResources().getNamespaceResources()
                    .createPolicies(topicName.getNamespaceObject(), policies);
            doAnswer(invocation -> {
                lookupStarted.complete(null);
                return metadataFuture;
            }).when(brokerService).fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(eq(topicName), any());
        } else {
            doReturn(existingTopicFuture).when(namespaceService).checkTopicExistsAsync(topicName);
        }

        var lookupSemaphore = brokerService.getLookupRequestSemaphore();
        int initialPermits = lookupSemaphore.availablePermits();
        try {
            // Broker policy chooses the branch while the client allows creation.
            channel.writeInbound(Commands.newPartitionMetadataRequest(successTopicName, 1, true));
            if (brokerAllowAutoCreate) {
                lookupStarted.get(10, TimeUnit.SECONDS);
                verify(namespaceService, never()).checkTopicExistsAsync(topicName);
            } else {
                verify(namespaceService).checkTopicExistsAsync(topicName);
            }
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits - 1);
            assertThat(channel.outboundMessages()).isEmpty();
            if (brokerAllowAutoCreate) {
                metadataFuture.completeExceptionally(failure);
            } else {
                existingTopicFuture.completeExceptionally(failure);
            }
            channel.runPendingTasks();
            assertThat(channel.outboundMessages()).hasSize(1);
            CommandPartitionedTopicMetadataResponse response =
                    (CommandPartitionedTopicMetadataResponse) getResponse();
            assertThat(response.getRequestId()).isEqualTo(1);
            assertThat(response.getError()).isEqualTo(expectedError);
            assertThat(lookupSemaphore.availablePermits()).isEqualTo(initialPermits);
            assertThat(channel.outboundMessages()).isEmpty();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test(timeOut = 30000)
    public void sendAddPartitionToTxnResponse() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.addProducedPartitionToTxn(any(TxnID.class), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newAddPartitionToTxn(89L, 1L, 12L,
                List.of("tenant/ns/topic1"));
        channel.writeInbound(clientCommand);
        CommandAddPartitionToTxnResponse response = (CommandAddPartitionToTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertFalse(response.hasError());
        assertFalse(response.hasMessage());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendAddPartitionToTxnResponseFailed() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.addProducedPartitionToTxn(any(TxnID.class), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("server error")));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.newAddPartitionToTxn(89L, 1L, 12L,
                List.of("tenant/ns/topic1"));
        channel.writeInbound(clientCommand);
        CommandAddPartitionToTxnResponse response = (CommandAddPartitionToTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertEquals(response.getError().getValue(), 0);
        assertEquals(response.getMessage(), "server error");

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendAddPartitionToTxnResponseFailedAuth() throws Exception {
        AuthenticationService authenticationService = mock(AuthenticationService.class);
        AuthenticationProvider authenticationProvider = new MockAuthenticationProvider();
        String authMethodName = authenticationProvider.getAuthMethodName();
        when(brokerService.getAuthenticationService()).thenReturn(authenticationService);
        when(authenticationService.getAuthenticationProvider(authMethodName)).thenReturn(authenticationProvider);
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setProxyRoles(Set.of("pass.fail"));

        svcConfig.setAuthorizationProvider(MockAuthorizationProvider.class.getName());
        AuthorizationService authorizationService =
                ownMock(spyWithClassAndConstructorArgsRecordingInvocations(AuthorizationService.class, svcConfig,
                        pulsarTestContext.getPulsarResources()));
        when(brokerService.getAuthorizationService()).thenReturn(authorizationService);
        svcConfig.setAuthorizationEnabled(true);

        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(false));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();

        ByteBuf connect = Commands.newConnect(authMethodName, "pass.fail", "test", "localhost",
                "pass.pass", "pass.pass", authMethodName);
        channel.writeInbound(connect);
        Object connectResponse = getResponse();
        assertTrue(connectResponse instanceof CommandConnected);

        ByteBuf clientCommand = Commands.newAddPartitionToTxn(89L, 1L, 12L,
                List.of("tenant/ns/topic1"));
        channel.writeInbound(clientCommand);
        CommandAddPartitionToTxnResponse response = (CommandAddPartitionToTxnResponse) getResponse();

        assertEquals(response.getError(), ServerError.TransactionNotFound);
        verify(txnStore, never()).addProducedPartitionToTxn(any(TxnID.class), any());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendAddSubscriptionToTxnResponse() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.addAckedPartitionToTxn(any(TxnID.class), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        final Subscription sub = new Subscription();
        sub.setTopic("topic1");
        sub.setSubscription("sub1");
        ByteBuf clientCommand = Commands.newAddSubscriptionToTxn(89L, 1L, 12L,
                List.of(sub));
        channel.writeInbound(clientCommand);
        CommandAddSubscriptionToTxnResponse response = (CommandAddSubscriptionToTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertFalse(response.hasError());
        assertFalse(response.hasMessage());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendAddSubscriptionToTxnResponseFailed() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.addAckedPartitionToTxn(any(TxnID.class), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("server error")));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        final Subscription sub = new Subscription();
        sub.setTopic("topic1");
        sub.setSubscription("sub1");
        ByteBuf clientCommand = Commands.newAddSubscriptionToTxn(89L, 1L, 12L,
                List.of(sub));
        channel.writeInbound(clientCommand);
        CommandAddSubscriptionToTxnResponse response = (CommandAddSubscriptionToTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertEquals(response.getError().getValue(), 0);
        assertEquals(response.getMessage(), "server error");

        channel.finish();
    }

    private AuthorizationService mockTopicAuthorization(boolean allowed) {
        AuthorizationService authorizationService = mock(AuthorizationService.class);
        doReturn(CompletableFuture.completedFuture(allowed)).when(authorizationService)
                .allowTopicOperationAsync(Mockito.any(),
                        Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        doReturn(authorizationService).when(brokerService).getAuthorizationService();
        svcConfig.setAuthenticationEnabled(true);
        svcConfig.setAuthorizationEnabled(true);
        return authorizationService;
    }

    private AtomicInteger countSchemaReads() {
        AtomicInteger schemaReads = new AtomicInteger();
        SchemaRegistryService schemaRegistryService = pulsar.getSchemaRegistryService();
        doAnswer(invocation -> {
            schemaReads.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }).when(schemaRegistryService).getSchema(any(), any());
        return schemaReads;
    }

    @Test(timeOut = 30000)
    public void testGetSchemaRequiresLookupPermission() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(false);
        AtomicInteger schemaReads = countSchemaReads();
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newGetSchema(1L, successTopicName, Optional.empty()));
        CommandGetSchemaResponse response = (CommandGetSchemaResponse) getResponse();

        assertEquals(response.getErrorCode(), ServerError.AuthorizationError);
        verify(authorizationService, times(1)).allowTopicOperationAsync(eq(TopicName.get(successTopicName)),
                eq(TopicOperation.LOOKUP), any(), any(), any(), any());
        assertEquals(schemaReads.get(), 0);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testGetSchemaWithLookupPermission() throws Exception {
        mockTopicAuthorization(true);
        AtomicInteger schemaReads = countSchemaReads();
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newGetSchema(1L, successTopicName, Optional.empty()));
        CommandGetSchemaResponse response = (CommandGetSchemaResponse) getResponse();

        // The registry holds no schema, so an authorized request reaches it and gets TopicNotFound.
        assertEquals(response.getErrorCode(), ServerError.TopicNotFound);
        assertEquals(schemaReads.get(), 1);

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testGetOrCreateSchemaRequiresProducePermission() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(false);
        AtomicBoolean topicLookedUp = new AtomicBoolean();
        doAnswer(invocation -> {
            topicLookedUp.set(true);
            return CompletableFuture.completedFuture(Optional.empty());
        }).when(brokerService).getTopicIfExists(any(String.class));
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newGetOrCreateSchema(1L, successTopicName, "prod",
                Schema.STRING.getSchemaInfo()));
        CommandGetOrCreateSchemaResponse response = (CommandGetOrCreateSchemaResponse) getResponse();

        assertEquals(response.getErrorCode(), ServerError.AuthorizationError);
        verify(authorizationService, times(1)).allowTopicOperationAsync(eq(TopicName.get(successTopicName)),
                eq(TopicOperation.PRODUCE), any(), any(), any(), any());
        assertFalse(topicLookedUp.get());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testGetOrCreateSchemaWithProducePermission() throws Exception {
        mockTopicAuthorization(true);
        AtomicBoolean topicLookedUp = new AtomicBoolean();
        doAnswer(invocation -> {
            topicLookedUp.set(true);
            return CompletableFuture.completedFuture(Optional.empty());
        }).when(brokerService).getTopicIfExists(any(String.class));
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newGetOrCreateSchema(1L, successTopicName, "prod",
                Schema.STRING.getSchemaInfo()));
        CommandGetOrCreateSchemaResponse response = (CommandGetOrCreateSchemaResponse) getResponse();

        // No topic is loaded, so an authorized request reaches the topic lookup and gets TopicNotFound.
        assertEquals(response.getErrorCode(), ServerError.TopicNotFound);
        assertTrue(topicLookedUp.get());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testGetOrCreateSchemaKeepsProducerNameWhileAuthorizing() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(true);
        CompletableFuture<Boolean> authorization = new CompletableFuture<>();
        doReturn(authorization).when(authorizationService).allowTopicOperationAsync(
                eq(TopicName.get(successTopicName)), any(), any(), any(), any(), any());
        Topic topic = mock(Topic.class);
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicIfExists(successTopicName);
        when(topic.addSchema(any(), anyBoolean())).thenReturn(CompletableFuture.completedFuture(SchemaVersion.Empty));
        resetChannel();
        setChannelConnected();

        String replicatorProducerName = svcConfig.getReplicatorPrefix() + ".remote-cluster";
        channel.writeInbound(Commands.newGetOrCreateSchema(1L, successTopicName, replicatorProducerName,
                Schema.STRING.getSchemaInfo()));
        // The next command is decoded into the same command object before the first request is authorized.
        channel.writeInbound(Commands.newGetOrCreateSchema(2L, "persistent://prop/use/ns-abc/other",
                "ordinary-producer", Schema.STRING.getSchemaInfo()));
        authorization.complete(true);

        CommandGetOrCreateSchemaResponse response = null;
        for (int i = 0; i < 2 && (response == null || response.getRequestId() != 1L); i++) {
            response = (CommandGetOrCreateSchemaResponse) getResponse();
        }
        assertEquals(response.getRequestId(), 1L);
        assertFalse(response.hasErrorCode());
        verify(topic).addSchema(any(SchemaData.class), eq(true));

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAddPartitionToTxnRefusedWhenOnePartitionIsDenied() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(true);
        doReturn(CompletableFuture.completedFuture(false)).when(authorizationService)
                .allowTopicOperationAsync(eq(TopicName.get("tenant/ns/denied")),
                        Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newAddPartitionToTxn(89L, 1L, 12L,
                List.of("tenant/ns/allowed", "tenant/ns/denied")));
        CommandAddPartitionToTxnResponse response = (CommandAddPartitionToTxnResponse) getResponse();

        assertEquals(response.getError(), ServerError.AuthorizationError);
        verify(txnStore, never()).addProducedPartitionToTxn(any(TxnID.class), any());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAddPartitionToTxnRequiresProducePermission() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(false);
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();

        channel.writeInbound(Commands.newAddPartitionToTxn(89L, 1L, 12L, List.of("tenant/ns/topic1")));
        CommandAddPartitionToTxnResponse response = (CommandAddPartitionToTxnResponse) getResponse();

        assertEquals(response.getError(), ServerError.AuthorizationError);
        verify(authorizationService, times(1)).allowTopicOperationAsync(eq(TopicName.get("tenant/ns/topic1")),
                eq(TopicOperation.PRODUCE), any(), any(), any(), any());
        verify(txnStore, never()).addProducedPartitionToTxn(any(TxnID.class), any());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void testAddSubscriptionToTxnRequiresConsumePermission() throws Exception {
        AuthorizationService authorizationService = mockTopicAuthorization(false);
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        final Subscription sub = new Subscription();
        sub.setTopic("topic1");
        sub.setSubscription("sub1");

        channel.writeInbound(Commands.newAddSubscriptionToTxn(89L, 1L, 12L, List.of(sub)));
        CommandAddSubscriptionToTxnResponse response = (CommandAddSubscriptionToTxnResponse) getResponse();

        assertEquals(response.getError(), ServerError.AuthorizationError);
        verify(authorizationService, times(1)).allowTopicOperationAsync(eq(TopicName.get("topic1")),
                eq(TopicOperation.CONSUME), any(), any(), any(), argThat(arg ->
                        arg instanceof AuthenticationDataSubscription
                                && "sub1".equals(((AuthenticationDataSubscription) arg).getSubscription())));
        verify(txnStore, never()).addAckedPartitionToTxn(any(TxnID.class), any());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnResponse() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.serializeWithSize(Commands.newEndTxn(89L, 1L, 12L,
                TxnAction.COMMIT));
        channel.writeInbound(clientCommand);
        CommandEndTxnResponse response = (CommandEndTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertFalse(response.hasError());
        assertFalse(response.hasMessage());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnResponseFailed() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("server error")));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);
        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        ByteBuf clientCommand = Commands.serializeWithSize(Commands.newEndTxn(89L, 1L, 12L,
                TxnAction.COMMIT));
        channel.writeInbound(clientCommand);
        CommandEndTxnResponse response = (CommandEndTxnResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertEquals(response.getError().getValue(), 0);
        assertEquals(response.getMessage(), "server error");

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnOnPartitionResponse() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);

        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        Topic topic = mock(Topic.class);
        doReturn(CompletableFuture.completedFuture(null)).when(topic).endTxn(any(TxnID.class), anyInt(), anyLong());
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicIfExists(any(String.class));
        ByteBuf clientCommand = Commands.newEndTxnOnPartition(89L, 1L, 12L,
                successTopicName, TxnAction.COMMIT, 1L);
        channel.writeInbound(clientCommand);
        CommandEndTxnOnPartitionResponse response = (CommandEndTxnOnPartitionResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertFalse(response.hasError());
        assertFalse(response.hasMessage());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnOnPartitionResponseFailed() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);

        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        Topic topic = mock(Topic.class);
        doReturn(CompletableFuture.failedFuture(new RuntimeException("server error"))).when(topic)
                .endTxn(any(TxnID.class), anyInt(), anyLong());
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicIfExists(any(String.class));
        ByteBuf clientCommand = Commands.newEndTxnOnPartition(89L, 1L, 12L,
                successTopicName, TxnAction.COMMIT, 1L);
        channel.writeInbound(clientCommand);
        CommandEndTxnOnPartitionResponse response = (CommandEndTxnOnPartitionResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertEquals(response.getError().getValue(), 0);
        assertEquals(response.getMessage(), "server error");

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnOnSubscription() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);

        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        Topic topic = mock(Topic.class);
        final org.apache.pulsar.broker.service.Subscription sub =
                mock(org.apache.pulsar.broker.service.Subscription.class);
        doReturn(sub).when(topic).getSubscription(any());
        doReturn(CompletableFuture.completedFuture(null))
                .when(sub).endTxn(anyLong(), anyLong(), anyInt(), anyLong());
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicIfExists(any(String.class));

        ByteBuf clientCommand = Commands.newEndTxnOnSubscription(89L, 1L, 12L,
                successTopicName, successSubName, TxnAction.COMMIT, 1L);
        channel.writeInbound(clientCommand);
        CommandEndTxnOnSubscriptionResponse response = (CommandEndTxnOnSubscriptionResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertFalse(response.hasError());
        assertFalse(response.hasMessage());

        channel.finish();
    }

    @Test(timeOut = 30000)
    public void sendEndTxnOnSubscriptionFailed() throws Exception {
        final TransactionMetadataStoreService txnStore = mock(TransactionMetadataStoreService.class);
        when(txnStore.getTxnMeta(any())).thenReturn(CompletableFuture.completedFuture(mock(TxnMeta.class)));
        when(txnStore.verifyTxnOwnership(any(), any())).thenReturn(CompletableFuture.completedFuture(true));
        when(txnStore.endTransaction(any(TxnID.class), anyInt(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pulsar.getTransactionMetadataStoreService()).thenReturn(txnStore);

        svcConfig.setTransactionCoordinatorEnabled(true);
        resetChannel();
        setChannelConnected();
        Topic topic = mock(Topic.class);

        final org.apache.pulsar.broker.service.Subscription sub =
                mock(org.apache.pulsar.broker.service.Subscription.class);
        doReturn(sub).when(topic).getSubscription(any());
        doReturn(CompletableFuture.failedFuture(new RuntimeException("server error")))
                .when(sub).endTxn(anyLong(), anyLong(), anyInt(), anyLong());
        doReturn(CompletableFuture.completedFuture(Optional.of(topic))).when(brokerService)
                .getTopicIfExists(any(String.class));

        ByteBuf clientCommand = Commands.newEndTxnOnSubscription(89L, 1L, 12L,
                successTopicName, successSubName, TxnAction.COMMIT, 1L);
        channel.writeInbound(clientCommand);
        CommandEndTxnOnSubscriptionResponse response = (CommandEndTxnOnSubscriptionResponse) getResponse();

        assertEquals(response.getRequestId(), 89L);
        assertEquals(response.getTxnidLeastBits(), 1L);
        assertEquals(response.getTxnidMostBits(), 12L);
        assertEquals(response.getError().getValue(), 0);
        assertEquals(response.getMessage(), "Handle end txn on subscription failed: server error");

        channel.finish();
    }


    @Test(timeOut = 30000)
    public void testGetTopicsOfNamespaceLargerThanHeapMemoryLimit() throws Exception {
        long topicListSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
        // both the initial size estimate and the topic list are larger than the heap memory limit
        AsyncDualMemoryLimiterImpl limiter =
                new AsyncDualMemoryLimiterImpl(topicListSize - 1, 10, 1000, 1_000_000, 10, 1000);
        try {
            doReturn(limiter).when(brokerService).getMaxTopicListInFlightLimiter();
            doReturn(new TopicListSizeResultCache()).when(brokerService).getTopicListSizeResultCache();
            resetChannel();
            setChannelConnected();
            var lookupSemaphore = brokerService.getLookupRequestSemaphore();
            int initialPermits = lookupSemaphore.availablePermits();
            for (long requestId = 1; requestId <= 3; requestId++) {
                channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                        "use/ns-abc", requestId, CommandGetTopicsOfNamespace.Mode.ALL, null, null, null));
                // the request is rejected instead of being left without a response. The topic list hasn't been
                // measured, so the error is retriable.
                CommandError error = (CommandError) getResponse();
                assertEquals(error.getRequestId(), requestId);
                assertEquals(error.getError(), ServerError.TooManyRequests);
                // the lookup permit is released
                assertEquals(lookupSemaphore.availablePermits(), initialPermits);
            }
        } finally {
            channel.finish();
            limiter.close();
        }
    }

    @Test(timeOut = 30000)
    public void testGetTopicsOfNamespaceWithNewPropertiesAndOversizedEstimateIsRetriable() throws Exception {
        long topicListSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
        AsyncDualMemoryLimiterImpl limiter =
                new AsyncDualMemoryLimiterImpl(topicListSize - 1, 10, 1000, 1_000_000, 10, 1000);
        try {
            doReturn(limiter).when(brokerService).getMaxTopicListInFlightLimiter();
            // the limiter is never idle, so an oversized estimate isn't measured again within the test
            doReturn(new TopicListSizeResultCache(topicListSize - 1, () -> false))
                    .when(brokerService).getTopicListSizeResultCache();
            resetChannel();
            setChannelConnected();
            clearInvocations(namespaceService);
            // the listing without properties is measured to be larger than the limit
            channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                    "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, null, null, null));
            CommandError error = (CommandError) getResponse();
            assertEquals(error.getRequestId(), 1);
            assertEquals(error.getError(), ServerError.NotAllowedError);

            // a listing with new properties starts from that estimate, but its own topic list hasn't been measured,
            // so it gets a retriable error
            channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                    "use/ns-abc", 2, CommandGetTopicsOfNamespace.Mode.ALL, null, null, Map.of("label", "x")));
            error = (CommandError) getResponse();
            assertEquals(error.getRequestId(), 2);
            assertEquals(error.getError(), ServerError.TooManyRequests);
            verify(namespaceService, times(1)).getListOfUserTopicsByProperties(any(), any(), any());
        } finally {
            channel.finish();
            limiter.close();
        }
    }

    @Test(timeOut = 30000)
    public void testGetTopicsOfNamespacePermitTimeoutIsRetriable() throws Exception {
        long heapMemoryLimit = 1_000_000;
        // the heap memory limit fits the topic list, but all of it is held by another request
        AsyncDualMemoryLimiterImpl limiter =
                new AsyncDualMemoryLimiterImpl(heapMemoryLimit, 10, 100, 1_000_000, 10, 1000);
        AsyncDualMemoryLimiter.AsyncDualMemoryLimiterPermit heldPermit = limiter.acquire(heapMemoryLimit,
                AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY, () -> false).get(10, TimeUnit.SECONDS);
        try {
            doReturn(limiter).when(brokerService).getMaxTopicListInFlightLimiter();
            doReturn(new TopicListSizeResultCache()).when(brokerService).getTopicListSizeResultCache();
            resetChannel();
            setChannelConnected();
            channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                    "use/ns-abc", 1, CommandGetTopicsOfNamespace.Mode.ALL, null, null, null));
            // a permit timeout gets an error that the client retries, unlike a topic list larger than the limit
            CommandError error = (CommandError) getResponse();
            assertEquals(error.getRequestId(), 1);
            assertEquals(error.getError(), ServerError.TooManyRequests);
        } finally {
            limiter.release(heldPermit);
            channel.finish();
            limiter.close();
        }
    }

    @Test(timeOut = 30000)
    public void testGetTopicsOfNamespaceLargerThanHeapMemoryLimitFailsFastAfterMeasuring() throws Exception {
        long topicListSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
        AsyncDualMemoryLimiterImpl limiter =
                new AsyncDualMemoryLimiterImpl(topicListSize - 1, 10, 1000, 1_000_000, 10, 1000);
        try {
            doReturn(limiter).when(brokerService).getMaxTopicListInFlightLimiter();
            // like the broker's cache: the initial estimate fits within the limit, so the first request lists the
            // topics and is rejected when the permits are updated to the size of the topic list
            doReturn(new TopicListSizeResultCache(topicListSize - 1, () -> true))
                    .when(brokerService).getTopicListSizeResultCache();
            resetChannel();
            setChannelConnected();
            clearInvocations(namespaceService);
            var lookupSemaphore = brokerService.getLookupRequestSemaphore();
            int initialPermits = lookupSemaphore.availablePermits();
            for (long requestId = 1; requestId <= 3; requestId++) {
                channel.writeInbound(Commands.newGetTopicsOfNamespaceRequest(
                        "use/ns-abc", requestId, CommandGetTopicsOfNamespace.Mode.ALL, null, null, null));
                CommandError error = (CommandError) getResponse();
                assertEquals(error.getRequestId(), requestId);
                assertEquals(error.getError(), ServerError.NotAllowedError);
                assertEquals(lookupSemaphore.availablePermits(), initialPermits);
            }
            // only the first request listed the topics, the later requests failed without listing them
            verify(namespaceService, times(1)).getListOfUserTopicsByProperties(any(), any(), any());
            assertEquals(limiter.getLimiter(AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY).getAcquiredPermits(), 0);
        } finally {
            channel.finish();
            limiter.close();
        }
    }
}
