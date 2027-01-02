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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.OwnedBundle;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.testinterceptor.BrokerTestInterceptor;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.mockito.invocation.InvocationOnMock;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Deterministic ordering tests for the topic cache shared by loads, deletion and bundle unload. */
@CustomLog
@Test(groups = "broker", timeOut = 30000)
public class BrokerServiceTopicDeletionTest {
    private PulsarTestContext context;
    private BrokerService broker;
    private AtomicInteger metadataDeletes;
    private AtomicReference<CompletableFuture<Void>> metadataDeletion;

    @BeforeMethod
    public void setup() throws Exception {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setBrokerShutdownTimeoutMs(0L);
        config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0));
        config.setTopicLevelPoliciesEnabled(false);
        config.setSystemTopicEnabled(false);
        context = PulsarTestContext.builderForNonStartableContext().config(config).spyByDefault().build();
        broker = context.getBrokerService();
        metadataDeletes = new AtomicInteger();
        metadataDeletion = new AtomicReference<>(CompletableFuture.completedFuture(null));

        TopicPoliciesService policies = mock(TopicPoliciesService.class);
        doReturn(policies).when(context.getPulsarService()).getTopicPoliciesService();
        when(policies.deleteTopicPoliciesAsync(any())).thenReturn(CompletableFuture.completedFuture(null));
        doAnswer(invocation -> {
            invocation.<CompletableFuture<Void>>getArgument(1).complete(null);
            return null;
        }).when(broker).deleteTopicAuthenticationWithRetry(anyString(), any(), anyInt());
        doReturn(CompletableFuture.completedFuture(null)).when(broker).deleteSchema(any());
        doReturn(CompletableFuture.completedFuture(new ManagedLedgerConfig()))
                .when(broker).getManagedLedgerConfig(any());
        ManagedLedgerFactory factory = context.getDefaultManagedLedgerFactory();
        doReturn(factory).when(broker).getManagedLedgerFactoryForTopic(any(), any());
        doAnswer(invocation -> {
            metadataDeletes.incrementAndGet();
            DeleteLedgerCallback callback = invocation.getArgument(2);
            Object callbackContext = invocation.getArgument(3);
            metadataDeletion.get().whenComplete((ignored, error) -> {
                if (error == null) {
                    callback.deleteLedgerComplete(callbackContext);
                } else {
                    callback.deleteLedgerFailed(new ManagedLedgerException(error), callbackContext);
                }
            });
            return null;
        }).when(factory).asyncDelete(anyString(), any(), any(), any());
        // The context is not started and owns no bundle. These tests are about the order of loads, deletes and
        // unloads in the topic cache of the broker that owns the bundle.
        NamespaceService namespaceService = context.getPulsarService().getNamespaceService();
        doReturn(CompletableFuture.completedFuture(true)).when(namespaceService).checkTopicOwnership(any());
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (context != null) {
            // These tests publish controlled futures and mocked Topic instances, not live topics.
            broker.getTopics().clear();
            context.close();
        }
    }

    @DataProvider
    public Object[][] forceDelete() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "forceDelete")
    public void testDeleteWaitsForPendingLoad(boolean forceDelete) throws Exception {
        String name = "persistent://public/default/delete-while-loading";
        CompletableFuture<Optional<Topic>> loading = new CompletableFuture<>();
        broker.getTopics().put(name, loading);
        Topic loaded = mock(Topic.class);
        CompletableFuture<Void> topicDeletion = new CompletableFuture<>();
        when(loaded.delete()).thenReturn(topicDeletion);
        when(loaded.deleteForcefully()).thenReturn(topicDeletion);

        CompletableFuture<Void> deletion = broker.deleteTopic(name, forceDelete);

        assertThat(metadataDeletes.get()).as("metadata must survive until its broker topic finishes loading").isZero();
        assertThat(deletion).isNotDone();
        loading.complete(Optional.of(loaded));
        if (forceDelete) {
            verify(loaded).deleteForcefully();
        } else {
            verify(loaded).delete();
        }
        assertThat(deletion).isNotDone();
        topicDeletion.complete(null);
        deletion.get(5, TimeUnit.SECONDS);
        assertThat(metadataDeletes.get()).as("loaded topics use their normal deletion lifecycle").isZero();
    }

    @Test
    public void testDeleteRechecksGenerationAfterPendingLoad() throws Exception {
        String name = "persistent://public/default/delete-replaced-load";
        CompletableFuture<Optional<Topic>> oldLoad = new CompletableFuture<>();
        CompletableFuture<Optional<Topic>> newLoad = new CompletableFuture<>();
        broker.getTopics().put(name, oldLoad);
        Topic oldTopic = mock(Topic.class);
        Topic newTopic = mock(Topic.class);
        when(newTopic.deleteForcefully()).thenReturn(CompletableFuture.completedFuture(null));

        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        broker.getTopics().put(name, newLoad);
        oldLoad.complete(Optional.of(oldTopic));

        assertThat(deletion).isNotDone();
        assertThat(metadataDeletes.get()).isZero();
        verify(oldTopic, never()).deleteForcefully();
        newLoad.complete(Optional.of(newTopic));
        deletion.get(5, TimeUnit.SECONDS);
        verify(newTopic).deleteForcefully();
    }

    @DataProvider
    public Object[][] unusableLoad() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "unusableLoad")
    public void testDeleteRetriesAfterUnusableLoad(boolean failed) throws Exception {
        String name = "persistent://public/default/delete-unusable-load";
        CompletableFuture<Optional<Topic>> loading = new CompletableFuture<>();
        broker.getTopics().put(name, loading);
        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);

        assertThat(metadataDeletes.get()).isZero();
        if (failed) {
            loading.completeExceptionally(new IllegalStateException("Loading failed"));
            CompletableFuture<Void> failedDeletion = deletion;
            assertThatThrownBy(() -> failedDeletion.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ServiceUnitNotReadyException.class);
            assertThat(broker.getTopics().get(name)).as("the loader still owns failed-load resource cleanup")
                    .isSameAs(loading);
            assertThat(metadataDeletes.get()).isZero();
            // The loading lifecycle, rather than deletion, removes the failed entry after its cleanup.
            broker.getTopics().remove(name, loading);
            deletion = broker.deleteTopic(name, true);
        } else {
            loading.complete(Optional.empty());
        }

        deletion.get(5, TimeUnit.SECONDS);
        assertThat(metadataDeletes.get()).isEqualTo(1);
        assertThat(broker.getTopics()).doesNotContainKey(name);
    }

    @Test(timeOut = 60000)
    @SuppressWarnings("unchecked")
    public void testDeleteDoesNotExposeTimedOutInitializationLedgerToReplacement() throws Exception {
        context.close();
        context = null;
        CompletableFuture<Void> initialization = new CompletableFuture<>();
        CompletableFuture<PersistentTopic> initializationStarted = new CompletableFuture<>();
        CompletableFuture<Void> originalClosed = new CompletableFuture<>();
        String name = "persistent://prop/ns-abc/delete-timed-out-initialization-" + UUID.randomUUID();
        AtomicInteger initializations = new AtomicInteger();
        BrokerTestInterceptor.INSTANCE.setPersistentTopicDecorator(topic -> {
            if (!topic.getName().equals(name) || initializations.getAndIncrement() != 0) {
                return topic;
            }
            PersistentTopic decorated = spy(topic);
            doAnswer(invocation -> {
                CompletableFuture<Void> initialized = (CompletableFuture<Void>) invocation.callRealMethod();
                return initialized.thenCompose(ignored -> {
                    initializationStarted.complete(decorated);
                    return initialization;
                });
            }).when(decorated).initialize(any(TopicLoadingContext.class));
            doAnswer(invocation -> {
                CompletableFuture<Void> closing = (CompletableFuture<Void>) invocation.callRealMethod();
                closing.whenComplete((ignored, error) -> {
                    if (error == null) {
                        originalClosed.complete(null);
                    } else {
                        originalClosed.completeExceptionally(error);
                    }
                });
                return closing;
            }).when(decorated).close();
            return decorated;
        });
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(initialization)) {
            fixture.setup();
            fixture.acquireOwnership(name);
            BrokerService realBroker = fixture.service().getBrokerService();
            CompletableFuture<Optional<Topic>> loading = realBroker.getTopic(name, true);
            PersistentTopic original = initializationStarted.get(10, TimeUnit.SECONDS);
            ManagedLedgerImpl originalLedger = (ManagedLedgerImpl) original.getManagedLedger();
            assertThatThrownBy(() -> loading.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TimeoutException.class);
            assertThat(realBroker.getTopics().get(name)).isSameAs(loading);
            IllegalStateException authFailure = new IllegalStateException("Injected authorization cleanup failure");
            doAnswer(invocation -> {
                invocation.<CompletableFuture<Void>>getArgument(1).completeExceptionally(authFailure);
                return null;
            }).when(realBroker).deleteTopicAuthenticationWithRetry(eq(name), any(), anyInt());
            assertThatThrownBy(() -> realBroker.deleteTopic(name, true).get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);

            CompletableFuture<Optional<Topic>> retry = realBroker.getTopic(name, true);
            PersistentTopic replacement = retry == loading ? null
                    : (PersistentTopic) retry.get(10, TimeUnit.SECONDS).orElseThrow();
            initialization.complete(null);
            originalClosed.get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertThat(realBroker.getTopics().get(name)).isNotSameAs(loading));
            if (replacement == null) {
                replacement = (PersistentTopic) realBroker.getTopic(name, true).get(10, TimeUnit.SECONDS).orElseThrow();
            }
            assertThat(replacement.getManagedLedger()).as("late cleanup must not close the replacement ledger")
                    .isNotSameAs(originalLedger);
            assertThat(replacement.getManagedLedger().addEntry(new byte[] {1})).isNotNull();
            assertThat(realBroker.getTopicReference(name)).contains(replacement);
        } finally {
            initialization.complete(null);
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    @Test(dataProvider = "forceDelete", timeOut = 60000)
    @SuppressWarnings("unchecked")
    public void testDeleteWaitsForTopicClose(boolean forceDelete) throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/delete-while-closing-" + UUID.randomUUID();
        CompletableFuture<Void> subscriptionClose = new CompletableFuture<>();
        // Holds the topic close after it fenced the topic, which stays in the cache until the close finishes.
        BrokerTestInterceptor.INSTANCE.setPersistentSubscriptionDecorator(subscription -> {
            PersistentSubscription decorated = spy(subscription);
            doAnswer(invocation -> {
                CompletableFuture<Void> closed = (CompletableFuture<Void>) invocation.callRealMethod();
                return subscriptionClose.thenCompose(ignored -> closed);
            }).when(decorated).close(anyBoolean(), any());
            return decorated;
        });
        // Closing the fixture releases the held close before the broker shutdown waits for it.
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(subscriptionClose)) {
            fixture.setup();
            fixture.acquireOwnership(name);
            BrokerService realBroker = fixture.service().getBrokerService();
            PersistentTopic topic = (PersistentTopic) realBroker.getTopic(name, true)
                    .get(10, TimeUnit.SECONDS).orElseThrow();
            topic.createSubscription("sub", InitialPosition.Earliest, false, Map.of()).get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> closing = topic.close();

            CompletableFuture<Void> deletion = realBroker.deleteTopic(name, forceDelete);

            assertThat(deletion).as("a delete must wait for the close in progress, not fail as fenced").isNotDone();
            subscriptionClose.complete(null);
            closing.get(10, TimeUnit.SECONDS);
            deletion.get(10, TimeUnit.SECONDS);
            assertThat(realBroker.getTopics()).doesNotContainKey(name);
            assertThat(fixture.service().getPulsarResources().getTopicResources()
                    .persistentTopicExists(TopicName.get(name)).get(10, TimeUnit.SECONDS)).isFalse();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    // The health checker deletes the broker's heartbeat topic at shutdown, after the broker released its bundles.
    @Test(timeOut = 60000)
    public void testHeartbeatTopicIsDeletedAfterItsBundleWasReleased() throws Exception {
        context.close();
        context = null;
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(new CompletableFuture<>())) {
            fixture.setup();
            PulsarService service = fixture.service();
            fixture.admin().brokers().healthcheck();
            TopicName heartbeatTopic = TopicName.get("persistent",
                    NamespaceService.getHeartbeatNamespace(service.getBrokerId(), service.getConfiguration()),
                    HealthChecker.HEALTH_CHECK_TOPIC_SUFFIX);
            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(heartbeatTopic)
                    .get(10, TimeUnit.SECONDS)).as("the health check created the heartbeat topic").isTrue();
            NamespaceBundle bundle = service.getNamespaceService().getBundle(heartbeatTopic);
            service.getNamespaceService().unloadNamespaceBundle(bundle).get(10, TimeUnit.SECONDS);
            assertThat(service.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle))
                    .as("the bundle of the heartbeat topic in the ownership cache after the unload").isNull();

            service.getBrokerService().deleteTopic(heartbeatTopic.toString(), true).get(10, TimeUnit.SECONDS);

            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(heartbeatTopic)
                    .get(10, TimeUnit.SECONDS))
                    .as("whether the managed ledger of the heartbeat topic exists after the delete").isFalse();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    @Test(timeOut = 60000)
    public void testDeleteWaitingForUnloadCloseAfterBundleReleased() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/delete-after-unload-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        AtomicBoolean holdNextClose = new AtomicBoolean();
        CompletableFuture<Void> closeHeld = new CompletableFuture<>();
        CompletableFuture<Void> releaseClose = new CompletableFuture<>();
        holdManagedLedgerClose(topicName, holdNextClose, closeHeld, releaseClose);
        // Closing the fixture releases the held close before the broker shutdown waits for it.
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(releaseClose)) {
            fixture.configure(conf -> {
                BrokerTestInterceptor.INSTANCE.configure(conf);
                conf.setTopicLevelPoliciesEnabled(false);
                conf.setSystemTopicEnabled(false);
                // The held close outlasts the unload, which then releases the bundle anyway.
                conf.setNamespaceBundleUnloadingTimeoutMs(1000);
            });
            fixture.setup();
            PulsarService service = fixture.service();
            try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
                 Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
                producer.send("stored with a schema");
            }
            assertThat(service.getBrokerService().getTopicReference(name)).as("the topic is loaded").isPresent();
            NamespaceBundle bundle = service.getNamespaceService().getBundle(topicName);

            holdNextClose.set(true);
            CompletableFuture<Void> unload = service.getNamespaceService().unloadNamespaceBundle(bundle);
            closeHeld.get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> deletion = service.getBrokerService().deleteTopic(name, false);
            assertThat(deletion).as("the delete waits for the close of the unload").isNotDone();
            unload.get(10, TimeUnit.SECONDS);
            assertThat(service.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle))
                    .as("the unload released the bundle while the close was held").isNull();

            AtomicReference<Boolean> ownedWhenDeletionCompleted = new AtomicReference<>();
            CompletableFuture<Throwable> deletionOutcome = deletion.handle((ignored, error) -> {
                ownedWhenDeletionCompleted.set(
                        service.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle) != null);
                return error;
            });
            releaseClose.complete(null);
            Throwable deletionError = deletionOutcome.get(10, TimeUnit.SECONDS);
            boolean ownedByAnyBroker = service.getNamespaceService().isNamespaceBundleOwned(bundle)
                    .get(10, TimeUnit.SECONDS);
            boolean managedLedgerExists = service.getPulsarResources().getTopicResources()
                    .persistentTopicExists(topicName).get(10, TimeUnit.SECONDS);
            boolean schemaExists = service.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS);

            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(FutureUtil.unwrapCompletionException(deletionError))
                    .as("the delete must fail; when it completed, this broker owned the bundle: %s, any broker owned"
                            + " it: %s, managed ledger exists: %s, schema exists: %s",
                            ownedWhenDeletionCompleted.get(), ownedByAnyBroker, managedLedgerExists, schemaExists)
                    .isInstanceOf(TopicFencedException.class);
            softly.assertThat(managedLedgerExists).as("the managed ledger must still exist").isTrue();
            softly.assertThat(schemaExists).as("the schema must still exist").isTrue();
            softly.assertAll();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    // The same wait, but the close finishes well within the unload timeout, as it normally does.
    @Test(timeOut = 60000)
    public void testDeleteWaitingForUnloadCloseThatFinishesWithinTheUnloadTimeout() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/delete-after-quick-unload-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        AtomicBoolean holdNextClose = new AtomicBoolean();
        CompletableFuture<Void> closeHeld = new CompletableFuture<>();
        CompletableFuture<Void> releaseClose = new CompletableFuture<>();
        holdManagedLedgerClose(topicName, holdNextClose, closeHeld, releaseClose);
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(releaseClose)) {
            // namespaceBundleUnloadingTimeoutMs keeps its default of 60 s
            fixture.configure(conf -> {
                BrokerTestInterceptor.INSTANCE.configure(conf);
                conf.setTopicLevelPoliciesEnabled(false);
                conf.setSystemTopicEnabled(false);
            });
            fixture.setup();
            PulsarService service = fixture.service();
            try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
                 Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
                producer.send("stored with a schema");
            }
            assertThat(service.getBrokerService().getTopicReference(name)).as("the topic is loaded").isPresent();
            NamespaceBundle bundle = service.getNamespaceService().getBundle(topicName);

            holdNextClose.set(true);
            CompletableFuture<Void> unload = service.getNamespaceService().unloadNamespaceBundle(bundle);
            closeHeld.get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> deletion = service.getBrokerService().deleteTopic(name, false);
            assertThat(deletion).as("the delete waits for the close of the unload").isNotDone();
            AtomicReference<String> ownershipWhenDeletionCompleted = new AtomicReference<>();
            CompletableFuture<Throwable> deletionOutcome = deletion.handle((ignored, error) -> {
                ownershipWhenDeletionCompleted.set(describeOwnership(service, bundle));
                return error;
            });
            // The close finishes right away, long before the unload would time out
            releaseClose.complete(null);
            Throwable deletionError = deletionOutcome.get(10, TimeUnit.SECONDS);
            unload.get(10, TimeUnit.SECONDS);
            String ownershipAfterUnload = describeOwnership(service, bundle);
            boolean managedLedgerExists = service.getPulsarResources().getTopicResources()
                    .persistentTopicExists(topicName).get(10, TimeUnit.SECONDS);
            boolean schemaExists = service.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS);
            log.info()
                    .attr("deletionError", deletionError)
                    .attr("ownershipWhenDeletionCompleted", ownershipWhenDeletionCompleted.get())
                    .attr("ownershipAfterUnload", ownershipAfterUnload)
                    .attr("managedLedgerExists", managedLedgerExists)
                    .attr("schemaExists", schemaExists)
                    .log("State after a delete that waited for an unload close within the unload timeout");

            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(FutureUtil.unwrapCompletionException(deletionError))
                    .as("the delete must fail, the broker is giving up the bundle; bundle ownership when the delete"
                                    + " completed: %s, after the unload: %s, managed ledger exists: %s,"
                                    + " schema exists: %s",
                            ownershipWhenDeletionCompleted.get(), ownershipAfterUnload, managedLedgerExists,
                            schemaExists)
                    .isInstanceOf(TopicFencedException.class);
            softly.assertThat(managedLedgerExists).as("the managed ledger must still exist").isTrue();
            softly.assertThat(schemaExists).as("the schema must still exist").isTrue();
            softly.assertAll();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    // The admin API checks that the broker owns the topic's bundle before it calls the broker service's delete.
    @Test(timeOut = 90000)
    public void testAdminDeleteDuringUnloadClose() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/admin-delete-during-unload-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        AtomicBoolean holdNextClose = new AtomicBoolean();
        CompletableFuture<Void> closeHeld = new CompletableFuture<>();
        CompletableFuture<Void> releaseClose = new CompletableFuture<>();
        holdManagedLedgerClose(topicName, holdNextClose, closeHeld, releaseClose);
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(releaseClose)) {
            // namespaceBundleUnloadingTimeoutMs keeps its default of 60 s, so the unload lasts while the close is held
            fixture.configure(conf -> {
                BrokerTestInterceptor.INSTANCE.configure(conf);
                conf.setTopicLevelPoliciesEnabled(false);
                conf.setSystemTopicEnabled(false);
            });
            fixture.setup();
            PulsarService service = fixture.service();
            try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
                 Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
                producer.send("stored with a schema");
            }
            assertThat(service.getBrokerService().getTopicReference(name)).as("the topic is loaded").isPresent();
            NamespaceBundle bundle = service.getNamespaceService().getBundle(topicName);

            holdNextClose.set(true);
            CompletableFuture<Void> unload = service.getNamespaceService().unloadNamespaceBundle(bundle);
            closeHeld.get(10, TimeUnit.SECONDS);
            CompletableFuture<Throwable> deletionOutcome = fixture.admin().topics().deleteAsync(name)
                    .handle((ignored, error) -> error == null ? null : FutureUtil.unwrapCompletionException(error));
            // The bundle is inactive while the unload holds the close, so the admin API refuses the delete before it
            // calls the broker service's delete.
            assertThat(deletionOutcome)
                    .as("the admin API delete issued while the unload holds the close")
                    .succeedsWithin(Duration.ofSeconds(5))
                    .isInstanceOfSatisfying(PulsarAdminException.class, error -> assertThat(error.getStatusCode())
                            .as("the status code of the refused delete").isEqualTo(412));
            releaseClose.complete(null);
            unload.get(10, TimeUnit.SECONDS);
            boolean managedLedgerExists = service.getPulsarResources().getTopicResources()
                    .persistentTopicExists(topicName).get(10, TimeUnit.SECONDS);
            boolean schemaExists = service.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS);

            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(managedLedgerExists).as("the managed ledger must still exist").isTrue();
            softly.assertThat(schemaExists).as("the schema must still exist").isTrue();
            softly.assertAll();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    // A topic whose managed ledger was fenced leaves a readmission marker when it closes. The first ownership check
    // after that validates the bundle's lock, drops the marker and answers false, while the broker owns the bundle.
    @Test(timeOut = 60000)
    public void testAdminDeleteOfFencedTopicWhileOwningTheBundle() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/delete-fenced-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(new CompletableFuture<>())) {
            PulsarService service = setupClosedFencedTopic(fixture, name);

            fixture.admin().topics().delete(name);

            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                    .get(10, TimeUnit.SECONDS)).as("whether the managed ledger exists after the first delete")
                    .isFalse();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    // The second ownership check must still see a bundle that an unload made inactive, as the first one dropped the
    // marker without looking at it.
    @Test(timeOut = 60000)
    public void testDeleteOfFencedTopicIsRefusedWhileTheBundleIsInactive() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/delete-fenced-inactive-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(new CompletableFuture<>())) {
            PulsarService service = setupClosedFencedTopic(fixture, name);
            NamespaceBundle bundle = service.getNamespaceService().getBundle(topicName);
            OwnedBundle ownedBundle = service.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle);
            // An unload makes the bundle inactive before it closes the bundle's topics.
            ownedBundle.setActive(false);
            try {
                CompletableFuture<Void> deletion = service.getBrokerService().deleteTopic(name, false);

                assertThatThrownBy(() -> deletion.get(10, TimeUnit.SECONDS), "the delete while the bundle is inactive")
                        .hasCauseInstanceOf(ServiceUnitNotReadyException.class);
            } finally {
                ownedBundle.setActive(true);
            }
            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                    .get(10, TimeUnit.SECONDS)).as("whether the managed ledger exists after the refused delete")
                    .isTrue();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    /** Creates the topic, then closes it as a topic does whose managed ledger was fenced. */
    private static PulsarService setupClosedFencedTopic(InitializingTopicFixture fixture, String name)
            throws Exception {
        fixture.configure(conf -> {
            conf.setTopicLevelPoliciesEnabled(false);
            conf.setSystemTopicEnabled(false);
        });
        fixture.setup();
        PulsarService service = fixture.service();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
             Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
            producer.send("stored before the fence");
        }
        PersistentTopic topic = (PersistentTopic) service.getBrokerService().getTopicReference(name).orElseThrow();
        service.getNamespaceService().requireFreshOwnershipBeforeReadmission(TopicName.get(name));
        topic.close().get(10, TimeUnit.SECONDS);
        assertThat(service.getBrokerService().getTopicReference(name)).as("the topic after its close").isEmpty();
        return service;
    }

    private enum DeleteRequest {
        TOPIC, PARTITIONED_TOPIC, NAMESPACE
    }

    @DataProvider
    public Object[][] deleteRequest() {
        return new Object[][] {{DeleteRequest.TOPIC}, {DeleteRequest.PARTITIONED_TOPIC}, {DeleteRequest.NAMESPACE}};
    }

    // A partitioned-topic delete and a namespace delete delete their topics through the topic delete endpoint, and
    // pass on its status.
    @Test(dataProvider = "deleteRequest", timeOut = 90000)
    public void testAdminDeleteAnswers503WhenTheBundleIsReleasedAfterTheOwnershipCheck(DeleteRequest request)
            throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/refused-delete-" + UUID.randomUUID();
        String refusedTopic = request == DeleteRequest.PARTITIONED_TOPIC
                ? TopicName.get(name).getPartition(0).toString() : name;
        TopicName refusedTopicName = TopicName.get(refusedTopic);
        AtomicReference<NamespaceBundle> bundleToRelease = new AtomicReference<>();
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(new CompletableFuture<>()) {
                 @Override
                 protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
                     BrokerService spied = super.customizeNewBrokerService(brokerService);
                     // Stubbed before the broker starts: other threads call the broker service once it runs.
                     doAnswer(invocation -> {
                         NamespaceBundle bundle = bundleToRelease.getAndSet(null);
                         if (bundle == null) {
                             return invocation.callRealMethod();
                         }
                         // A bundle unload between the admin API's ownership check and the broker service's delete
                         return pulsar.getNamespaceService().unloadNamespaceBundle(bundle)
                                 .thenCompose(ignored -> callRealDelete(invocation));
                     }).when(spied).deleteTopic(eq(refusedTopic), anyBoolean());
                     return spied;
                 }
             }) {
            fixture.configure(conf -> {
                conf.setTopicLevelPoliciesEnabled(false);
                conf.setSystemTopicEnabled(false);
                conf.setForceDeleteNamespaceAllowed(true);
            });
            fixture.setup();
            PulsarService service = fixture.service();
            if (request == DeleteRequest.PARTITIONED_TOPIC) {
                fixture.admin().topics().createPartitionedTopic(name, 1);
            }
            try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
                 Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
                producer.send("stored before the delete");
            }
            bundleToRelease.set(service.getNamespaceService().getBundle(refusedTopicName));

            assertThatThrownBy(() -> deleteThroughAdmin(fixture.admin(), request, name),
                    "the %s delete that reached the broker service after the bundle unload", request)
                    .isInstanceOfSatisfying(PulsarAdminException.class, error -> assertThat(error.getStatusCode())
                            .as("the status code of the refused %s delete", request).isEqualTo(503));
            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(refusedTopicName)
                    .get(10, TimeUnit.SECONDS)).as("whether the managed ledger exists after the refused delete")
                    .isTrue();

            deleteThroughAdmin(fixture.admin(), request, name);
            assertThat(service.getPulsarResources().getTopicResources().persistentTopicExists(refusedTopicName)
                    .get(10, TimeUnit.SECONDS)).as("whether the managed ledger exists after the retried delete")
                    .isFalse();
        }
    }

    private static void deleteThroughAdmin(PulsarAdmin admin, DeleteRequest request, String topic)
            throws PulsarAdminException {
        switch (request) {
            case TOPIC -> admin.topics().delete(topic);
            case PARTITIONED_TOPIC -> admin.topics().deletePartitionedTopic(topic);
            case NAMESPACE -> admin.namespaces().deleteNamespace(TopicName.get(topic).getNamespace(), true);
        }
    }

    @SuppressWarnings("unchecked")
    private static CompletableFuture<Void> callRealDelete(InvocationOnMock invocation) {
        try {
            return (CompletableFuture<Void>) invocation.callRealMethod();
        } catch (Throwable error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    // The ownership check of a delete that waited for a close can overlap a bundle unload: the check sees the broker
    // own the bundle, and the unload starts before the delete goes on.
    @Test(timeOut = 60000)
    @SuppressWarnings("unchecked")
    public void testBundleUnloadWaitsForDeleteThatCheckedOwnershipAfterClose() throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/unload-during-delete-check-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(name);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        AtomicBoolean holdNextClose = new AtomicBoolean();
        CompletableFuture<Void> closeHeld = new CompletableFuture<>();
        CompletableFuture<Void> releaseClose = new CompletableFuture<>();
        holdManagedLedgerClose(topicName, holdNextClose, closeHeld, releaseClose);
        CompletableFuture<Void> ownershipChecked = new CompletableFuture<>();
        CompletableFuture<Void> releaseOwnershipCheck = new CompletableFuture<>();
        // BrokerService.unloadServiceUnit is the step of a bundle unload that closes the bundle's topics. The unload
        // releases the bundle only after that step, so that step is what has to wait for the delete.
        CompletableFuture<CompletableFuture<Integer>> topicsUnloadStarted = new CompletableFuture<>();
        AtomicReference<NamespaceBundle> unloadToCapture = new AtomicReference<>();
        // Resources close in reverse order, so a failing test lets the held check through before the broker stops.
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(releaseClose) {
                 @Override
                 protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
                     BrokerService spied = super.customizeNewBrokerService(brokerService);
                     // Stubbed before the broker starts: other threads call the broker service once it runs.
                     doAnswer(invocation -> {
                         CompletableFuture<Integer> topicsUnload =
                                 (CompletableFuture<Integer>) invocation.callRealMethod();
                         Object unloadedBundle = invocation.getArgument(0);
                         if (unloadedBundle.equals(unloadToCapture.get())) {
                             topicsUnloadStarted.complete(topicsUnload);
                         }
                         return topicsUnload;
                     }).when(spied).unloadServiceUnit(any(), anyBoolean(), anyBoolean(), anyLong(), any(), any());
                     return spied;
                 }
             };
             AutoCloseable letOwnershipCheckThrough = () -> releaseOwnershipCheck.complete(null)) {
            fixture.configure(conf -> {
                BrokerTestInterceptor.INSTANCE.configure(conf);
                conf.setTopicLevelPoliciesEnabled(false);
                conf.setSystemTopicEnabled(false);
            });
            fixture.setup();
            PulsarService service = fixture.service();
            try (PulsarClient client = PulsarClient.builder().serviceUrl(service.getBrokerServiceUrl()).build();
                 Producer<String> producer = client.newProducer(Schema.STRING).topic(name).create()) {
                producer.send("stored with a schema");
            }
            PersistentTopic topic =
                    (PersistentTopic) service.getBrokerService().getTopicReference(name).orElseThrow();
            NamespaceService namespaceService = service.getNamespaceService();
            NamespaceBundle bundle = namespaceService.getBundle(topicName);
            // The check answers at once, but the delete gets the answer only when the test lets it through.
            doAnswer(invocation -> ((CompletableFuture<Boolean>) invocation.callRealMethod())
                    .thenCompose(owned -> {
                        ownershipChecked.complete(null);
                        return releaseOwnershipCheck.thenApply(ignored -> owned);
                    })).when(namespaceService).checkTopicOwnership(topicName);

            // A close of the topic alone, so the broker keeps the bundle.
            holdNextClose.set(true);
            CompletableFuture<Void> closing = topic.close();
            closeHeld.get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> deletion = service.getBrokerService().deleteTopic(name, false);
            assertThat(deletion).as("the delete waits for the close").isNotDone();
            releaseClose.complete(null);
            closing.get(10, TimeUnit.SECONDS);
            ownershipChecked.get(10, TimeUnit.SECONDS);

            // The delete has seen the broker own the bundle, and has not gone on yet. A bundle unload that starts
            // now waits for what the topic cache holds for the bundle.
            CompletableFuture<Optional<Topic>> reservation = service.getBrokerService().getTopics().get(name);
            assertThat(reservation)
                    .as("the topic's cache entry while the delete checks the bundle's ownership; a pending entry"
                            + " makes a bundle unload that starts meanwhile wait for the delete")
                    .isNotNull()
                    .isNotDone();
            unloadToCapture.set(bundle);
            CompletableFuture<Void> unload = namespaceService.unloadNamespaceBundle(bundle);
            assertThat(topicsUnloadStarted.get(10, TimeUnit.SECONDS))
                    .as("the bundle unload's close of the bundle's topics, which waits for the delete")
                    .isNotDone();
            String ownershipBeforeDeleteGoesOn = describeOwnership(service, bundle);
            releaseOwnershipCheck.complete(null);
            Throwable deletionError = deletion.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS);
            unload.get(10, TimeUnit.SECONDS);
            boolean managedLedgerExists = service.getPulsarResources().getTopicResources()
                    .persistentTopicExists(topicName).get(10, TimeUnit.SECONDS);
            boolean schemaExists = service.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS);
            log.info()
                    .attr("ownershipBeforeDeleteGoesOn", ownershipBeforeDeleteGoesOn)
                    .attr("deletionError", deletionError)
                    .attr("managedLedgerExists", managedLedgerExists)
                    .attr("schemaExists", schemaExists)
                    .log("State after a bundle unload that started during a delete's ownership check");

            assertThat(deletionError).as("the delete, which the unload waited for").isNull();
            assertThat(managedLedgerExists).as("whether the managed ledger of the deleted topic exists").isFalse();
        } finally {
            BrokerTestInterceptor.INSTANCE.reset();
        }
    }

    /**
     * Lets the topic's managed ledger close at once, but holds the close callback, which completes the topic close,
     * until the test completes {@code releaseClose}. Only the first close after {@code holdNextClose} is set is held.
     */
    private static void holdManagedLedgerClose(TopicName topicName, AtomicBoolean holdNextClose,
                                               CompletableFuture<Void> closeHeld,
                                               CompletableFuture<Void> releaseClose) {
        BrokerTestInterceptor.INSTANCE.setManagedLedgerDecorator(created -> {
            if (!created.getName().equals(topicName.getPersistenceNamingEncoding())) {
                return created;
            }
            ManagedLedgerImpl decorated = BrokerTestUtil.spyWithoutRecordingInvocations(created);
            doAnswer(invocation -> {
                if (!holdNextClose.compareAndSet(true, false)) {
                    return invocation.callRealMethod();
                }
                CloseCallback callback = invocation.getArgument(0);
                decorated.asyncClose(new CloseCallback() {
                    @Override
                    public void closeComplete(Object ctx) {
                        releaseClose.thenRun(() -> callback.closeComplete(ctx));
                    }

                    @Override
                    public void closeFailed(ManagedLedgerException exception, Object ctx) {
                        releaseClose.thenRun(() -> callback.closeFailed(exception, ctx));
                    }
                }, invocation.getArgument(1));
                closeHeld.complete(null);
                return null;
            }).when(decorated).asyncClose(any(), any());
            return decorated;
        });
    }

    private static String describeOwnership(PulsarService service, NamespaceBundle bundle) {
        var ownedBundle = service.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle);
        if (ownedBundle == null) {
            return "not in the ownership cache";
        }
        return ownedBundle.isActive() ? "owned and active" : "owned but inactive (unloading)";
    }

    @DataProvider
    public Object[][] replaceQueuedLoadBeforeFailure() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "replaceQueuedLoadBeforeFailure", timeOut = 60000)
    @SuppressWarnings("unchecked")
    public void testQueuedOwnershipFailureCleansOnlyItsGenerationAndAdvancesQueue(boolean replaceBeforeFailure)
            throws Exception {
        context.close();
        context = null;
        String name = "persistent://prop/ns-abc/queued-ownership-failure-" + UUID.randomUUID();
        String followingName = name + "-following";
        String triggerName = name + "-trigger";
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(new CompletableFuture<>(), 30)) {
            fixture.setup();
            fixture.acquireOwnership(name);
            fixture.acquireOwnership(followingName);
            BrokerService realBroker = fixture.service().getBrokerService();
            // Retain real unloaded metadata so deletion after the failed reload has actual work to do.
            PersistentTopic seeded = (PersistentTopic) realBroker.getTopic(name, true)
                    .get(10, TimeUnit.SECONDS).orElseThrow();
            seeded.close().get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertThat(realBroker.getTopics()).doesNotContainKey(name));
            CompletableFuture<Void> ownership = new CompletableFuture<>();
            CompletableFuture<Void> dequeued = new CompletableFuture<>();
            AtomicInteger ownershipChecks = new AtomicInteger();
            NamespaceService namespaceService = fixture.service().getNamespaceService();
            doAnswer(invocation -> {
                Supplier<CompletableFuture<Boolean>> captured =
                        (Supplier<CompletableFuture<Boolean>>) invocation.callRealMethod();
                return (Supplier<CompletableFuture<Boolean>>) () -> {
                    if (ownershipChecks.incrementAndGet() == 2) {
                        dequeued.complete(null);
                        return ownership.thenCompose(ignored -> captured.get());
                    }
                    return captured.get();
                };
            }).when(namespaceService).newTopicOwnershipChecker(TopicName.get(name));
            // The trigger load only holds the permit. Completing it on this thread dequeues the failing load here,
            // so its ownership callbacks are attached before this thread fails the check and tracks the cleanup.
            CompletableFuture<Optional<Topic>> trigger = new CompletableFuture<>();
            TopicLoadingContext triggerContext = new TopicLoadingContext(TopicName.get(triggerName), true, trigger,
                    mock(PulsarStats.class));
            triggerContext.setOwnershipChecker(() -> CompletableFuture.completedFuture(true));
            doNothing().when(realBroker).createPersistentTopic0(triggerContext);
            CompletableFuture<Void> queued = new CompletableFuture<>();
            CompletableFuture<Void> followingQueued = new CompletableFuture<>();
            doAnswer(invocation -> {
                TopicLoadingContext loadingContext = invocation.getArgument(0);
                CompletableFuture<Optional<Topic>> result =
                        (CompletableFuture<Optional<Topic>>) invocation.callRealMethod();
                String topicName = loadingContext.getTopicName().toString();
                if (topicName.equals(name)) {
                    queued.complete(null);
                } else if (topicName.equals(followingName)) {
                    followingQueued.complete(null);
                }
                return result;
            }).when(realBroker).loadOrCreatePersistentTopic(any());
            Semaphore originalPermits = realBroker.topicLoadRequestSemaphore.get();
            Semaphore permits = new Semaphore(0);
            realBroker.topicLoadRequestSemaphore.set(permits);
            try {
                CompletableFuture<Optional<Topic>> loading = realBroker.getTopic(name, true);
                queued.get(10, TimeUnit.SECONDS);
                CompletableFuture<Optional<Topic>> following = realBroker.getTopic(followingName, true);
                followingQueued.get(10, TimeUnit.SECONDS);
                assertThat(loading).isNotDone();
                assertThat(following).isNotDone();
                permits.release();
                realBroker.loadOrCreatePersistentTopic(triggerContext);
                assertThat(permits.availablePermits()).as("the trigger load holds the released permit").isZero();
                trigger.complete(Optional.empty());
                assertThat(dequeued).as("completing the trigger load dequeues the failing load on this thread")
                        .isDone();
                assertThat(permits.availablePermits()).as("dequeued ownership check precedes permit acquisition")
                        .isEqualTo(1);
                CompletableFuture<Optional<Topic>> replacement = null;
                if (replaceBeforeFailure) {
                    replacement = new CompletableFuture<>();
                    realBroker.getTopics().put(name, replacement);
                    realBroker.loadOrCreatePersistentTopic(new TopicLoadingContext(TopicName.get(name), true,
                            replacement, mock(PulsarStats.class))).get(10, TimeUnit.SECONDS);
                }
                ServiceUnitNotReadyException failure = new ServiceUnitNotReadyException("Ownership was lost in queue");
                fixture.failOwnershipAndAwaitCleanup(ownership, failure);
                assertThatThrownBy(() -> loading.get(10, TimeUnit.SECONDS)).hasRootCause(failure);
                PersistentTopic next = (PersistentTopic) following.get(10, TimeUnit.SECONDS).orElseThrow();
                assertThat(next.getManagedLedger().addEntry(new byte[] {1})).isNotNull();
                Awaitility.await().untilAsserted(() -> assertThat(permits.availablePermits()).isEqualTo(1));
                if (replacement != null) {
                    PersistentTopic replacementTopic = (PersistentTopic) replacement.join().orElseThrow();
                    assertThat(realBroker.getTopics().get(name)).isSameAs(replacement);
                    assertThat(replacementTopic.getManagedLedger().addEntry(new byte[] {2})).isNotNull();
                } else {
                    // Retry as a client would after ownership recovers. No test removes the failed cache entry.
                    Awaitility.await().untilAsserted(() ->
                            assertThat(realBroker.deleteTopic(name, true)).succeedsWithin(1, TimeUnit.SECONDS));
                    assertThat(fixture.service().getPulsarResources().getTopicResources()
                            .persistentTopicExists(TopicName.get(name)).get(10, TimeUnit.SECONDS)).isFalse();
                    PersistentTopic recreated = (PersistentTopic) realBroker.getTopic(name, true)
                            .get(10, TimeUnit.SECONDS).orElseThrow();
                    assertThat(recreated.getManagedLedger().addEntry(new byte[] {3})).isNotNull();
                }
            } finally {
                ownership.complete(null);
                realBroker.topicLoadRequestSemaphore.set(originalPermits);
            }
        }
    }

    private static class InitializingTopicFixture extends BrokerTestBase implements AutoCloseable {
        private final CompletableFuture<Void> initialization;
        private final AtomicReference<Thread> cleanupTrackingThread = new AtomicReference<>();
        private final List<CompletableFuture<Void>> trackedCleanupTasks = new CopyOnWriteArrayList<>();

        private InitializingTopicFixture(CompletableFuture<Void> initialization) {
            this(initialization, 5);
        }

        private InitializingTopicFixture(CompletableFuture<Void> initialization, int timeoutSeconds) {
            this.initialization = initialization;
            conf.setTopicFactoryClassName(BrokerTestInterceptor.TestTopicFactory.class.getName());
            conf.setTopicLoadTimeoutSeconds(timeoutSeconds);
        }

        @Override
        protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
            return spy(brokerService);
        }

        @Override
        protected void beforePulsarStart(PulsarService service) throws Exception {
            super.beforePulsarStart(service);
            ScheduledExecutorService actualExecutor = service.getExecutor();
            ScheduledExecutorService observingExecutor = mock(ScheduledExecutorService.class,
                    delegatesTo(actualExecutor));
            doAnswer(invocation -> {
                Runnable action = invocation.getArgument(0);
                if (Thread.currentThread() == cleanupTrackingThread.get()) {
                    CompletableFuture<Void> completed = new CompletableFuture<>();
                    trackedCleanupTasks.add(completed);
                    actualExecutor.execute(() -> {
                        try {
                            action.run();
                            completed.complete(null);
                        } catch (Throwable error) {
                            completed.completeExceptionally(error);
                        }
                    });
                } else {
                    actualExecutor.execute(action);
                }
                return null;
            }).when(observingExecutor).execute(any(Runnable.class));
            // Install this once before the broker starts. Re-stubbing a live PulsarService spy can race an
            // unrelated background getter and attach the executor answer to that invocation instead.
            doReturn(observingExecutor).when(service).getExecutor();
        }

        private void failOwnershipAndAwaitCleanup(CompletableFuture<Void> ownership, Throwable failure)
                throws Exception {
            assertThat(cleanupTrackingThread.getAndSet(Thread.currentThread())).isNull();
            try {
                ownership.completeExceptionally(failure);
            } finally {
                cleanupTrackingThread.set(null);
            }
            assertThat(trackedCleanupTasks).as("failed queued load must dispatch its cache cleanup").hasSize(1);
            CompletableFuture.allOf(trackedCleanupTasks.toArray(CompletableFuture[]::new))
                    .get(10, TimeUnit.SECONDS);
        }

        @Override
        protected void setup() throws Exception {
            baseSetup();
        }

        @Override
        protected void cleanup() throws Exception {
            internalCleanup();
        }

        private PulsarService service() {
            return pulsar;
        }

        private PulsarAdmin admin() {
            return admin;
        }

        private void configure(Consumer<ServiceConfiguration> customizer) {
            customizer.accept(conf);
        }

        private void acquireOwnership(String topicName) throws Exception {
            admin.lookups().lookupTopic(topicName);
        }

        @Override
        public void close() throws Exception {
            initialization.complete(null);
            cleanup();
        }
    }

    @Test
    public void testFailedCleanupOfCursorLedgersKeepsManagedLedgerForRetry() throws Exception {
        String name = "persistent://public/default/failed-cursor-ledger-cleanup";
        String path = "/managed-ledgers/" + TopicName.get(name).getPersistenceNamingEncoding();
        context.getLocalMetadataStore().put(path, new byte[0], Optional.empty()).get(5, TimeUnit.SECONDS);
        context.getLocalMetadataStore().put(path + "/sub", new byte[0], Optional.empty()).get(5, TimeUnit.SECONDS);
        ManagedLedgerFactory factory = context.getDefaultManagedLedgerFactory();
        ManagedLedgerException failure = new ManagedLedgerException("Injected cursor read failure");
        doReturn(CompletableFuture.failedFuture(failure)).doReturn(CompletableFuture.completedFuture(Map.of()))
                .when(factory).getCursorPropertiesAsync(anyString(), eq("sub"));

        assertThatThrownBy(() -> broker.deleteTopic(name, true).get(5, TimeUnit.SECONDS)).hasRootCause(failure);
        assertThat(metadataDeletes.get()).as("the cursors must keep the IDs of their ledgers").isZero();

        broker.deleteTopic(name, true).get(5, TimeUnit.SECONDS);
        assertThat(metadataDeletes.get()).isEqualTo(1);
    }

    @Test
    public void testMetadataDeletionBlocksNewLoadAndConcurrentDeleteAndBundleUnload() throws Exception {
        String name = "persistent://public/default/load-during-delete";
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        metadataDeletion.set(deleting);

        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        CompletableFuture<Optional<Topic>> reservation = broker.getTopics().get(name);

        assertThat(reservation).as("deletion must reserve the same cache key used by topic loading").isNotNull();
        assertThat(reservation).isNotDone();
        CompletableFuture<Optional<Topic>> loading = broker.getTopic(name, true);
        assertThat(loading).isSameAs(reservation).isNotDone();
        CompletableFuture<Void> concurrentDelete = broker.deleteTopic(name, true);
        assertThat(concurrentDelete).isNotDone();
        CompletableFuture<Integer> unloading = broker.unloadServiceUnit(mock(NamespaceBundle.class),
                false, false, 60, TimeUnit.SECONDS, Map.of(name, reservation));
        assertThat(unloading).as("bundle ownership must wait for the pending metadata deletion").isNotDone();

        deleting.complete(null);

        deletion.get(5, TimeUnit.SECONDS);
        concurrentDelete.get(5, TimeUnit.SECONDS);
        assertThat(unloading.get(5, TimeUnit.SECONDS)).isEqualTo(1);
        assertThatThrownBy(() -> loading.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ServiceUnitNotReadyException.class);
        assertThat(metadataDeletes.get()).isEqualTo(1);
        assertThat(broker.getTopics()).doesNotContainKey(name);
    }

    @Test
    public void testBundleUnloadWhileCompactionCursorLosesOwnership() throws Exception {
        context.close();
        context = null;
        TopicName topic = TopicName.get("persistent://prop/ns-abc/unload-during-compaction-open-" + UUID.randomUUID());
        CompletableFuture<Void> checking = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        try (InitializingTopicFixture fixture = new InitializingTopicFixture(release, 30) {
            @Override
            protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
                BrokerService spied = super.customizeNewBrokerService(brokerService);
                doAnswer(invocation -> {
                    checking.complete(null);
                    return release.thenApply(ignored -> false);
                }).when(spied).isTopicNsOwnedByBrokerAsync(topic);
                return spied;
            }
        }) {
            fixture.configure(conf -> conf.setBrokerServiceCompactionThresholdInBytes(1));
            fixture.setup();
            fixture.acquireOwnership(topic.toString());
            BrokerService service = fixture.service().getBrokerService();
            NamespaceBundle bundle = fixture.service().getNamespaceService().getBundle(topic);
            var loading = service.getTopic(topic.toString(), true);
            checking.get(10, TimeUnit.SECONDS);
            var unloading = service.unloadServiceUnit(bundle, true, true, 10, TimeUnit.SECONDS);
            assertThat(unloading).isNotDone();

            release.complete(null);
            assertThatThrownBy(() -> loading.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(ManagedLedgerFencedException.class);
            unloading.get(5, TimeUnit.SECONDS);
            assertThat(service.getTopics()).doesNotContainKey(topic.toString());
        }
    }

    @Test
    public void testBundleUnloadPropagatesFenceDuringTopicClose() {
        Topic topic = mock(Topic.class);
        ManagedLedgerFencedException failure = new ManagedLedgerFencedException("Fenced during close");
        when(topic.close(true, true)).thenReturn(CompletableFuture.failedFuture(failure));
        var unloading = broker.unloadServiceUnit(mock(NamespaceBundle.class), true, true, 10, TimeUnit.SECONDS,
                Map.of("persistent://public/default/closing", CompletableFuture.completedFuture(Optional.of(topic))));
        assertThatThrownBy(() -> unloading.get(5, TimeUnit.SECONDS)).hasCause(failure);
    }

    @Test
    public void testBundleUnloadClosesRemainingTopicsAfterCancelledLookup() throws Exception {
        String name = "persistent://public/default/cancelled-lookup";
        String otherName = "persistent://public/default/other-topic";
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        metadataDeletion.set(deleting);
        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        try {
            CompletableFuture<Optional<Topic>> lookup = broker.getTopic(name, true);
            Topic other = mock(Topic.class);
            CompletableFuture<Void> closing = new CompletableFuture<>();
            when(other.close(true, true)).thenReturn(closing);
            broker.getTopics().put(otherName, CompletableFuture.completedFuture(Optional.of(other)));

            NamespaceBundle bundle = mock(NamespaceBundle.class);
            when(bundle.includes(any(TopicName.class))).thenReturn(true);
            var cached = broker.getTopicFuturesInBundle(bundle);
            // Visit the cancelled lookup first, regardless of the cache iteration order.
            Map<String, CompletableFuture<Optional<Topic>>> snapshot = new LinkedHashMap<>();
            snapshot.put(name, cached.get(name));
            snapshot.put(otherName, cached.get(otherName));
            assertThat(lookup).isSameAs(snapshot.get(name)).isNotDone();
            assertThat(lookup.cancel(false)).isTrue();

            CompletableFuture<Integer> unloading =
                    broker.unloadServiceUnit(bundle, true, true, 10, TimeUnit.SECONDS, snapshot);

            verify(other).close(true, true);
            assertThat(unloading).isNotDone();
            closing.complete(null);
            assertThatThrownBy(() -> unloading.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
        } finally {
            deleting.complete(null);
            deletion.get(5, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] metadataDeletionFailure() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "metadataDeletionFailure")
    public void testReplicationClientCleanupOverlappingMetadataDeletion(boolean deletionFails) throws Exception {
        String name = "persistent://public/default/delete-during-replication-client-cleanup";
        String cluster = "remote";
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        metadataDeletion.set(deleting);
        PulsarClient client = mock(PulsarClient.class);
        when(client.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        broker.getReplicationClients().put(cluster, client);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        broker.getClusterAdmins().put(cluster, admin);

        Topic loaded = mock(Topic.class);
        Replicator replicator = mock(Replicator.class);
        doReturn(Map.of(cluster, replicator)).when(loaded).getReplicators();
        when(replicator.isConnected()).thenReturn(true);
        CompletableFuture<Void> terminating = new CompletableFuture<>();
        when(replicator.terminate()).thenReturn(terminating);
        broker.getTopics().put(name + "-loaded", CompletableFuture.completedFuture(Optional.of(loaded)));

        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        CompletableFuture<Optional<Topic>> reservation = broker.getTopics().get(name);
        assertThat(reservation).isNotNull().isNotDone();
        assertThat(metadataDeletes.get()).isEqualTo(1);
        CompletableFuture<Void> cleanup = broker.closeAndRemoveReplicationClient(cluster);
        verify(replicator).terminate();
        assertThat(cleanup).isNotDone();
        verify(client, never()).closeAsync();
        verify(admin, never()).close();

        if (deletionFails) {
            deleting.completeExceptionally(new IllegalStateException("Metadata unavailable"));
            assertThatThrownBy(() -> deletion.get(5, TimeUnit.SECONDS)).hasRootCauseMessage("Metadata unavailable");
        } else {
            deleting.complete(null);
            deletion.get(5, TimeUnit.SECONDS);
        }
        assertThat(reservation).isCompletedExceptionally();
        assertThat(broker.getTopics()).doesNotContainKey(name);
        assertThat(cleanup).as("cleanup must still wait for the loaded topic's replicator").isNotDone();
        verify(client, never()).closeAsync();
        verify(admin, never()).close();

        terminating.complete(null);
        cleanup.get(5, TimeUnit.SECONDS);
        verify(client).closeAsync();
        verify(admin).close();
        assertThat(broker.getReplicationClients()).doesNotContainKey(cluster);
        assertThat(broker.getClusterAdmins()).doesNotContainKey(cluster);
    }

    @Test
    public void testMetadataDeletionFailureReleasesReservationForRetry() throws Exception {
        String name = "persistent://public/default/delete-retry";
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        metadataDeletion.set(deleting);
        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        deleting.completeExceptionally(new IllegalStateException("Metadata unavailable"));

        assertThatThrownBy(() -> deletion.get(5, TimeUnit.SECONDS)).hasRootCauseMessage("Metadata unavailable");
        assertThat(broker.getTopics()).doesNotContainKey(name);
        metadataDeletion.set(CompletableFuture.completedFuture(null));
        broker.deleteTopic(name, true).get(5, TimeUnit.SECONDS);
        assertThat(metadataDeletes.get()).isEqualTo(2);
        assertThat(broker.getTopics()).doesNotContainKey(name);
    }

    @Test
    public void testSynchronousMetadataFailureReleasesReservation() throws Exception {
        String name = "persistent://public/default/delete-synchronous-failure";
        doAnswer(invocation -> {
            throw new IllegalStateException("Authorization cleanup failed synchronously");
        }).when(broker).deleteTopicAuthenticationWithRetry(anyString(), any(), anyInt());

        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);

        assertThatThrownBy(() -> deletion.get(5, TimeUnit.SECONDS))
                .hasRootCauseMessage("Authorization cleanup failed synchronously");
        assertThat(broker.getTopics()).doesNotContainKey(name);
    }

    @Test
    public void testOnlyOwnHeartbeatTopicIsDeletedWithoutBundleOwnership() throws Exception {
        doReturn("broker-a:8080").when(context.getPulsarService()).getBrokerId();
        NamespaceService namespaceService = context.getPulsarService().getNamespaceService();
        doReturn(CompletableFuture.completedFuture(false)).when(namespaceService).checkTopicOwnership(any());
        String ownHeartbeatTopic = "persistent://pulsar/broker-a:8080/" + HealthChecker.HEALTH_CHECK_TOPIC_SUFFIX;
        String otherHeartbeatTopic = "persistent://pulsar/broker-b:8080/" + HealthChecker.HEALTH_CHECK_TOPIC_SUFFIX;

        CompletableFuture<Void> otherDeletion = broker.deleteTopic(otherHeartbeatTopic, true);

        assertThatThrownBy(() -> otherDeletion.get(5, TimeUnit.SECONDS),
                "the delete of another broker's heartbeat topic")
                .hasCauseInstanceOf(ServiceUnitNotReadyException.class);
        assertThat(metadataDeletes.get()).as("metadata deletes of another broker's heartbeat topic").isZero();
        assertThat(broker.getTopics()).as("the topic cache after the refused delete")
                .doesNotContainKey(otherHeartbeatTopic);

        broker.deleteTopic(ownHeartbeatTopic, true).get(5, TimeUnit.SECONDS);

        assertThat(metadataDeletes.get()).as("metadata deletes of the broker's own heartbeat topic").isEqualTo(1);
        assertThat(broker.getTopics()).as("the topic cache after the delete").doesNotContainKey(ownHeartbeatTopic);
    }

    @Test
    public void testDeleteRechecksGenerationAfterCompletedLoadIsRead() throws Exception {
        String name = "persistent://public/default/delete-completed-generation";
        Topic oldTopic = mock(Topic.class);
        Topic newTopic = mock(Topic.class);
        when(oldTopic.deleteForcefully()).thenReturn(CompletableFuture.completedFuture(null));
        when(newTopic.deleteForcefully()).thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Optional<Topic>> newer = CompletableFuture.completedFuture(Optional.of(newTopic));
        CompletableFuture<Optional<Topic>> old = new CompletableFuture<>() {
            @Override
            public Optional<Topic> join() {
                // Ownership replaces the cached generation after deletion has read the old future.
                broker.getTopics().put(name, newer);
                return super.join();
            }
        };
        old.complete(Optional.of(oldTopic));
        broker.getTopics().put(name, old);

        broker.deleteTopic(name, true).get(5, TimeUnit.SECONDS);

        verify(oldTopic, never()).deleteForcefully();
        verify(newTopic).deleteForcefully();
        assertThat(metadataDeletes.get()).isZero();
    }

    @Test
    public void testOldMetadataDeleteCompletionPreservesNewerGeneration() throws Exception {
        String name = "persistent://public/default/delete-newer-generation";
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        metadataDeletion.set(deleting);
        CompletableFuture<Void> deletion = broker.deleteTopic(name, true);
        CompletableFuture<Optional<Topic>> newer = CompletableFuture.completedFuture(Optional.of(mock(Topic.class)));
        broker.getTopics().put(name, newer);

        deleting.complete(null);

        deletion.get(5, TimeUnit.SECONDS);
        assertThat(broker.getTopics().get(name)).isSameAs(newer);
    }
}
