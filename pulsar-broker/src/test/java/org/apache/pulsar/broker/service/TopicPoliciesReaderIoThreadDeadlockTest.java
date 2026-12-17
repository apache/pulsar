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
import io.netty.channel.EventLoop;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.systopic.TopicPoliciesSystemTopicClient;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.client.impl.MultiTopicsReaderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.events.PulsarEvent;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The first read of a topic-policies reader must not block the broker IO thread that owns the internal client's
 * connection to the broker itself.
 *
 * <p>{@link SystemTopicBasedTopicPoliciesService} reads {@code __change_events} through the broker's internal client,
 * which shares the broker's IO event loop group and connects to the broker itself over one pooled connection. The
 * reader callbacks in {@code initPolicesCache} are attached without an executor, and they deserialize the event with
 * {@code Message#getValue()}. For an AVRO event whose schema version the reader has not seen yet, that call blocks
 * in {@code AbstractMultiVersionReader#getSchemaInfoByVersion} on a {@code GetSchema} request sent over the
 * self-connection. When the callback runs on that connection's event loop, the reply can never be read. Since
 * {@code ClientCnx} schedules {@code checkRequestTimeout} on the connection's own event loop, no timeout fails the
 * request either, so the thread and every channel it serves stay blocked until the broker restarts.
 *
 * <p>On a broker the callback lands there when a namespace's {@code __change_events} partitions are split between
 * brokers, a local partition subscribes last (its subscribe response completes the reader on the self-connection's
 * event loop), and a remote partition's event is already queued by then. Two windows of microseconds decide it:
 * <ol>
 *     <li>an event is in the reader's queue when {@code hasMoreEventsAsync()} runs, so
 *     {@code MultiTopicsConsumerImpl#hasMessageAvailableAsync} returns an already completed future and its
 *     {@code whenComplete} callback runs inline;</li>
 *     <li>the internal executor completes {@code readNextAsync()} before {@code thenAccept} is attached, so the
 *     callback runs inline too.</li>
 * </ol>
 * The test holds both windows open instead of waiting for the race: the reader is handed to the service on the
 * self-connection's event loop only once an event is queued, and its first {@code readNextAsync()} returns only once
 * the receive has completed. Everything else is the production path: the service, the internal client, its
 * connection, the schema fetch and the request timeout.
 *
 * <p>The test replaces the broker's {@code topicPoliciesService} and blocks one of its IO threads, so it runs its own
 * broker.
 */
@Test(groups = "broker")
public class TopicPoliciesReaderIoThreadDeadlockTest extends MockedPulsarServiceBaseTest {

    private static final String TENANT = "io-thread-deadlock";
    private static final NamespaceName NAMESPACE = NamespaceName.get(TENANT, "ns");
    private static final NamespaceName OTHER_NAMESPACE = NamespaceName.get(TENANT, "other");
    /** Short, so a request timeout that would release the thread fires many times within the observation. */
    private static final int OPERATION_TIMEOUT_MS = 2_000;
    private static final Duration OBSERVATION = Duration.ofMillis(10L * OPERATION_TIMEOUT_MS);
    private static final Duration SETUP_STEP_TIMEOUT = Duration.ofSeconds(30);

    private ForcedInterleavingTopicPoliciesService service;
    private EventLoop selfConnectionLoop;
    private Thread selfConnectionThread;

    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setSystemTopicEnabled(true);
        // __change_events is auto-created like any other topic, so this gives it 3 partitions, as in production, and
        // the service reads it through a MultiTopicsConsumerImpl.
        conf.setAllowAutoTopicCreationType(TopicType.PARTITIONED);
        conf.setDefaultNumPartitions(3);
        // The internal client is created on first use, so its configuration must be in place before the broker starts.
        conf.getProperties().setProperty("brokerClient_operationTimeoutMs", String.valueOf(OPERATION_TIMEOUT_MS));
        super.internalSetup();

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(TENANT, new TenantInfoImpl(Set.of("role1"), Set.of("test")));
        admin.namespaces().createNamespace(NAMESPACE.toString(), Set.of("test"));
        admin.namespaces().createNamespace(OTHER_NAMESPACE.toString(), Set.of("test"));
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            releaseBlockedSelfConnectionThread();
        } finally {
            if (service != null) {
                service.shutdownWaiter();
            }
            service = null;
            selfConnectionLoop = null;
            selfConnectionThread = null;
            super.internalCleanup();
        }
    }

    @Test(timeOut = 120_000)
    public void testFirstReadDoesNotBlockIoThreadOfSelfConnection() throws Exception {
        final TopicName topicName = TopicName.get("persistent", NAMESPACE, "topic");
        admin.topics().createNonPartitionedTopic(topicName.toString());
        // Writes an AVRO PulsarEvent with a schema version into the namespace's __change_events.
        admin.topicPolicies().setMaxConsumers(topicName.toString(), 5);

        final PulsarClientImpl internalClient = (PulsarClientImpl) pulsar.getClient();
        // The connection BinaryProtoLookupService#getSchema sends GetSchema over: the pooled one to the service URL.
        final ClientCnx selfConnection = internalClient.getCnxPool()
                .getConnection(internalClient.getLookup().resolveHost())
                .get(SETUP_STEP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        selfConnectionLoop = selfConnection.ctx().channel().eventLoop();
        selfConnectionThread = selfConnectionLoop.submit(Thread::currentThread)
                .get(SETUP_STEP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);

        // A cold service and a cold schema cache, as on a broker that has just started and takes over the namespace.
        pulsar.getTopicPoliciesService().close();
        service = new ForcedInterleavingTopicPoliciesService(pulsar, NAMESPACE, selfConnectionLoop);
        pulsar.setTopicPoliciesService(service);
        internalClient.getSchemaProviderLoadingCache().invalidateAll();

        final CompletableFuture<Boolean> init = service.prepareInitPoliciesCacheAsync(NAMESPACE);

        final ForcedInterleavingReader reader = service.forcedReader.get(SETUP_STEP_TIMEOUT.toSeconds(),
                TimeUnit.SECONDS);
        assertThat(reader.subConsumerConnections())
                .describedAs("precondition: every partition of the reader is on the self-connection, so the reader"
                        + " completes on its event loop, as when the last partition to subscribe is local")
                .containsOnly(selfConnection);
        assertThat(reader.hasMoreEventsCalledOn)
                .describedAs("precondition: initPolicesCache asks for more events on the self-connection's thread")
                .succeedsWithin(SETUP_STEP_TIMEOUT)
                .isSameAs(selfConnectionThread);
        reader.firstEventHandedOut.get(SETUP_STEP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        final long handedOutAtNanos = System.nanoTime();

        // AA5's path: another namespace's reader needs lookups and a subscribe over the same self-connection.
        final CompletableFuture<Boolean> otherInit = service.prepareInitPoliciesCacheAsync(OTHER_NAMESPACE);
        final CompletableFuture<Void> probe = new CompletableFuture<>();
        selfConnectionLoop.execute(() -> probe.complete(null));

        assertThat(probe)
                .as(() -> String.format("%s, the event loop of the internal client's connection to the"
                                + " broker itself, has not run a queued task for %d ms (%d times"
                                + " brokerClient_operationTimeoutMs) since the topic-policies reader handed out its"
                                + " first event on it. The policy cache of %s is %s, and that of %s, which needs the"
                                + " same connection, is %s. Stack of the blocked thread:%n%s",
                        selfConnectionThread.getName(), elapsedMillis(handedOutAtNanos),
                        elapsedMillis(handedOutAtNanos) / OPERATION_TIMEOUT_MS, NAMESPACE, state(init),
                        OTHER_NAMESPACE, state(otherInit), stackOf(selfConnectionThread)))
                .succeedsWithin(OBSERVATION);
        assertThat(init)
                .describedAs("the policy cache of %s must initialize", NAMESPACE)
                .succeedsWithin(OBSERVATION);
        assertThat(otherInit)
                .describedAs("the policy cache of %s must initialize", OTHER_NAMESPACE)
                .succeedsWithin(OBSERVATION);
    }

    /**
     * Completes the schema fetch the blocked thread waits on, so the broker can shut down. The blocked
     * {@code getSchemaInfoByVersion} waits on the very future that the topic's {@code MultiVersionSchemaInfoProvider}
     * caches, so failing that future releases the thread at once.
     */
    private void releaseBlockedSelfConnectionThread() throws Exception {
        if (service == null || selfConnectionLoop == null) {
            return;
        }
        final ForcedInterleavingReader reader = service.forcedReader.getNow(null);
        final byte[] schemaVersion = reader == null ? null : reader.firstEventHandedOut.getNow(null);
        if (schemaVersion != null) {
            ((PulsarClientImpl) pulsar.getClient()).getSchemaProviderLoadingCache().asMap().values()
                    .forEach(provider -> provider.getSchemaByVersion(schemaVersion)
                            .completeExceptionally(new IllegalStateException("released by the test cleanup")));
        }
        final CompletableFuture<Void> probe = new CompletableFuture<>();
        selfConnectionLoop.execute(() -> probe.complete(null));
        try {
            probe.get(SETUP_STEP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            // A thread still blocked here would hang the broker shutdown and every test after it in this JVM.
            selfConnectionThread.interrupt();
            throw e;
        }
    }

    private static long elapsedMillis(long sinceNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sinceNanos);
    }

    private static String state(CompletableFuture<?> future) {
        if (!future.isDone()) {
            return "still initializing";
        }
        return future.isCompletedExceptionally() ? "failed" : "initialized";
    }

    private static String stackOf(Thread thread) {
        return Arrays.stream(thread.getStackTrace())
                .map(frame -> "\tat " + frame)
                .collect(Collectors.joining(System.lineSeparator()));
    }

    /**
     * Hands the first reader of one namespace to the service in the state the race produces, on the event loop of
     * the internal client's self-connection.
     */
    private static class ForcedInterleavingTopicPoliciesService extends SystemTopicBasedTopicPoliciesService {

        private final PulsarService pulsar;
        private final NamespaceName forcedNamespace;
        private final EventLoop selfConnectionLoop;
        private final AtomicBoolean armed = new AtomicBoolean(true);
        /** Waits for the first queued event, off the event loop that has to read it. */
        private final ExecutorService waiter = Executors.newSingleThreadExecutor();
        final CompletableFuture<ForcedInterleavingReader> forcedReader = new CompletableFuture<>();

        ForcedInterleavingTopicPoliciesService(PulsarService pulsar, NamespaceName forcedNamespace,
                                               EventLoop selfConnectionLoop) {
            super(pulsar);
            this.pulsar = pulsar;
            this.forcedNamespace = forcedNamespace;
            this.selfConnectionLoop = selfConnectionLoop;
        }

        @Override
        protected CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> createSystemTopicClient(
                NamespaceName namespace) {
            if (!namespace.equals(forcedNamespace) || !armed.compareAndSet(true, false)) {
                return super.createSystemTopicClient(namespace);
            }
            final TopicName eventsTopic = NamespaceEventsSystemTopicFactory.getEventsTopicName(namespace);
            final TopicPoliciesSystemTopicClient systemTopic;
            final CompletableFuture<Reader<PulsarEvent>> clientReader;
            try {
                systemTopic = new TopicPoliciesSystemTopicClient(pulsar.getClient(), eventsTopic);
                // The reader TopicPoliciesSystemTopicClient#newReaderAsyncInternal builds. It is built here because
                // the test has to see its consumer's queue, which the production wrapper does not expose.
                clientReader = pulsar.getClient()
                        .newReader(Schema.AVRO(SchemaDefinition.<PulsarEvent>builder()
                                .withPojo(PulsarEvent.class).build()))
                        .topic(eventsTopic.toString())
                        .subscriptionRolePrefix(SystemTopicNames.SYSTEM_READER_PREFIX)
                        .startMessageId(MessageId.earliest)
                        .readCompacted(true)
                        .poolMessages(true)
                        .createAsync();
            } catch (PulsarServerException e) {
                forcedReader.completeExceptionally(e);
                return CompletableFuture.failedFuture(e);
            }
            return clientReader.thenComposeAsync(created -> {
                assertThat(created)
                        .describedAs("precondition: %s is partitioned", eventsTopic)
                        .isInstanceOf(MultiTopicsReaderImpl.class);
                final MultiTopicsConsumerImpl<PulsarEvent> consumer =
                        ((MultiTopicsReaderImpl<PulsarEvent>) created).getMultiTopicsConsumer();
                // Window 1: the event a remote partition would have delivered is queued before the reader is used.
                Awaitility.await().atMost(SETUP_STEP_TIMEOUT).until(() -> consumer.numMessagesInQueue() > 0);
                final ForcedInterleavingReader reader = new ForcedInterleavingReader(created, consumer, systemTopic);
                forcedReader.complete(reader);
                // The reader completes on the self-connection's event loop, as it does when that connection carries
                // the subscribe response of the last partition, and the service's dependents run inline there.
                return CompletableFuture.<SystemTopicClient.Reader<PulsarEvent>>supplyAsync(() -> reader,
                        selfConnectionLoop);
            }, waiter).whenComplete((reader, e) -> {
                if (e != null) {
                    forcedReader.completeExceptionally(e);
                }
            });
        }

        void shutdownWaiter() {
            waiter.shutdownNow();
        }
    }

    private static class ForcedInterleavingReader implements SystemTopicClient.Reader<PulsarEvent> {

        private final Reader<PulsarEvent> reader;
        private final MultiTopicsConsumerImpl<PulsarEvent> consumer;
        private final SystemTopicClient<PulsarEvent> systemTopic;
        final CompletableFuture<Thread> hasMoreEventsCalledOn = new CompletableFuture<>();
        /** Completed with the first event's schema version just before that event is handed to the service. */
        final CompletableFuture<byte[]> firstEventHandedOut = new CompletableFuture<>();

        ForcedInterleavingReader(Reader<PulsarEvent> reader, MultiTopicsConsumerImpl<PulsarEvent> consumer,
                                 SystemTopicClient<PulsarEvent> systemTopic) {
            this.reader = reader;
            this.consumer = consumer;
            this.systemTopic = systemTopic;
        }

        Set<ClientCnx> subConsumerConnections() {
            return consumer.getConsumers().stream().map(ConsumerImpl::getClientCnx).collect(Collectors.toSet());
        }

        @Override
        public Message<PulsarEvent> readNext() throws PulsarClientException {
            return reader.readNext();
        }

        @Override
        public CompletableFuture<Message<PulsarEvent>> readNextAsync() {
            final CompletableFuture<Message<PulsarEvent>> next = reader.readNextAsync();
            if (firstEventHandedOut.isDone()) {
                return next;
            }
            // Window 2: the internal executor completes the receive from the queue before the service attaches its
            // callback. Waiting here does not need the calling thread, so it holds even on the self-connection's.
            try {
                final Message<PulsarEvent> event = next.get(SETUP_STEP_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                firstEventHandedOut.complete(event.getSchemaVersion());
            } catch (Exception e) {
                firstEventHandedOut.completeExceptionally(e);
            }
            return next;
        }

        @Override
        public boolean hasMoreEvents() throws PulsarClientException {
            return reader.hasMessageAvailable();
        }

        @Override
        public CompletableFuture<Boolean> hasMoreEventsAsync() {
            hasMoreEventsCalledOn.complete(Thread.currentThread());
            return reader.hasMessageAvailableAsync();
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return reader.closeAsync();
        }

        @Override
        public SystemTopicClient<PulsarEvent> getSystemTopic() {
            return systemTopic;
        }
    }
}
