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
package org.apache.pulsar.client.impl.v5;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBuf;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.ChunkingPolicy;
import org.apache.pulsar.client.api.v5.config.ProcessingTimeoutPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.ScalableTopicsWatcherSession;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * How a namespace consumer attaches the topics of its matching set when attaching one doesn't simply
 * succeed.
 * <ul>
 *   <li>a topic whose first attach fails is retried in the background and attached once it succeeds,
 *       including a topic of the initial snapshot;</li>
 *   <li>a topic that leaves the matching set while it is being attached, because its properties stop
 *       matching the filter or because it is deleted, is not attached once the attach completes, and is
 *       not retried;</li>
 *   <li>a stream subscribe that times out after the consumer closes or the topic leaves the matching
 *       set leaves no member holding segments on the broker;</li>
 *   <li>messages of a topic that is still being attached can be acknowledged.</li>
 * </ul>
 *
 * <p>The tests inject faults into the controller and segment subscriptions of the underlying v4 client.
 */
public class V5NamespaceConsumerTopicAttachTest extends V5ClientBaseTest {

    /**
     * A v4 client that fails the next segment subscription to the topics the test picks, or holds them back
     * until the test allows them. It records the segment subscriptions and lookups of each scalable topic,
     * and keeps the namespace watchers registered on its connections.
     */
    @CustomLog
    private static final class FaultyClient extends PulsarClientImpl {

        private final List<ScalableTopicsWatcher> watchers;
        private final Set<String> failingTopics = ConcurrentHashMap.newKeySet();
        private final Set<String> heldTopics = ConcurrentHashMap.newKeySet();
        private final Set<String> topicsWithHeldSegment = ConcurrentHashMap.newKeySet();
        private volatile CompletableFuture<Void> attachAllowed = new CompletableFuture<>();
        private final Map<String, AtomicInteger> attachRequests = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> settledAttaches = new ConcurrentHashMap<>();
        private final Map<String, List<Consumer<?>>> segmentConsumers = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> lookups = new ConcurrentHashMap<>();

        static FaultyClient create(String serviceUrl, boolean transactions, CompletableFuture<Void> deliverAssignment)
                throws Exception {
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setEnableTransaction(transactions);
            conf.setServiceUrl(serviceUrl);
            conf.setStatsIntervalSeconds(0);
            EventLoopGroup eventLoopGroup =
                    EventLoopUtil.newEventLoopGroup(1, false, new DefaultThreadFactory("faulty-client-io"));
            List<ScalableTopicsWatcher> watchers = new CopyOnWriteArrayList<>();
            ConnectionPool connectionPool = new ConnectionPool(InstrumentProvider.NOOP, conf, eventLoopGroup,
                    () -> new ClientCnx(InstrumentProvider.NOOP, conf, eventLoopGroup) {
                        @Override
                        public <T> CompletableFuture<T> sendScalableSessionRequest(ByteBuf request, long requestId) {
                            return super.<T>sendScalableSessionRequest(request, requestId)
                                    .thenCompose(response -> response instanceof ScalableConsumerAssignment
                                            ? deliverAssignment.thenApply(__ -> response)
                                            : CompletableFuture.completedFuture(response));
                        }

                        @Override
                        public void registerScalableTopicsWatcher(long watchId,
                                                                  ScalableTopicsWatcherSession watcher) {
                            watchers.add((ScalableTopicsWatcher) watcher);
                            super.registerScalableTopicsWatcher(watchId, watcher);
                        }
                    }, null);
            return new FaultyClient(conf, eventLoopGroup, connectionPool, watchers);
        }

        private FaultyClient(ClientConfigurationData conf, EventLoopGroup eventLoopGroup,
                             ConnectionPool connectionPool, List<ScalableTopicsWatcher> watchers)
                throws Exception {
            super(conf, eventLoopGroup, connectionPool);
            this.watchers = watchers;
        }

        void failNextAttach(String topic) {
            failingTopics.add(topic);
        }

        void hold(String topic) {
            heldTopics.add(topic);
        }

        /** Hold back only the subscription to segment 1 of the topic. */
        void holdSegment1(String topic) {
            topicsWithHeldSegment.add(topic);
        }

        void allowAttach() {
            attachAllowed.complete(null);
        }

        /** Fail the segment subscriptions held back so far, and any later one to a held topic. */
        void failHeldAttaches() {
            attachAllowed.completeExceptionally(
                    new PulsarClientException.ConnectException("Injected segment subscribe failure"));
        }

        /** Fail the segment subscriptions held back so far, and hold back later ones. */
        void failHeldAttachesOnce() {
            CompletableFuture<Void> held = attachAllowed;
            attachAllowed = new CompletableFuture<>();
            held.completeExceptionally(
                    new PulsarClientException.ConnectException("Injected segment subscribe failure"));
        }

        /** Close the consumer of segment 0 only, as when a failed attempt is about to close its consumers. */
        void closeSegment0(String topic) throws Exception {
            segmentConsumers.get(topic).get(0).close();
        }

        /** How many segment subscriptions to the topic were requested, whether held, failed or not. */
        int attachRequests(String topic) {
            return count(attachRequests, topic);
        }

        /** How many segment subscriptions to the topic completed, successfully or not. */
        int settledAttaches(String topic) {
            return count(settledAttaches, topic);
        }

        /** How many times the client looked up the scalable topic. */
        int lookups(String topic) {
            return count(lookups, topic);
        }

        /** The scalable topics with a segment subscription still open. */
        Set<String> attachedTopics() {
            Set<String> attached = new HashSet<>();
            segmentConsumers.forEach((topic, consumers) -> {
                if (consumers.stream().anyMatch(Consumer::isConnected)) {
                    attached.add(topic);
                }
            });
            return attached;
        }

        /** The watcher of the namespace consumer: the only one this client opens. */
        ScalableTopicsWatcher watcher() {
            Awaitility.await().until(() -> !watchers.isEmpty());
            return watchers.get(0);
        }

        private static int count(Map<String, AtomicInteger> counters, String topic) {
            AtomicInteger counter = counters.get(topic);
            return counter == null ? 0 : counter.get();
        }

        private static void increment(Map<String, AtomicInteger> counters, String topic) {
            counters.computeIfAbsent(topic, __ -> new AtomicInteger()).incrementAndGet();
        }

        // The v4 Schema is qualified: the V5 one is imported.
        @Override
        public <T> CompletableFuture<Consumer<T>> subscribeSegmentAsync(
                ConsumerConfigurationData<T> conf, org.apache.pulsar.client.api.Schema<T> schema) {
            String topic = SegmentTopicName.getParentTopicName(TopicName.get(conf.getSingleTopic())).toString();
            increment(attachRequests, topic);
            CompletableFuture<Consumer<T>> attach;
            if (failingTopics.remove(topic)) {
                attach = CompletableFuture.failedFuture(
                        new PulsarClientException.ConnectException("Injected segment subscribe failure"));
            } else {
                boolean held = heldTopics.contains(topic)
                        || topicsWithHeldSegment.contains(topic) && conf.getSingleTopic().endsWith("-1");
                CompletableFuture<Void> allowed = held ? attachAllowed : CompletableFuture.completedFuture(null);
                attach = allowed.thenCompose(__ -> super.subscribeSegmentAsync(conf, schema))
                        .thenApply(consumer -> {
                            segmentConsumers.computeIfAbsent(topic, __ -> new CopyOnWriteArrayList<>())
                                    .add(consumer);
                            return consumer;
                        });
            }
            return attach.whenComplete((__, ___) -> increment(settledAttaches, topic));
        }

        @Override
        public CompletableFuture<ClientCnx> getConnection(String topic) {
            increment(lookups, topic);
            return super.getConnection(topic);
        }

        // The connection pool and its I/O threads were passed in, so the client doesn't close them.
        @Override
        public CompletableFuture<Void> closeAsync() {
            return super.closeAsync().whenComplete((__, ___) -> {
                try {
                    getCnxPool().close();
                } catch (Exception e) {
                    log.warn().exception(e).log("Failed to close the connection pool");
                }
                eventLoopGroup.shutdownGracefully();
            });
        }
    }

    @Test
    public void testQueueConsumerRetriesTopicWhoseFirstAttachFailed() throws Exception {
        String healthy = newScalableTopic(1);
        String failing = newScalableTopic(1);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        faulty.failNextAttach(failing);

        @Cleanup
        QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        Awaitility.await().untilAsserted(() ->
                assertThat(((MultiTopicQueueConsumer<String>) consumer).attachedTopicsForTesting())
                        .as("topics the consumer is attached to")
                        .containsExactlyInAnyOrder(healthy, failing));
        send(failing, "after-failed-attach");
        Message<String> msg = consumer.receive(Duration.ofSeconds(10));
        assertThat(msg).as("message sent to the topic whose first attach failed").isNotNull();
        assertThat(msg.value()).isEqualTo("after-failed-attach");
    }

    @Test
    public void testStreamConsumerRetriesTopicWhoseFirstAttachFailed() throws Exception {
        String healthy = newScalableTopic(1);
        String failing = newScalableTopic(1);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        faulty.failNextAttach(failing);

        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        Awaitility.await().untilAsserted(() ->
                assertThat(faulty.attachedTopics())
                        .as("topics the consumer is attached to")
                        .containsExactlyInAnyOrder(healthy, failing));
        send(failing, "after-failed-attach");
        Message<String> msg = consumer.receive(Duration.ofSeconds(10));
        assertThat(msg).as("message sent to the topic whose first attach failed").isNotNull();
        assertThat(msg.value()).isEqualTo("after-failed-attach");
    }

    @Test
    public void testStreamConsumerLeavesNoMemberWhenSubscribeTimesOutAfterClose() throws Exception {
        CompletableFuture<Void> deliverAssignment = new CompletableFuture<>();
        PulsarClientV5 client = newFaultyClient(false, deliverAssignment);
        String topic;
        try (StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("sub")
                .consumerName("c1")
                .subscribe()) {
            topic = newTopicWithPendingAssignment(Map.of());
        } finally {
            // The namespace consumer is closed, so no retry will take over the registration.
            deliverAssignment.completeExceptionally(new PulsarClientException.TimeoutException("Subscribe timed out"));
        }
        awaitNoMembers(topic);
    }

    @Test
    public void testStreamConsumerLeavesNoMemberWhenSubscribeTimesOutAfterTopicLeavesFilter() throws Exception {
        Map<String, String> filter = Map.of("team", "a");
        CompletableFuture<Void> deliverAssignment = new CompletableFuture<>();
        PulsarClientV5 client = newFaultyClient(false, deliverAssignment);
        FaultyClient faulty = (FaultyClient) client.v4Client();
        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace(), filter)
                .subscriptionName("sub")
                .consumerName("c1")
                .subscribe();

        String topic;
        try {
            topic = newTopicWithPendingAssignment(filter);
            setProperties(topic, Map.of("team", "b"));
            awaitRemovedFromMatchingSet(faulty, topic);
        } finally {
            // Run after the watcher has notified the consumer on the client's single I/O thread.
            faulty.eventLoopGroup().next().execute(() -> deliverAssignment.completeExceptionally(
                    new PulsarClientException.TimeoutException("Subscribe timed out")));
        }
        awaitNoMembers(topic);
    }

    @Test
    public void testQueueConsumerDropsTopicThatLeftTheFilterWhileAttaching() throws Exception {
        Map<String, String> filter = Map.of("team", "a");
        String kept = newScalableTopic(filter);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        @Cleanup
        QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string())
                .namespace(getNamespace(), filter)
                .subscriptionName("sub")
                .subscribe();
        MultiTopicQueueConsumer<String> namespaceConsumer = (MultiTopicQueueConsumer<String>) consumer;

        String leaving = holdAttachOfNewTopic(faulty, filter);
        setProperties(leaving, Map.of("team", "b"));
        awaitRemovedFromMatchingSet(faulty, leaving);
        faulty.allowAttach();
        Awaitility.await().until(() -> faulty.settledAttaches(leaving) > 0);

        Awaitility.await().atMost(15, SECONDS).during(3, SECONDS).untilAsserted(() -> {
            assertThat(namespaceConsumer.attachedTopicsForTesting())
                    .as("topics the consumer is attached to")
                    .containsExactly(kept);
            assertThat(faulty.attachedTopics())
                    .as("topics with a segment subscription open")
                    .containsExactly(kept);
        });
    }

    @Test
    public void testStreamConsumerDropsTopicThatLeftTheFilterWhileAttaching() throws Exception {
        Map<String, String> filter = Map.of("team", "a");
        String kept = newScalableTopic(filter);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace(), filter)
                .subscriptionName("sub")
                .subscribe();

        String leaving = holdAttachOfNewTopic(faulty, filter);
        setProperties(leaving, Map.of("team", "b"));
        awaitRemovedFromMatchingSet(faulty, leaving);
        faulty.allowAttach();
        Awaitility.await().until(() -> faulty.settledAttaches(leaving) > 0);

        Awaitility.await().atMost(15, SECONDS).during(3, SECONDS).untilAsserted(() ->
                assertThat(faulty.attachedTopics())
                        .as("topics with a segment subscription open")
                        .containsExactly(kept));
    }

    @Test
    public void testQueueConsumerStopsAttachingTopicDeletedWhileAttaching() throws Exception {
        String kept = newScalableTopic(1);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        @Cleanup
        QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("sub")
                .subscribe();
        MultiTopicQueueConsumer<String> namespaceConsumer = (MultiTopicQueueConsumer<String>) consumer;

        String deleted = holdAttachOfNewTopic(faulty, Map.of());
        admin.scalableTopics().deleteScalableTopic(deleted, true);
        awaitRemovedFromMatchingSet(faulty, deleted);
        int lookupsAtRemoval = faulty.lookups(deleted);
        faulty.allowAttach();
        Awaitility.await().until(() -> faulty.settledAttaches(deleted) > 0);

        Awaitility.await().atMost(15, SECONDS).during(3, SECONDS).untilAsserted(() -> {
            assertThat(faulty.lookups(deleted))
                    .as("lookups of the deleted topic since it was removed")
                    .isEqualTo(lookupsAtRemoval);
            assertThat(namespaceConsumer.attachedTopicsForTesting())
                    .as("topics the consumer is attached to")
                    .containsExactly(kept);
            assertThat(faulty.attachedTopics())
                    .as("topics with a segment subscription open")
                    .containsExactly(kept);
        });
        assertThatThrownBy(() -> admin.scalableTopics().getMetadata(deleted))
                .as("the deleted topic stays deleted")
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
    }

    @Test
    public void testStreamConsumerDoesNotRetryTopicThatLeftTheFilterWhileAttaching() throws Exception {
        Map<String, String> filter = Map.of("team", "a");
        String kept = newScalableTopic(filter);
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace(), filter)
                .subscriptionName("sub")
                .subscribe();

        String leaving = holdAttachOfNewTopic(faulty, filter);
        setProperties(leaving, Map.of("team", "b"));
        awaitRemovedFromMatchingSet(faulty, leaving);
        int lookupsAtRemoval = faulty.lookups(leaving);
        faulty.failHeldAttaches();
        Awaitility.await().until(() -> faulty.settledAttaches(leaving) > 0);

        Awaitility.await().atMost(15, SECONDS).during(3, SECONDS).untilAsserted(() -> {
            assertThat(faulty.lookups(leaving))
                    .as("lookups of the topic since it left the matching set")
                    .isEqualTo(lookupsAtRemoval);
            assertThat(faulty.attachedTopics())
                    .as("topics with a segment subscription open")
                    .containsExactly(kept);
        });
    }

    /** The messages of a segment are delivered while another segment of the topic is still being subscribed. */
    @Test
    public void testQueueConsumerAcknowledgesWhileTheTopicIsBeingAttached() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);

        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.acknowledge(msg.id());
        }
        assertNotAttached(consumer, topic);
        faulty.allowAttach();
        // Not acknowledged.
        receiveExactly(consumer, sent.get(1));
        awaitAttached(consumer, topic);
        consumer.close();

        assertRedeliveredToNewConsumer(topic, sent.get(1));
    }

    @Test
    public void testQueueConsumerNegativelyAcknowledgesWhileTheTopicIsBeingAttached() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);

        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.negativeAcknowledge(msg.id());
        }
        // Only passed on once the topic is attached: the consumer of a failed attempt must not get it.
        assertThat(consumer.receive(Duration.ofSeconds(1))).isNull();
        assertNotAttached(consumer, topic);
        faulty.allowAttach();

        Set<String> all = new HashSet<>(sent.get(0));
        all.addAll(sent.get(1));
        receiveExactly(consumer, all);
    }

    /** A message can be redelivered while the topic is being attached, after the processing timeout. */
    @Test
    public void testQueueConsumerKeepsOneNegativeAckForAMessageRedeliveredWhileTheTopicIsBeingAttached()
            throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = track(newNamespaceQueueConsumerBuilder(client, Duration.ofMillis(100))
                .processingTimeout(ProcessingTimeoutPolicy.of(Duration.ofSeconds(1)))
                .subscribe());
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);

        Map<String, Integer> deliveries = new HashMap<>();
        while (deliveries.size() < sent.get(0).size() || deliveries.containsValue(1)) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(10));
            assertThat(msg).as("message, after %s", deliveries).isNotNull();
            deliveries.merge(msg.value(), 1, Integer::sum);
            consumer.negativeAcknowledge(msg.id());
        }
        assertThat(deliveries.keySet()).isEqualTo(sent.get(0));
        var attempt = ((MultiTopicQueueConsumer<String>) consumer).attachAttemptForTesting(topic);
        assertThat(attempt.waitingNegativeAcks()).as("negative acks kept").isEqualTo(sent.get(0).size());

        faulty.allowAttach();
        awaitAttached(consumer, topic);
        Awaitility.await().untilAsserted(() ->
                assertThat(attempt.waitingNegativeAcks()).as("negative acks kept").isZero());
    }

    /** The messages are redelivered because the failed attempt closes its consumer, and only once. */
    @Test
    public void testQueueConsumerDropsNegativeAcksOfAFailedAttachAttempt() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.negativeAcknowledge(msg.id());
        }
        var attempt = ((MultiTopicQueueConsumer<String>) consumer).attachAttemptForTesting(topic);
        assertThat(attempt.waitingNegativeAcks()).as("negative acks kept").isEqualTo(sent.get(0).size());

        faulty.failHeldAttachesOnce();
        receiveExactly(consumer, sent.get(0));
        assertNotAttached(consumer, topic);
        assertThat(attempt.waitingNegativeAcks()).as("negative acks kept for the failed attempt").isZero();
        assertThat(((MultiTopicQueueConsumer<String>) consumer).attachAttemptForTesting(topic))
                .as("the next attempt")
                .isNotSameAs(attempt)
                .satisfies(next -> assertThat(next.waitingNegativeAcks()).as("negative acks kept").isZero());
        faulty.allowAttach();
        receiveExactly(consumer, sent.get(1));
        awaitAttached(consumer, topic);
    }

    /**
     * An attempt closes its consumer when it fails. The acks sent before that count, and the next attempt takes the
     * ack of a message that the failed one delivered.
     */
    @Test
    public void testQueueConsumerAcknowledgesMessagesOfAFailedAttachAttempt() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        List<Message<String>> received = receiveExactly(consumer, sent.get(0));
        Message<String> first = received.get(0);
        received.stream().skip(1).forEach(msg -> consumer.acknowledge(msg.id()));

        faulty.failHeldAttachesOnce();
        receiveExactly(consumer, Set.of(first.value()));
        assertThat(faulty.attachRequests(topic)).as("segment subscriptions of two attempts").isEqualTo(4);
        assertNotAttached(consumer, topic);
        consumer.acknowledge(first.id());

        faulty.allowAttach();
        receiveExactly(consumer, sent.get(1));
        awaitAttached(consumer, topic);
        consumer.close();
        assertRedeliveredToNewConsumer(topic, sent.get(1));
    }

    /**
     * The next attempt's consumer doesn't know the chunks of a message that the failed one delivered. Acknowledging
     * only the last chunk would leave a message that can't be assembled again.
     */
    @Test
    public void testQueueConsumerDoesNotAcknowledgeAPartOfAChunkedMessageOfAFailedAttachAttempt() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        // Without grouping, so that an ack would get to the broker before the next attempt has the whole message.
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client, Duration.ZERO);
        String topic = newTopicWithHeldSegment1(faulty);
        String value = sendChunkedMessageToSegment0(topic);
        Message<String> msg = receiveExactly(consumer, Set.of(value)).get(0);
        assertThat(((MessageIdAdv) ((MessageIdV5) msg.id()).v4MessageId()).getFirstChunkMessageId())
                .as("first chunk")
                .isNotNull();

        // The next attempt doesn't get the message before the ack.
        faulty.hold(topic);
        faulty.failHeldAttachesOnce();
        Awaitility.await().until(() -> faulty.attachRequests(topic) == 4);
        consumer.acknowledge(msg.id());
        consumer.negativeAcknowledge(msg.id());
        faulty.allowAttach();

        // Dropped, so the whole message comes again, and can be acknowledged.
        Message<String> redelivered = receiveExactly(consumer, Set.of(value)).get(0);
        awaitAttached(consumer, topic);
        consumer.acknowledge(redelivered.id());
        // Every chunk of it.
        Awaitility.await().untilAsserted(() ->
                assertThat(admin.scalableTopics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog())
                        .as("backlog of the subscription")
                        .isZero());
    }

    @Test
    public void testQueueConsumerClosedWhileTheTopicIsBeingAttachedClosesAllSegments() throws Exception {
        PulsarClientV5 client = newFaultyClient();
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.acknowledge(msg.id());
        }
        assertNotAttached(consumer, topic);

        consumer.close();
        faulty.allowAttach();
        Awaitility.await().until(() -> faulty.settledAttaches(topic) == 2);

        Awaitility.await().atMost(15, SECONDS).during(3, SECONDS).untilAsserted(() ->
                assertThat(faulty.attachedTopics()).as("topics with a segment subscription open").isEmpty());
        assertRedeliveredToNewConsumer(topic, sent.get(1));
    }

    /** The acks count although the attempt that delivered the messages closes its consumer before the commit. */
    @Test
    public void testQueueConsumerAcknowledgesInACommittedTransactionDuringAFailedAttachAttempt() throws Exception {
        PulsarClientV5 client = newFaultyClient(true);
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        Transaction txn = client.newTransaction();
        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.acknowledge(msg.id(), txn);
        }
        awaitAcknowledged(txn);

        faulty.failHeldAttachesOnce();
        Awaitility.await().until(() -> faulty.attachRequests(topic) == 4);
        txn.commit();
        faulty.allowAttach();
        receiveExactly(consumer, sent.get(1));
        awaitAttached(consumer, topic);
        consumer.close();
        assertRedeliveredToNewConsumer(topic, sent.get(1));
    }

    /** The messages come again although the consumer that acknowledged them is closed. */
    @Test
    public void testQueueConsumerAcknowledgesInAnAbortedTransactionDuringAFailedAttachAttempt() throws Exception {
        PulsarClientV5 client = newFaultyClient(true);
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        Transaction txn = client.newTransaction();
        for (Message<String> msg : receiveExactly(consumer, sent.get(0))) {
            consumer.acknowledge(msg.id(), txn);
        }
        awaitAcknowledged(txn);

        // The next attempt subscribes only after the abort.
        faulty.hold(topic);
        faulty.failHeldAttachesOnce();
        Awaitility.await().until(() -> faulty.attachRequests(topic) == 4);
        txn.abort();
        faulty.allowAttach();

        Set<String> all = new HashSet<>(sent.get(0));
        all.addAll(sent.get(1));
        receiveExactly(consumer, all);
    }

    /**
     * An ack in a transaction isn't kept for a segment that the next attempt has yet to subscribe to: the transaction
     * could end before. The message comes again, and can be acknowledged in the same transaction.
     */
    @Test
    public void testQueueConsumerDropsAcksInATransactionBeforeTheNextAttachAttemptSubscribed() throws Exception {
        PulsarClientV5 client = newFaultyClient(true);
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        List<Message<String>> received = receiveExactly(consumer, sent.get(0));
        Transaction txn = client.newTransaction();

        faulty.hold(topic);
        faulty.failHeldAttachesOnce();
        Awaitility.await().until(() -> faulty.attachRequests(topic) == 4);
        received.forEach(msg -> consumer.acknowledge(msg.id(), txn));
        faulty.allowAttach();

        Set<String> all = new HashSet<>(sent.get(0));
        all.addAll(sent.get(1));
        List<Message<String>> receivedAgain = receiveExactly(consumer, all);
        awaitAttached(consumer, topic);
        receivedAgain.forEach(msg -> consumer.acknowledge(msg.id(), txn));
        txn.commit();
        consumer.close();
        assertRedeliveredToNewConsumer(topic, Set.of());
    }

    /** The commit must not succeed without an ack that the segment's consumer refused. */
    @Test
    public void testQueueConsumerFailsTheCommitIfTheFailedAttachAttemptClosedTheSegmentBeforeTheAck()
            throws Exception {
        PulsarClientV5 client = newFaultyClient(true);
        FaultyClient faulty = (FaultyClient) client.v4Client();
        QueueConsumer<String> consumer = newNamespaceQueueConsumer(client);
        String topic = newTopicWithHeldSegment1(faulty);
        List<Set<String>> sent = sendToBothSegments(topic);
        List<Message<String>> received = receiveExactly(consumer, sent.get(0));
        Transaction txn = client.newTransaction();
        consumer.acknowledge(received.get(0).id(), txn);
        awaitAcknowledged(txn);

        faulty.closeSegment0(topic);
        received.stream().skip(1).forEach(msg -> consumer.acknowledge(msg.id(), txn));
        assertThatThrownBy(() -> txn.async().commit().get(10, SECONDS))
                .hasRootCauseInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);

        // Aborted as a whole: every message comes again.
        faulty.failHeldAttachesOnce();
        receiveExactly(consumer, sent.get(0));
        faulty.allowAttach();
        receiveExactly(consumer, sent.get(1));
        awaitAttached(consumer, topic);
    }

    // --- Helpers ---

    private QueueConsumer<String> newNamespaceQueueConsumer(PulsarClientV5 client) throws Exception {
        return newNamespaceQueueConsumer(client, Duration.ofMillis(100));
    }

    private QueueConsumer<String> newNamespaceQueueConsumer(PulsarClientV5 client, Duration ackGroupTime)
            throws Exception {
        return track(newNamespaceQueueConsumerBuilder(client, ackGroupTime).subscribe());
    }

    private QueueConsumerBuilder<String> newNamespaceQueueConsumerBuilder(PulsarClientV5 client,
                                                                          Duration ackGroupTime) {
        return client.newQueueConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .acknowledgmentGroupTime(ackGroupTime)
                .negativeAckRedeliveryBackoff(BackoffPolicy.exponential(
                        Duration.ofMillis(200), Duration.ofMillis(200)));
    }

    /**
     * Create a topic with two segments in the consumer's matching set, and wait until the consumer has subscribed to
     * segment 0 and is held back at segment 1.
     */
    private String newTopicWithHeldSegment1(FaultyClient faulty) throws Exception {
        String topic = newScalableTopicName();
        faulty.holdSegment1(topic);
        admin.scalableTopics().createScalableTopic(topic, 2);
        Awaitility.await().until(() -> faulty.attachRequests(topic) == 2 && faulty.attachedTopics().contains(topic));
        return topic;
    }

    /** Send messages to a topic with two segments. Returns the values that each segment got. */
    private List<Set<String>> sendToBothSegments(String topic) throws Exception {
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        List<Set<String>> sent = List.of(new HashSet<>(), new HashSet<>());
        for (int i = 0; i < 20; i++) {
            MessageIdV5 id = (MessageIdV5) producer.newMessage().key("key-" + i).value("value-" + i).send();
            sent.get((int) id.segmentId()).add("value-" + i);
        }
        assertThat(sent).allSatisfy(values -> assertThat(values).hasSizeGreaterThan(1));
        return sent;
    }

    /** Send a message of several chunks to segment 0 of a topic with two segments. */
    private String sendChunkedMessageToSegment0(String topic) throws Exception {
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .batchingPolicy(BatchingPolicy.ofDisabled())
                .chunkingPolicy(ChunkingPolicy.builder().enabled(true).chunkSize(100).build())
                .create();
        String value = "x".repeat(1000);
        MessageIdV5 id = (MessageIdV5) producer.newMessage().key("key-3").value(value).send();
        assertThat(id.segmentId()).isZero();
        return value;
    }

    /** Receive one message for each of these values, and check that no other message comes. */
    private static List<Message<String>> receiveExactly(QueueConsumer<String> consumer, Set<String> values)
            throws Exception {
        List<Message<String>> received = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(10));
            assertThat(msg).as("message %s of %s", i + 1, values.size()).isNotNull();
            received.add(msg);
        }
        Message<String> other = consumer.receive(Duration.ofSeconds(1));
        assertThat(other == null ? null : other.value()).as("another message").isNull();
        assertThat(received.stream().map(Message::value)).containsExactlyInAnyOrderElementsOf(values);
        return received;
    }

    private static void assertNotAttached(QueueConsumer<String> consumer, String topic) {
        assertThat(((MultiTopicQueueConsumer<String>) consumer).attachedTopicsForTesting())
                .as("topics the consumer is attached to")
                .doesNotContain(topic);
    }

    private static void awaitAttached(QueueConsumer<String> consumer, String topic) {
        Awaitility.await().untilAsserted(() ->
                assertThat(((MultiTopicQueueConsumer<String>) consumer).attachedTopicsForTesting())
                        .as("topics the consumer is attached to")
                        .contains(topic));
    }

    /** A new consumer of the subscription gets the messages that weren't acknowledged. */
    private void assertRedeliveredToNewConsumer(String topic, Set<String> values) throws Exception {
        @Cleanup
        QueueConsumer<String> next = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        receiveExactly(next, values);
    }

    private PulsarClientV5 newFaultyClient() throws Exception {
        return newFaultyClient(false);
    }

    private PulsarClientV5 newFaultyClient(boolean transactions) throws Exception {
        return newFaultyClient(transactions, CompletableFuture.completedFuture(null));
    }

    private PulsarClientV5 newFaultyClient(boolean transactions, CompletableFuture<Void> deliverAssignment)
            throws Exception {
        return track(new PulsarClientV5(FaultyClient.create(getBrokerServiceUrl(), transactions, deliverAssignment),
                "faulty-client", transactions ? Duration.ofMinutes(2) : null));
    }

    /** Wait for the broker's answer to the acks in the transaction. */
    private static void awaitAcknowledged(Transaction txn) throws Exception {
        ((TransactionImpl) ((TransactionV5) txn).v4Transaction()).getOpFuture().get(30, SECONDS);
    }

    private String newScalableTopicName() {
        return "topic://" + getNamespace() + "/scalable-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private String newScalableTopic(Map<String, String> properties) throws Exception {
        String topic = newScalableTopicName();
        admin.scalableTopics().createScalableTopic(topic, 1, properties);
        return topic;
    }

    /** Wait for the broker to assign both segments while the client holds back the subscribe response. */
    private String newTopicWithPendingAssignment(Map<String, String> properties) throws Exception {
        String topic = newScalableTopicName();
        admin.scalableTopics().createScalableTopic(topic, 2, properties);
        Awaitility.await().untilAsserted(() -> {
            var sub = admin.scalableTopics().getStats(topic).getSubscriptions().get("sub");
            assertThat(sub).isNotNull();
            assertThat(sub.getConsumers()).singleElement()
                    .satisfies(member -> assertThat(member.getSegmentIds()).hasSize(2));
        });
        return topic;
    }

    private void awaitNoMembers(String topic) {
        Awaitility.await().untilAsserted(() -> {
            var sub = admin.scalableTopics().getStats(topic).getSubscriptions().get("sub");
            assertThat(sub == null ? List.of() : sub.getConsumers())
                    .as("members left by the timed-out subscribe").isEmpty();
        });
    }

    /**
     * Create a topic in the consumer's matching set while holding back its segment subscriptions, and wait
     * until the consumer is attaching it.
     */
    private String holdAttachOfNewTopic(FaultyClient faulty, Map<String, String> properties) throws Exception {
        String topic = newScalableTopicName();
        faulty.hold(topic);
        admin.scalableTopics().createScalableTopic(topic, 1, properties);
        Awaitility.await().until(() -> faulty.attachRequests(topic) > 0);
        return topic;
    }

    /** The admin API can't change the properties of a scalable topic: change its metadata directly. */
    private void setProperties(String topic, Map<String, String> properties) throws Exception {
        getPulsar().getPulsarResources().getScalableTopicResources()
                .updateScalableTopicAsync(TopicName.get(topic), metadata -> {
                    metadata.setProperties(properties);
                    return metadata;
                })
                .get(30, SECONDS);
    }

    /** Wait until the consumer's watcher has received the removal of the topic from the matching set. */
    private static void awaitRemovedFromMatchingSet(FaultyClient faulty, String topic) {
        ScalableTopicsWatcher watcher = faulty.watcher();
        Awaitility.await().until(() -> !watcher.currentSetForTesting().contains(topic));
    }

    private void send(String topic, String value) throws Exception {
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();
        producer.newMessage()
                .value(value)
                .send();
    }
}
