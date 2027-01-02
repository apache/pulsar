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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandWatchScalableTopicsUpdate;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A metadata store that was disconnected doesn't deliver the notifications of the changes made
 * meanwhile. Once it has reconnected, a namespace watch session must list the topics again and send
 * the client what it missed, without undoing the events it handles while the listing is in flight.
 */
public class ScalableTopicsWatcherSessionReconnectTest {

    private static final NamespaceName NAMESPACE = NamespaceName.get("tenant/ns");
    private static final TopicName KEPT = TopicName.get("topic://tenant/ns/kept");
    private static final TopicName DELETED = TopicName.get("topic://tenant/ns/deleted");
    private static final TopicName CREATED = TopicName.get("topic://tenant/ns/created");

    private DisconnectableMetadataStore store;
    private HeldResources resources;
    private ServerCnx cnx;
    private ScheduledExecutorService scheduler;
    private ScalableTopicsWatcherSession session;
    /** The flushes and retries the session scheduled: they run only in {@link #runScheduled()}. */
    private final Queue<Runnable> scheduled = new ConcurrentLinkedQueue<>();
    private volatile ScheduledFuture<?> lastScheduledFuture;
    /** What the store changed, also while disconnected: the session has handled it, or has missed it. */
    private final Queue<Notification> notifications = new ConcurrentLinkedQueue<>();
    /** The session events the session has handled. */
    private final Queue<SessionEvent> sessionEvents = new ConcurrentLinkedQueue<>();
    /** The topic set a client applying the session's Snapshot / Diff frames would hold. */
    private final Set<String> clientView = ConcurrentHashMap.newKeySet();

    @BeforeMethod
    public void setUp() throws Exception {
        scheduled.clear();
        notifications.clear();
        sessionEvents.clear();
        clientView.clear();
        store = new DisconnectableMetadataStore();
        resources = new HeldResources(store);
        // Registered after the listeners of the resources, which the store calls first.
        store.registerObserver(notifications::add);
        store.registerCancellableSessionListener(sessionEvents::add);

        cnx = mock(ServerCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.writeAndFlush(any())).thenAnswer(invocation -> {
            applyFrame(invocation.getArgument(0));
            return new DefaultChannelPromise(mock(Channel.class), ImmediateEventExecutor.INSTANCE).setSuccess();
        });
        scheduler = mock(ScheduledExecutorService.class);
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            lastScheduledFuture = mock(ScheduledFuture.class);
            scheduled.add(invocation.getArgument(0));
            return lastScheduledFuture;
        });
        session = newSession(Map.of());
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (session != null) {
            session.close();
        }
        if (resources != null) {
            resources.close();
        }
        if (store != null) {
            store.close();
        }
    }

    @DataProvider
    public Object[][] reconnections() {
        return new Object[][]{{SessionEvent.Reconnected}, {SessionEvent.SessionReestablished}};
    }

    @Test(dataProvider = "reconnections")
    public void changesMissedWhileDisconnectedAreSent(SessionEvent reconnection) throws Exception {
        create(KEPT, Map.of());
        create(DELETED, Map.of());
        start();
        assertClientView(KEPT, DELETED);

        store.disconnect();
        delete(DELETED);
        create(CREATED, Map.of());
        reconnect(reconnection);

        awaitClientView(KEPT, CREATED);
    }

    @Test
    public void filterChangesMissedWhileDisconnectedAreSent() throws Exception {
        session = newSession(Map.of("owner", "alice"));
        TopicName joining = TopicName.get("topic://tenant/ns/joining");
        TopicName leaving = TopicName.get("topic://tenant/ns/leaving");
        create(joining, Map.of("owner", "bob"));
        create(leaving, Map.of("owner", "alice"));
        start();
        assertClientView(leaving);

        store.disconnect();
        setOwner(joining, "alice");
        setOwner(leaving, "bob");
        reconnect(SessionEvent.Reconnected);

        awaitClientView(joining);
    }

    @Test
    public void eventsDuringTheListingAreNotUndone() throws Exception {
        create(DELETED, Map.of());
        start();
        assertClientView(DELETED);

        // The listing has read the store: it has the deleted topic, but not the created one.
        resources.holdListings = true;
        reconnect(SessionEvent.Reconnected);
        resources.awaitHeldListings(1);
        delete(DELETED);
        create(CREATED, Map.of());
        awaitClientView(CREATED);
        resources.releaseListing();
        runScheduled();

        assertClientView(CREATED);
    }

    @Test
    public void readStartedBeforeTheDisconnectionDoesNotBringATopicBack() throws Exception {
        create(DELETED, Map.of());
        start();
        assertClientView(DELETED);

        // This read still sees the topic.
        resources.holdReads = true;
        setOwner(DELETED, "alice");
        resources.awaitHeldReads(1);
        store.disconnect();
        delete(DELETED);
        reconnect(SessionEvent.Reconnected);
        awaitClientView();
        resources.releaseReads();
        runScheduled();

        assertClientView();
    }

    @Test
    public void reconnectionDuringTheInitialListingIsHandledAfterIt() throws Exception {
        create(DELETED, Map.of());
        resources.holdListings = true;
        CompletableFuture<Void> started = session.start();
        resources.awaitHeldListings(1);

        store.disconnect();
        delete(DELETED);
        create(CREATED, Map.of());
        reconnect(SessionEvent.Reconnected);
        resources.holdListings = false;
        resources.releaseListing();
        started.get(10, TimeUnit.SECONDS);

        awaitClientView(CREATED);
    }

    @Test
    public void listingOfAnEarlierReconnectionIsIgnored() throws Exception {
        create(DELETED, Map.of());
        start();
        // The first listing has read the store: it has the deleted topic, but not the created one.
        resources.holdListings = true;
        reconnect(SessionEvent.Reconnected);
        resources.awaitHeldListings(1);
        create(CREATED, Map.of());
        awaitClientView(DELETED, CREATED);

        store.disconnect();
        delete(DELETED);
        reconnect(SessionEvent.SessionReestablished);
        resources.awaitHeldListings(2);

        // Applying the first listing now would remove the created topic.
        resources.releaseListing();
        runScheduled();
        assertClientView(DELETED, CREATED);

        resources.releaseListing();
        runScheduled();
        assertClientView(CREATED);
    }

    @Test
    public void failedListingIsRetried() throws Exception {
        create(DELETED, Map.of());
        start();

        store.disconnect();
        delete(DELETED);
        create(CREATED, Map.of());
        resources.listingFailures = 2;
        reconnect(SessionEvent.Reconnected);

        awaitClientView(CREATED);
        assertThat(resources.listingFailures).as("failures left").isZero();
    }

    @Test
    public void closedSessionCancelsTheRetry() throws Exception {
        start();
        resources.listingFailures = 2;
        reconnect(SessionEvent.Reconnected);
        ScheduledFuture<?> retry = awaitScheduledRetry();

        session.close();
        verify(retry).cancel(false);

        // A retry that had already started doesn't list again either.
        runScheduled();
        assertThat(resources.listingFailures).as("failures left").isEqualTo(1);
    }

    @Test
    public void laterReconnectionCancelsTheRetry() throws Exception {
        create(DELETED, Map.of());
        start();
        resources.listingFailures = 1;
        reconnect(SessionEvent.Reconnected);
        ScheduledFuture<?> retry = awaitScheduledRetry();

        store.disconnect();
        delete(DELETED);
        create(CREATED, Map.of());
        reconnect(SessionEvent.SessionReestablished);

        awaitClientView(CREATED);
        verify(retry).cancel(false);
    }

    @Test
    public void nodeWithoutRecordIsNotSent() throws Exception {
        start();

        store.disconnect();
        createNodeWithoutRecord(DELETED);
        create(CREATED, Map.of());
        reconnect(SessionEvent.Reconnected);

        awaitClientView(CREATED);
    }

    @Test(dataProvider = "reconnections")
    public void deletedTopicThatLeftANodeWithoutRecordIsRemoved(SessionEvent reconnection) throws Exception {
        create(KEPT, Map.of());
        create(DELETED, Map.of());
        start();
        assertClientView(KEPT, DELETED);

        store.disconnect();
        delete(DELETED);
        createNodeWithoutRecord(DELETED);
        reconnect(reconnection);

        awaitClientView(KEPT);
    }

    private ScalableTopicsWatcherSession newSession(Map<String, String> propertyFilters) {
        return new ScalableTopicsWatcherSession(1L, NAMESPACE, propertyFilters, null, cnx, resources, scheduler);
    }

    private void start() throws Exception {
        session.start().get(10, TimeUnit.SECONDS);
    }

    private void create(TopicName topic, Map<String, String> properties) throws Exception {
        resources.createScalableTopicAsync(topic, ScalableTopicMetadata.builder().properties(properties).build())
                .get(10, TimeUnit.SECONDS);
        awaitNotification(NotificationType.Created, topic);
    }

    /** What a write under a topic that is being deleted can leave. */
    private void createNodeWithoutRecord(TopicName topic) throws Exception {
        store.put(resources.topicPath(topic), new byte[0], Optional.empty()).get(10, TimeUnit.SECONDS);
        awaitNotification(NotificationType.Created, topic);
    }

    private void setOwner(TopicName topic, String owner) throws Exception {
        resources.updateScalableTopicAsync(topic, md -> {
            md.setProperties(Map.of("owner", owner));
            return md;
        }).get(10, TimeUnit.SECONDS);
        awaitNotification(NotificationType.Modified, topic);
    }

    private void delete(TopicName topic) throws Exception {
        resources.deleteScalableTopicAsync(topic).get(10, TimeUnit.SECONDS);
        awaitNotification(NotificationType.Deleted, topic);
    }

    private void awaitNotification(NotificationType type, TopicName topic) {
        Notification notification = new Notification(type, resources.topicPath(topic));
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> notifications.remove(notification));
    }

    private void reconnect(SessionEvent reconnection) {
        store.reconnect(reconnection);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> sessionEvents.remove(reconnection));
    }

    /** The retry of the failed listing, which must be the only scheduled task. */
    private ScheduledFuture<?> awaitScheduledRetry() {
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> scheduled.size() == 1);
        return lastScheduledFuture;
    }

    private void runScheduled() {
        for (int due = scheduled.size(); due > 0; due--) {
            scheduled.remove().run();
        }
    }

    private void assertClientView(TopicName... topics) {
        assertThat(clientView).as("topics the client holds")
                .containsExactlyInAnyOrderElementsOf(List.of(topics).stream().map(TopicName::toString).toList());
    }

    private void awaitClientView(TopicName... topics) {
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            runScheduled();
            assertClientView(topics);
        });
    }

    private void applyFrame(ByteBuf frame) {
        try {
            frame.skipBytes(4); // total size
            BaseCommand cmd = new BaseCommand();
            cmd.parseFrom(frame, (int) frame.readUnsignedInt());
            CommandWatchScalableTopicsUpdate update = cmd.getWatchScalableTopicsUpdate();
            if (update.hasSnapshot()) {
                clientView.clear();
                for (int i = 0; i < update.getSnapshot().getTopicsCount(); i++) {
                    clientView.add(update.getSnapshot().getTopicAt(i));
                }
            } else {
                for (int i = 0; i < update.getDiff().getRemovedsCount(); i++) {
                    clientView.remove(update.getDiff().getRemovedAt(i));
                }
                for (int i = 0; i < update.getDiff().getAddedsCount(); i++) {
                    clientView.add(update.getDiff().getAddedAt(i));
                }
            }
        } finally {
            frame.release();
        }
    }

    /**
     * Holds back or fails the session's listings and topic-record reads. A held one goes to the store
     * right away, so it sees the store as it is at that moment, but its result reaches the session only
     * when released, in the releasing thread.
     */
    private static class HeldResources extends ScalableTopicResources {
        private record Held(CompletableFuture<?> result, CompletableFuture<Void> release) {
        }

        private final Queue<Held> reads = new ConcurrentLinkedQueue<>();
        private final Queue<Held> listings = new ConcurrentLinkedQueue<>();
        private volatile boolean holdReads;
        private volatile boolean holdListings;
        private volatile int listingFailures;

        HeldResources(DisconnectableMetadataStore store) {
            super(store, 30);
        }

        void awaitHeldReads(int count) {
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> reads.size() == count);
        }

        void releaseReads() throws Exception {
            for (Held read; (read = reads.poll()) != null; ) {
                release(read);
            }
        }

        void awaitHeldListings(int count) {
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> listings.size() == count
                    && listings.stream().allMatch(listing -> listing.result().isDone()));
        }

        void releaseListing() throws Exception {
            release(listings.remove());
        }

        private static void release(Held held) throws Exception {
            held.result().get(10, TimeUnit.SECONDS);
            held.release().complete(null);
        }

        private static <T> CompletableFuture<T> hold(Queue<Held> queue, CompletableFuture<T> result) {
            CompletableFuture<Void> release = new CompletableFuture<>();
            queue.add(new Held(result, release));
            return release.thenCompose(__ -> result);
        }

        @Override
        public CompletableFuture<Optional<ScalableTopicMetadata>> getScalableTopicMetadataAsync(TopicName tn,
                                                                                                 boolean refresh) {
            CompletableFuture<Optional<ScalableTopicMetadata>> read = super.getScalableTopicMetadataAsync(tn, refresh);
            return holdReads ? hold(reads, read) : read;
        }

        @Override
        public CompletableFuture<List<String>> findScalableTopicsByPropertiesAsync(NamespaceName ns,
                                                                                   Map<String, String> filters) {
            return list(() -> super.findScalableTopicsByPropertiesAsync(ns, filters));
        }

        @Override
        public CompletableFuture<List<String>> listScalableTopicsWithRecordAsync(NamespaceName ns) {
            return list(() -> super.listScalableTopicsWithRecordAsync(ns));
        }

        private CompletableFuture<List<String>> list(Supplier<CompletableFuture<List<String>>> listing) {
            if (listingFailures > 0) {
                listingFailures--;
                return CompletableFuture.failedFuture(new MetadataStoreException("injected failure"));
            }
            return holdListings ? hold(listings, listing.get()) : listing.get();
        }
    }
}
