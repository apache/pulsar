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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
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
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A namespace watch session must not lose a topic change because the metadata read it starts for
 * the change fails: it retries the read until it knows whether the topic belongs to the client's
 * set, unless a later event of the topic or the end of the session makes the read obsolete.
 *
 * <p>Reads complete right away, and the tasks the session schedules — retries and flushes of the
 * coalesced diff — run only when the test runs them, so each test is deterministic. Cancelling a task
 * doesn't keep the test from running it, just as it doesn't stop a task that has already started.
 */
public class ScalableTopicsWatcherSessionReadFailureTest {

    private static final NamespaceName NAMESPACE = NamespaceName.get("tenant/ns");
    private static final String BASE_PATH = "/topics/tenant/ns";
    private static final TopicName TOPIC = TopicName.get("topic://tenant/ns/my-scalable");
    private static final Map<String, String> FILTERS = Map.of("owner", "alice");

    private final Queue<Runnable> scheduledTasks = new ArrayDeque<>();
    private ScheduledFuture<?> lastScheduledFuture;
    /** The topic set a client applying the session's Snapshot / Diff frames would hold. */
    private final Set<String> clientView = new HashSet<>();
    /** The topic's record in the metadata store. */
    private Optional<ScalableTopicMetadata> topicRecord;
    /** How many of the next reads of the record fail. */
    private int readsToFail;
    private int reads;
    private ScalableTopicResources resources;
    private ScalableTopicsWatcherSession session;

    @BeforeMethod
    public void setUp() {
        scheduledTasks.clear();
        clientView.clear();
        topicRecord = Optional.empty();
        readsToFail = 0;
        reads = 0;

        resources = mock(ScalableTopicResources.class);
        when(resources.namespacePath(NAMESPACE)).thenReturn(BASE_PATH);
        when(resources.getScalableTopicMetadataAsync(TOPIC, true)).thenAnswer(invocation -> {
            reads++;
            if (readsToFail > 0) {
                readsToFail--;
                return CompletableFuture.failedFuture(new MetadataStoreException("request timeout"));
            }
            return CompletableFuture.completedFuture(topicRecord);
        });

        ServerCnx cnx = mock(ServerCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.writeAndFlush(any())).thenAnswer(invocation -> {
            applyFrame(invocation.getArgument(0));
            return new DefaultChannelPromise(mock(Channel.class), ImmediateEventExecutor.INSTANCE).setSuccess();
        });
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            scheduledTasks.add(invocation.getArgument(0));
            lastScheduledFuture = mock(ScheduledFuture.class);
            return lastScheduledFuture;
        });
        session = new ScalableTopicsWatcherSession(1L, NAMESPACE, FILTERS, null, cnx, resources, scheduler);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        if (session != null) {
            session.close();
        }
    }

    @Test
    public void createdTopicIsAddedOnceItsRecordCanBeRead() throws Exception {
        startWithListing(List.of());

        readsToFail = 3;
        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Created);
        runScheduledTasks();

        assertThat(clientView).as("topics after the reads recovered").containsExactly(TOPIC.toString());
    }

    @Test
    public void topicLeavingTheFilterIsRemovedOnceItsRecordCanBeRead() throws Exception {
        startWithListing(List.of(TOPIC.toString()));
        assertThat(clientView).as("initial snapshot").containsExactly(TOPIC.toString());

        readsToFail = 1;
        topicRecord = recordOwnedBy("bob");
        notifySession(NotificationType.Modified);
        runScheduledTasks();

        assertThat(clientView).as("topics after the reads recovered").isEmpty();
    }

    @Test
    public void laterEventReplacesThePendingRetry() throws Exception {
        startWithListing(List.of());
        readsToFail = 1;
        topicRecord = recordOwnedBy("bob");
        notifySession(NotificationType.Created);
        ScheduledFuture<?> retry = scheduledRetry();

        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Modified);
        verify(retry).cancel(false);
        runScheduledTasks();

        assertThat(clientView).as("topics after the later event").containsExactly(TOPIC.toString());
        assertThat(reads).as("one read per event, and no retry of the first one").isEqualTo(2);
    }

    @Test
    public void deletedTopicIsNotReadAgain() throws Exception {
        startWithListing(List.of(TOPIC.toString()));
        readsToFail = 1;
        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Modified);
        ScheduledFuture<?> retry = scheduledRetry();

        notifySession(NotificationType.Deleted);
        verify(retry).cancel(false);
        runScheduledTasks();

        assertThat(clientView).as("topics after the delete").isEmpty();
        assertThat(reads).as("reads of the record").isEqualTo(1);
    }

    @Test
    public void reconnectionListingReplacesAnEarlierReadRetry() throws Exception {
        startWithListing(List.of());
        readsToFail = 1;
        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Created);
        ScheduledFuture<?> retry = scheduledRetry();

        when(resources.findScalableTopicsByPropertiesAsync(NAMESPACE, FILTERS))
                .thenReturn(CompletableFuture.completedFuture(List.of(TOPIC.toString())));
        session.onReconnected();
        verify(retry).cancel(false);
        runScheduledTasks();

        assertThat(clientView).as("topics from the listing").containsExactly(TOPIC.toString());
        assertThat(reads).as("no retry after the listing").isEqualTo(1);
    }

    @Test
    public void eventDuringReconnectionListingKeepsItsReadRetry() throws Exception {
        startWithListing(List.of());
        CompletableFuture<List<String>> listing = new CompletableFuture<>();
        when(resources.findScalableTopicsByPropertiesAsync(NAMESPACE, FILTERS)).thenReturn(listing);
        session.onReconnected();

        readsToFail = 1;
        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Created);
        ScheduledFuture<?> retry = scheduledRetry();
        listing.complete(List.of());
        verify(retry, never()).cancel(false);
        runScheduledTasks();

        assertThat(clientView).as("topic added after the listing began").containsExactly(TOPIC.toString());
    }

    @Test
    public void closedSessionStopsRetrying() throws Exception {
        startWithListing(List.of());
        readsToFail = 1;
        topicRecord = recordOwnedBy("alice");
        notifySession(NotificationType.Created);
        ScheduledFuture<?> retry = scheduledRetry();

        session.close();
        verify(retry).cancel(false);
        runScheduledTasks();

        assertThat(reads).as("reads of the record").isEqualTo(1);
    }

    private void startWithListing(List<String> topics) throws Exception {
        when(resources.findScalableTopicsByPropertiesAsync(NAMESPACE, FILTERS))
                .thenReturn(CompletableFuture.completedFuture(topics));
        session.start().get();
    }

    private void notifySession(NotificationType type) {
        session.onNotification(new Notification(type, BASE_PATH + "/" + TOPIC.getEncodedLocalName()));
    }

    /** The retry of the failed read, which must be the only scheduled task. */
    private ScheduledFuture<?> scheduledRetry() {
        assertThat(scheduledTasks).as("retry of the failed read").hasSize(1);
        return lastScheduledFuture;
    }

    /** Run the scheduled tasks, and the ones they schedule, until none is left. */
    private void runScheduledTasks() {
        for (Runnable task; (task = scheduledTasks.poll()) != null; ) {
            task.run();
        }
    }

    private static Optional<ScalableTopicMetadata> recordOwnedBy(String owner) {
        return Optional.of(ScalableTopicMetadata.builder().properties(Map.of("owner", owner)).build());
    }

    private void applyFrame(ByteBuf frame) {
        try {
            frame.skipBytes(4); // total size
            BaseCommand cmd = new BaseCommand();
            cmd.parseFrom(frame, (int) frame.readUnsignedInt());
            CommandWatchScalableTopicsUpdate update = cmd.getWatchScalableTopicsUpdate();
            switch (update.getEventCase()) {
                case SNAPSHOT -> {
                    clientView.clear();
                    for (int i = 0; i < update.getSnapshot().getTopicsCount(); i++) {
                        clientView.add(update.getSnapshot().getTopicAt(i));
                    }
                }
                case DIFF -> {
                    for (int i = 0; i < update.getDiff().getRemovedsCount(); i++) {
                        clientView.remove(update.getDiff().getRemovedAt(i));
                    }
                    for (int i = 0; i < update.getDiff().getAddedsCount(); i++) {
                        clientView.add(update.getDiff().getAddedAt(i));
                    }
                }
                default -> throw new IllegalStateException("Unexpected frame: " + cmd.getType());
            }
        } finally {
            frame.release();
        }
    }
}
