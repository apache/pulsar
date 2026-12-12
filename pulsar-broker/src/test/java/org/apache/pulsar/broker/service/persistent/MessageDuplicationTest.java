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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.markDelete;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import static org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.ForwardingConcurrentMap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import org.apache.bookkeeper.client.AsyncCallback.CreateCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.OpAddEntry;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.AsyncTokenBucket;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.service.BacklogQuotaManager;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.InjectedClientCnxClientBuilder;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.compaction.CompactionServiceFactory;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class MessageDuplicationTest extends BrokerTestBase {

    private static final int BROKER_DEDUPLICATION_ENTRIES_INTERVAL = 10;
    private static final int BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS = 10;
    private static final String REPLICATOR_PREFIX = "foo";

    @Test
    public void testIsDuplicate() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);

        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        PersistentTopic persistentTopic = mock(PersistentTopic.class);
        ManagedLedger managedLedger = mock(ManagedLedger.class);
        MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                pulsarService, persistentTopic, managedLedger);
        doReturn(true).when(messageDeduplication).isEnabled();

        String producerName1 = "producer1";
        ByteBuf byteBuf1 = getMessage(producerName1, 0);
        Topic.PublishContext publishContext1 = getPublishContext(producerName1, 0);

        String producerName2 = "producer2";
        ByteBuf byteBuf2 = getMessage(producerName2, 1);
        Topic.PublishContext publishContext2 = getPublishContext(producerName2, 1);

        MessageDeduplication.MessageDupStatus status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
        byteBuf1.release();

        Long lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 0);

        status = messageDeduplication.isDuplicate(publishContext2, byteBuf2);
        byteBuf2.release();
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName2);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);

        byteBuf1 = getMessage(producerName1, 1);
        publishContext1 = getPublishContext(producerName1, 1);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        byteBuf1.release();
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);

        byteBuf1 = getMessage(producerName1, 5);
        publishContext1 = getPublishContext(producerName1, 5);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        byteBuf1.release();
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);

        byteBuf1 = getMessage(producerName1, 0);
        publishContext1 = getPublishContext(producerName1, 0);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        byteBuf1.release();
        // should expect unknown because highestSequencePersisted is empty
        assertEquals(status, MessageDeduplication.MessageDupStatus.Unknown);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);

        // update highest sequence persisted
        messageDeduplication.setHighestSequencedPersisted(producerName1, 0L);

        byteBuf1 = getMessage(producerName1, 0);
        publishContext1 = getPublishContext(producerName1, 0);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        byteBuf1.release();
        // now that highestSequencedPersisted, message with seqId of zero can be classified as a dup
        assertEquals(status, MessageDeduplication.MessageDupStatus.Dup);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);

        // update highest sequence persisted
        messageDeduplication.highestSequencedPushed.put(producerName1, 0L);
        messageDeduplication.setHighestSequencedPersisted(producerName1, 0L);
        byteBuf1 = getMessage(producerName1, 0);
        publishContext1 = getPublishContext(producerName1, 1, 5);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);

        publishContext1 = getPublishContext(producerName1, 4, 8);
        status = messageDeduplication.isDuplicate(publishContext1, byteBuf1);
        byteBuf1.release();
        assertEquals(status, MessageDeduplication.MessageDupStatus.Unknown);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);
    }

    @Test
    public void testSnapshotKeepsTheLatestSequenceIdsOfUpToMaxProducers() {
        MessageDeduplication messageDeduplication = messageDeduplication(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        for (int i = 0; i < 15; i++) {
            messageDeduplication.setHighestSequencedPersisted("producer" + i, i);
        }
        MessageDeduplication.PersistedSequenceId persisted =
                messageDeduplication.highestSequencedPersisted.get("producer0");
        // updated in place
        for (int i = 0; i < 15; i++) {
            messageDeduplication.setHighestSequencedPersisted("producer" + i, 100 + i);
        }
        assertSame(messageDeduplication.highestSequencedPersisted.get("producer0"), persisted);
        Map<String, Long> snapshot = messageDeduplication.snapshotPersistedSequenceIds();
        assertEquals(snapshot.size(), BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        snapshot.forEach((producerName, sequenceId) ->
                assertEquals((long) sequenceId, 100 + Long.parseLong(producerName.substring("producer".length()))));

        for (int maxNumberOfProducers : new int[] {0, -1, -10}) {
            MessageDeduplication capped = messageDeduplication(maxNumberOfProducers);
            capped.setHighestSequencedPersisted("producer", 1);
            assertTrue(capped.snapshotPersistedSequenceIds().isEmpty());
        }
    }

    @Test
    public void testAPurgeRacingAnUpdateOrdersAfterIt() {
        // the purge runs between the update's lookup and its write, or after the update
        for (boolean purgeDuringUpdate : new boolean[] {true, false}) {
            PulsarService pulsarService = mock(PulsarService.class);
            ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
            serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
            serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
            serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
            serviceConfiguration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(1);
            doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
            MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                    pulsarService, mock(PersistentTopic.class), mock(ManagedLedger.class));
            doReturn(true).when(messageDeduplication).isEnabled();
            doReturn(mock(ManagedCursor.class)).when(messageDeduplication).getManagedCursor();

            // the producer has persisted up to 4 and publishes 5, then expires while 5 is being persisted
            String producerName = "producer";
            messageDeduplication.setHighestSequencedPersisted(producerName, 4);
            assertEquals(messageDeduplication.isDuplicate(getPublishContext(producerName, 5), null),
                    MessageDeduplication.MessageDupStatus.NotDup);
            messageDeduplication.producerRemoved(producerName);
            messageDeduplication.getInactiveProducers().put(producerName, System.currentTimeMillis() - 120_000);
            ConcurrentMap<String, MessageDeduplication.PersistedSequenceId> purgedOnLookup =
                    new ForwardingConcurrentMap<>() {
                        @Override
                        protected ConcurrentMap<String, MessageDeduplication.PersistedSequenceId> delegate() {
                            return messageDeduplication.highestSequencedPersisted;
                        }

                        @Override
                        public MessageDeduplication.PersistedSequenceId get(Object key) {
                            MessageDeduplication.PersistedSequenceId value = super.get(key);
                            messageDeduplication.purgeInactiveProducers();
                            return value;
                        }
                    };
            if (purgeDuringUpdate) {
                MessageDeduplication.setHighestSequencedPersisted(purgedOnLookup, producerName, 5);
            } else {
                messageDeduplication.setHighestSequencedPersisted(producerName, 5);
                messageDeduplication.purgeInactiveProducers();
            }
            assertFalse(messageDeduplication.highestSequencedPersisted.containsKey(producerName));
            assertFalse(messageDeduplication.highestSequencedPushed.containsKey(producerName));

            // a producer with the same name restarts at 0: a retry before 0 is persisted isn't a known duplicate
            assertEquals(messageDeduplication.isDuplicate(getPublishContext(producerName, 0), null),
                    MessageDeduplication.MessageDupStatus.NotDup);
            assertEquals(messageDeduplication.isDuplicate(getPublishContext(producerName, 0), null),
                    MessageDeduplication.MessageDupStatus.Unknown);
            messageDeduplication.setHighestSequencedPersisted(producerName, 0);
            assertEquals(messageDeduplication.isDuplicate(getPublishContext(producerName, 0), null),
                    MessageDeduplication.MessageDupStatus.Dup);
        }
    }

    @Test
    public void testRecordingARemovedProducerAddsANewEntry() {
        MessageDeduplication messageDeduplication = messageDeduplication(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        messageDeduplication.setHighestSequencedPersisted("producer", 1);
        MessageDeduplication.PersistedSequenceId persisted =
                messageDeduplication.highestSequencedPersisted.get("producer");
        // a purge of inactive producers removes the entry
        messageDeduplication.highestSequencedPersisted.remove("producer");
        messageDeduplication.setHighestSequencedPersisted("producer", 2);
        assertEquals(messageDeduplication.highestSequencedPersisted.get("producer").value, 2L);
        assertEquals(persisted.value, 1L);
        assertEquals(messageDeduplication.snapshotPersistedSequenceIds(), Map.of("producer", 2L));
    }

    private static MessageDeduplication messageDeduplication(int maxNumberOfProducers) {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(maxNumberOfProducers);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        return new MessageDeduplication(pulsarService, mock(PersistentTopic.class), mock(ManagedLedger.class));
    }

    @Test
    public void testConcurrentDuplicateCheckForSameProducer() throws Exception {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);

        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                pulsarService, mock(PersistentTopic.class), mock(ManagedLedger.class));
        doReturn(true).when(messageDeduplication).isEnabled();

        int threads = 32;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        ByteBuf message = getMessage("producer", 1);
        List<Future<MessageDeduplication.MessageDupStatus>> results = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                Topic.PublishContext context = getPublishContext("producer", 1);
                results.add(executor.submit(() -> {
                    start.await();
                    return messageDeduplication.isDuplicate(context, message);
                }));
            }
            start.countDown();

            int accepted = 0;
            int unknown = 0;
            for (Future<MessageDeduplication.MessageDupStatus> result : results) {
                switch (result.get()) {
                    case NotDup -> accepted++;
                    case Unknown -> unknown++;
                    default -> throw new AssertionError("A sequence cannot be known persisted before completion");
                }
            }
            assertEquals(accepted, 1);
            assertEquals(unknown, threads - 1);
            assertEquals(messageDeduplication.highestSequencedPushed.get("producer").longValue(), 1L);
        } finally {
            message.release();
            executor.shutdownNow();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInactiveProducerRemove() throws Exception {
        PulsarService pulsarService = mock(PulsarService.class);
        PersistentTopic topic = mock(PersistentTopic.class);
        ManagedLedger managedLedger = mock(ManagedLedger.class);

        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        serviceConfiguration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(1);

        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                pulsarService, topic, managedLedger);
        doReturn(true).when(messageDeduplication).isEnabled();

        ManagedCursor managedCursor = mock(ManagedCursor.class);
        doReturn(managedCursor).when(messageDeduplication).getManagedCursor();

        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);

        Field field = MessageDeduplication.class.getDeclaredField("inactiveProducers");
        field.setAccessible(true);
        Map<String, Long> inactiveProducers = (ConcurrentHashMap<String, Long>) field.get(messageDeduplication);

        String producerName1 = "test1";
        when(publishContext.getHighestSequenceId()).thenReturn(2L);
        when(publishContext.getSequenceId()).thenReturn(1L);
        when(publishContext.getProducerName()).thenReturn(producerName1);
        messageDeduplication.isDuplicate(publishContext, null);

        String producerName2 = "test2";
        when(publishContext.getProducerName()).thenReturn(producerName2);
        messageDeduplication.isDuplicate(publishContext, null);

        String producerName3 = "test3";
        when(publishContext.getProducerName()).thenReturn(producerName3);
        messageDeduplication.isDuplicate(publishContext, null);

        // All 3 are added to the inactiveProducers list
        messageDeduplication.producerRemoved(producerName1);
        messageDeduplication.producerRemoved(producerName2);
        messageDeduplication.producerRemoved(producerName3);

        // Try first purgeInactive, all producer not inactive.
        messageDeduplication.purgeInactiveProducers();
        assertEquals(inactiveProducers.size(), 3);

        doReturn(false).when(messageDeduplication).isEnabled();
        inactiveProducers.put(producerName2, System.currentTimeMillis() - 80000);
        inactiveProducers.put(producerName3, System.currentTimeMillis() - 80000);
        messageDeduplication.purgeInactiveProducers();
        assertFalse(inactiveProducers.containsKey(producerName2));
        assertFalse(inactiveProducers.containsKey(producerName3));
        doReturn(true).when(messageDeduplication).isEnabled();
        // Modify the inactive time of produce2 and produce3
        // messageDeduplication.purgeInactiveProducers() will remove producer2 and producer3
        inactiveProducers.put(producerName2, System.currentTimeMillis() - 70000);
        inactiveProducers.put(producerName3, System.currentTimeMillis() - 70000);
        // Try second purgeInactive, produce2 and produce3 is inactive.
        messageDeduplication.purgeInactiveProducers();
        assertFalse(inactiveProducers.containsKey(producerName2));
        assertFalse(inactiveProducers.containsKey(producerName3));
        final var highestSequencedPushed = messageDeduplication.highestSequencedPushed;

        assertEquals((long) highestSequencedPushed.get(producerName1), 2L);
        assertFalse(highestSequencedPushed.containsKey(producerName2));
        assertFalse(highestSequencedPushed.containsKey(producerName3));
    }

    @Test
    public void testInactiveGeoReplicationProducerKeepsDedupState() throws Exception {
        PulsarService pulsarService = mock(PulsarService.class);
        PersistentTopic topic = mock(PersistentTopic.class);
        ManagedLedger managedLedger = mock(ManagedLedger.class);

        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        serviceConfiguration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(1);

        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                pulsarService, topic, managedLedger);
        doReturn(true).when(messageDeduplication).isEnabled();

        ManagedCursor managedCursor = mock(ManagedCursor.class);
        doReturn(PositionFactory.create(0, 0)).when(managedCursor).getMarkDeletedPosition();
        doReturn(managedCursor).when(messageDeduplication).getManagedCursor();

        Map<String, Long> inactiveProducers = messageDeduplication.getInactiveProducers();

        String replicatorProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        // Geo V2 dedup state tracks the last source position, so it must outlive producer inactivity cleanup.
        MessageDeduplication.ReplSourcePosition replSourcePosition =
                new MessageDeduplication.ReplSourcePosition(7L, 9L);
        messageDeduplication.highestReplPositionPushed.put(replicatorProducerName, replSourcePosition);
        messageDeduplication.highestReplPositionPersisted.put(replicatorProducerName, replSourcePosition);

        messageDeduplication.producerRemoved(replicatorProducerName);
        inactiveProducers.put(replicatorProducerName, System.currentTimeMillis() - 70000);

        messageDeduplication.purgeInactiveProducers();

        assertFalse(inactiveProducers.containsKey(replicatorProducerName));
        assertEquals(messageDeduplication.highestReplPositionPushed.get(replicatorProducerName), replSourcePosition);
        assertEquals(messageDeduplication.highestReplPositionPersisted.get(replicatorProducerName), replSourcePosition);
    }

    @Test
    public void testGeoReplicationV2DeduplicationStateTransitions() {
        MessageDeduplication messageDeduplication = newEnabledMessageDeduplication();
        String replicatorProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        AtomicReference<long[]> sourcePosition = new AtomicReference<>(new long[]{7L, 9L});
        Topic.PublishContext publishContext = getReplPublishContext(replicatorProducerName, sourcePosition);

        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.NotDup);
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Unknown);

        messageDeduplication.recordMessagePersisted(publishContext, PositionFactory.create(1L, 1L));
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Dup);

        sourcePosition.set(new long[]{7L, 8L});
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Dup);

        sourcePosition.set(new long[]{8L, 0L});
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.NotDup);
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Unknown);

        // Simulate an add failure: pushed state must roll back to the last persisted source position.
        messageDeduplication.resetHighestSequenceIdPushed();
        MessageDeduplication.ReplSourcePosition persistedPosition =
                new MessageDeduplication.ReplSourcePosition(7L, 9L);
        assertEquals(messageDeduplication.highestReplPositionPushed.get(replicatorProducerName), persistedPosition);
        assertEquals(messageDeduplication.isDuplicateReplV2(publishContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.NotDup);
    }

    @Test
    public void testGeoReplicationV2RequiresValidSourcePosition() {
        MessageDeduplication messageDeduplication = newEnabledMessageDeduplication();
        String replicatorProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);
        doReturn(replicatorProducerName).when(publishContext).getProducerName();
        doReturn(true).when(publishContext).supportsReplDedupByLidAndEid();
        Map<String, Object> properties = new HashMap<>();
        doAnswer(invocation -> {
            properties.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(publishContext).setProperty(any(), any());
        doAnswer(invocation -> properties.get(invocation.getArgument(0)))
                .when(publishContext).getProperty(any());

        for (String sourcePosition : new String[]{null, "invalid", "-1:9", "7:-1", "7:", ":9", "7:9:10",
                "9223372036854775808:9"}) {
            MessageMetadata metadata = new MessageMetadata()
                    .setProducerName("app-producer")
                    .setReplicatedFrom("c1")
                    .setSequenceId(3L)
                    .setPublishTime(System.currentTimeMillis());
            if (sourcePosition != null) {
                metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue(sourcePosition);
            }
            ByteBuf entry = serializeMetadataAndPayload(
                    Commands.ChecksumType.Crc32c, metadata, Unpooled.EMPTY_BUFFER);
            try {
                assertEquals(messageDeduplication.isDuplicate(publishContext, entry),
                        MessageDeduplication.MessageDupStatus.Unknown);
            } finally {
                entry.release();
            }
        }

        assertTrue(messageDeduplication.highestReplPositionPushed.isEmpty());
        assertTrue(messageDeduplication.highestReplPositionPersisted.isEmpty());
        assertTrue(messageDeduplication.highestSequencedPushed.isEmpty());
        assertTrue(messageDeduplication.highestSequencedPersisted.isEmpty());

        // Prove that this context carries a successfully parsed position through the V2 duplicate check.
        MessageMetadata validMetadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(3L)
                .setPublishTime(System.currentTimeMillis());
        validMetadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
        ByteBuf validEntry = serializeMetadataAndPayload(
                Commands.ChecksumType.Crc32c, validMetadata, Unpooled.EMPTY_BUFFER);
        try {
            assertEquals(messageDeduplication.isDuplicate(publishContext, validEntry),
                    MessageDeduplication.MessageDupStatus.NotDup);
            assertEquals(messageDeduplication.highestReplPositionPushed.get(replicatorProducerName),
                    new MessageDeduplication.ReplSourcePosition(7L, 9L));
        } finally {
            validEntry.release();
        }
    }

    @Test
    public void testGeoReplicationWatermarksAreIndependentByReplicator() {
        MessageDeduplication messageDeduplication = newEnabledMessageDeduplication();
        AtomicReference<long[]> sourcePosition = new AtomicReference<>(new long[]{7L, 9L});
        String firstReplicator = REPLICATOR_PREFIX + ".c1-->c3";
        String secondReplicator = REPLICATOR_PREFIX + ".c2-->c3";
        Topic.PublishContext firstContext = getReplPublishContext(firstReplicator, sourcePosition);
        Topic.PublishContext secondContext = getReplPublishContext(secondReplicator, sourcePosition);

        assertEquals(messageDeduplication.isDuplicateReplV2(firstContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.NotDup);
        assertEquals(messageDeduplication.isDuplicateReplV2(secondContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.NotDup);
        messageDeduplication.recordMessagePersisted(firstContext, PositionFactory.create(1L, 1L));
        messageDeduplication.recordMessagePersisted(secondContext, PositionFactory.create(1L, 2L));

        assertEquals(messageDeduplication.isDuplicateReplV2(firstContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Dup);
        assertEquals(messageDeduplication.isDuplicateReplV2(secondContext, Unpooled.EMPTY_BUFFER),
                MessageDeduplication.MessageDupStatus.Dup);
        assertEquals(messageDeduplication.highestReplPositionPersisted.size(), 2);
    }

    @DataProvider
    public Object[][] snapshotProducerLimits() {
        return new Object[][]{{0, 2, 2}, {1, 1, 0}, {1, 0, 1}, {1, 1, 1}, {1, 2, 3}, {3, 4, 4}};
    }

    @Test(dataProvider = "snapshotProducerLimits")
    public void testSnapshotStoresCompleteReplicationWatermarkPairsWithinProducerLimit(
            int limit, int normalProducerCount, int replicatorCount) {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(1);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(limit);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(CompletableFuture.completedFuture(true)).when(topic).sealDeduplicationWrites();
        doReturn("persistent://prop/ns/tp").when(topic).getName();

        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        ManagedCursor managedCursor = mock(ManagedCursor.class);
        messageDeduplication.setManagedCursor(managedCursor);

        AtomicReference<Map<String, Long>> snapshotRef = new AtomicReference<>();
        Position position = PositionFactory.create(1, 1);
        doAnswer(invocation -> {
            Map<String, Long> snapshot = invocation.getArgument(1);
            snapshotRef.set(new HashMap<>(snapshot));
            MarkDeleteCallback callback = invocation.getArgument(2);
            callback.markDeleteComplete(null);
            return null;
        }).when(managedCursor).asyncMarkDelete(eq(position), any(), any(), any());

        for (int i = 0; i < normalProducerCount; i++) {
            Topic.PublishContext publishContext = getPublishContext("normal-producer-" + i, 5L);
            messageDeduplication.recordMessagePersistedNormal(publishContext, position);
        }
        for (int i = 0; i < replicatorCount; i++) {
            String producerName = REPLICATOR_PREFIX + ".source-" + i + "-->target";
            Topic.PublishContext publishContext = getReplPublishContext(producerName,
                    new AtomicReference<>(new long[]{7L + i, 9L}));
            messageDeduplication.recordMessagePersistedRepl(publishContext, position);
        }

        Map<String, Long> snapshot = snapshotRef.get();
        assertNotNull(snapshot);
        int normalEntries = 0;
        for (int i = 0; i < normalProducerCount; i++) {
            String producerName = "normal-producer-" + i;
            if (snapshot.containsKey(producerName)) {
                assertEquals(snapshot.get(producerName), Long.valueOf(5L));
                normalEntries++;
            }
        }
        int replicationPairs = 0;
        for (int i = 0; i < replicatorCount; i++) {
            String producerName = REPLICATOR_PREFIX + ".source-" + i + "-->target";
            assertEquals(snapshot.containsKey(producerName + "_LID"), snapshot.containsKey(producerName + "_EID"));
            if (snapshot.containsKey(producerName + "_LID")) {
                assertEquals(snapshot.get(producerName + "_LID"), Long.valueOf(7L + i));
                assertEquals(snapshot.get(producerName + "_EID"), Long.valueOf(9L));
                replicationPairs++;
            }
        }
        assertEquals(normalEntries, Math.min(limit, normalProducerCount));
        assertEquals(replicationPairs, Math.min(limit, replicatorCount));
        // Keep the two legacy keys and add one proof that binds their values.
        assertEquals(snapshot.size(), normalEntries + 3 * replicationPairs);
    }

    @Test
    public void testSnapshotRetainsLegacyKeysWithoutOverwritingReplicationWatermark() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(1);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(2);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(CompletableFuture.completedFuture(true)).when(topic).sealDeduplicationWrites();
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        ManagedCursor managedCursor = mock(ManagedCursor.class);
        messageDeduplication.setManagedCursor(managedCursor);

        AtomicReference<Map<String, Long>> snapshotRef = new AtomicReference<>();
        Position position = PositionFactory.create(1, 1);
        doAnswer(invocation -> {
            Map<String, Long> snapshot = invocation.getArgument(1);
            snapshotRef.set(new HashMap<>(snapshot));
            MarkDeleteCallback callback = invocation.getArgument(2);
            callback.markDeleteComplete(null);
            return null;
        }).when(managedCursor).asyncMarkDelete(eq(position), any(), any(), any());

        String replicatorProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        String legacyProducerName = REPLICATOR_PREFIX + "-application_LID";
        Map<String, Long> oldSnapshot = Map.of(
                "normal-producer", 5L,
                legacyProducerName, 11L,
                replicatorProducerName + "_LID", 7L,
                replicatorProducerName + "_EID", 9L);
        messageDeduplication.recoverDeduplicationStateFromSnapshot(oldSnapshot);

        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);
        doReturn(replicatorProducerName).when(publishContext).getProducerName();
        doReturn(new long[]{8L, 0L}).when(publishContext).getProperty(MSG_PROP_REPL_SOURCE_POSITION);

        messageDeduplication.recordMessagePersistedRepl(publishContext, position);

        Map<String, Long> snapshot = snapshotRef.get();
        assertNotNull(snapshot);
        assertEquals(snapshot, Map.of(
                "normal-producer", 5L,
                legacyProducerName, 11L,
                replicatorProducerName + "_LID", 8L,
                replicatorProducerName + "_EID", 0L,
                "\0pulsar.repl-position:8:0:" + replicatorProducerName, Long.MIN_VALUE));
    }

    @Test
    public void testOldReplicationSnapshotAliasesDoNotConsumeNormalProducerLimit() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setBrokerDeduplicationEntriesInterval(1);
        configuration.setBrokerDeduplicationMaxNumberOfProducers(1);
        configuration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(configuration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(CompletableFuture.completedFuture(true)).when(topic).sealDeduplicationWrites();
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication deduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        ManagedCursor cursor = mock(ManagedCursor.class);
        deduplication.setManagedCursor(cursor);
        Position position = PositionFactory.create(1, 1);
        AtomicReference<Map<String, Long>> snapshotRef = new AtomicReference<>();
        doAnswer(invocation -> {
            snapshotRef.set(new HashMap<>(invocation.getArgument(1)));
            MarkDeleteCallback callback = invocation.getArgument(2);
            callback.markDeleteComplete(null);
            return null;
        }).when(cursor).asyncMarkDelete(eq(position), any(), any(), any());

        String firstReplicator = REPLICATOR_PREFIX + ".c0-->c2";
        String secondReplicator = REPLICATOR_PREFIX + ".c1-->c2";
        // This snapshot was written before the broker's producer limit was reduced to one.
        deduplication.recoverDeduplicationStateFromSnapshot(Map.of(
                firstReplicator + "_LID", 7L, firstReplicator + "_EID", 9L,
                secondReplicator + "_LID", 8L, secondReplicator + "_EID", 0L));
        deduplication.recordMessagePersistedNormal(getPublishContext("ordinary", 11L, 11L), position);

        Map<String, Long> snapshot = snapshotRef.get();
        assertNotNull(snapshot);
        assertEquals(snapshot.get("ordinary"), Long.valueOf(11L),
                "Historical position aliases must not evict the only ordinary producer");
        assertEquals(snapshot.size(), 3);
        assertEquals(snapshot.containsKey(firstReplicator + "_LID"),
                snapshot.containsKey(firstReplicator + "_EID"));
        assertEquals(snapshot.containsKey(secondReplicator + "_LID"),
                snapshot.containsKey(secondReplicator + "_EID"));
    }

    @Test
    public void testCompletionForReplacedCursorDoesNotReleaseNewCheckpoint() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setBrokerDeduplicationEntriesInterval(1);
        doReturn(configuration).when(pulsarService).getConfiguration();
        PersistentTopic topic = mock(PersistentTopic.class);
        CompletableFuture<Boolean> oldWrites = new CompletableFuture<>();
        CompletableFuture<Boolean> newWrites = new CompletableFuture<>();
        when(topic.sealDeduplicationWrites()).thenReturn(oldWrites, newWrites);
        MessageDeduplication deduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        ManagedCursor oldCursor = mock(ManagedCursor.class);
        ManagedCursor newCursor = mock(ManagedCursor.class);
        Position oldPosition = PositionFactory.create(1, 1);
        Position newPosition = PositionFactory.create(1, 2);
        doAnswer(invocation -> {
            MarkDeleteCallback callback = invocation.getArgument(2);
            callback.markDeleteComplete(null);
            return null;
        }).when(newCursor).asyncMarkDelete(eq(newPosition), any(), any(), any());

        Topic.PublishContext context = getPublishContext("producer", 1L);
        deduplication.setManagedCursor(oldCursor);
        deduplication.recordMessagePersistedNormal(context, oldPosition);
        deduplication.setManagedCursor(newCursor);
        deduplication.recordMessagePersistedNormal(context, newPosition);

        oldWrites.complete(true);
        verify(oldCursor, times(0)).asyncMarkDelete(any(), any(), any(), any());
        verify(newCursor, times(0)).asyncMarkDelete(any(), any(), any(), any());
        deduplication.recordMessagePersistedNormal(context, newPosition);
        verify(topic, times(2)).sealDeduplicationWrites();

        newWrites.complete(true);
        verify(newCursor).asyncMarkDelete(eq(newPosition), eq(Map.of("producer", 1L)), any(), any());
    }

    @Test
    public void testRecoverOldSnapshotWithNormalAndReplicationState() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));

        String completeReplicatorProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        String incompleteReplicatorProducerName = REPLICATOR_PREFIX + ".c3-->c2";
        String entryOnlyProducerName = REPLICATOR_PREFIX + ".c4-->c2";
        Map<String, Long> oldSnapshot = new HashMap<>();
        oldSnapshot.put("normal-producer", 5L);
        oldSnapshot.put(completeReplicatorProducerName + "_LID", 7L);
        oldSnapshot.put(completeReplicatorProducerName + "_EID", 9L);
        oldSnapshot.put(incompleteReplicatorProducerName + "_LID", 11L);
        oldSnapshot.put(entryOnlyProducerName + "_EID", 12L);

        messageDeduplication.recoverDeduplicationStateFromSnapshot(oldSnapshot);

        assertEquals(messageDeduplication.highestSequencedPushed, oldSnapshot);
        oldSnapshot.forEach((producer, sequence) ->
                assertEquals(messageDeduplication.getHighestSequencedPersisted(producer), sequence));
        assertEquals(messageDeduplication.highestSequencedPersisted.size(), oldSnapshot.size());
        MessageDeduplication.ReplSourcePosition expectedPosition =
                new MessageDeduplication.ReplSourcePosition(7L, 9L, false);
        assertEquals(messageDeduplication.highestReplPositionPushed.get(completeReplicatorProducerName),
                expectedPosition);
        assertEquals(messageDeduplication.highestReplPositionPersisted.get(completeReplicatorProducerName),
                expectedPosition);
        assertFalse(messageDeduplication.highestReplPositionPushed.containsKey(incompleteReplicatorProducerName));
        assertFalse(messageDeduplication.highestReplPositionPersisted.containsKey(incompleteReplicatorProducerName));
        assertFalse(messageDeduplication.highestReplPositionPushed.containsKey(entryOnlyProducerName));
        assertFalse(messageDeduplication.highestReplPositionPersisted.containsKey(entryOnlyProducerName));
    }

    @Test
    public void testReplayRecoversGeoReplicationWatermarkAcrossLedgers() {
        String topicName = "persistent://prop/ns/tp";
        String clusterName = "c2";

        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        serviceConfiguration.setClusterName(clusterName);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(topicName).when(topic).getName();
        doReturn(Optional.empty()).when(topic).getShadowSourceTopic();

        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        Map<String, MessageDeduplication.ReplSourcePosition> replayedReplPositions = new HashMap<>();
        String geoProducerName = REPLICATOR_PREFIX + ".c1-->c2";

        MessageMetadata firstMetadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(1L)
                .setPublishTime(System.currentTimeMillis());
        firstMetadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
        messageDeduplication.recoverDeduplicationStateFromMetadata(firstMetadata, replayedReplPositions);

        MessageMetadata nextMetadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(2L)
                .setPublishTime(System.currentTimeMillis());
        nextMetadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:10");
        messageDeduplication.recoverDeduplicationStateFromMetadata(nextMetadata, replayedReplPositions);

        MessageDeduplication.ReplSourcePosition nextPosition =
                new MessageDeduplication.ReplSourcePosition(7L, 10L);
        assertEquals(replayedReplPositions.get(geoProducerName), nextPosition);
        assertFalse(messageDeduplication.highestSequencedPushed.containsKey(geoProducerName));
        assertFalse(messageDeduplication.highestSequencedPersisted.containsKey(geoProducerName));

        MessageMetadata laterMetadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(3L)
                .setPublishTime(System.currentTimeMillis());
        laterMetadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("8:0");
        messageDeduplication.recoverDeduplicationStateFromMetadata(laterMetadata, replayedReplPositions);

        MessageDeduplication.ReplSourcePosition laterPosition =
                new MessageDeduplication.ReplSourcePosition(8L, 0L);
        assertEquals(replayedReplPositions.get(geoProducerName), laterPosition);
    }

    @Test
    public void testPersistedGeoReplicationWatermarkAcrossLedgers() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));

        String geoProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);
        doReturn(geoProducerName).when(publishContext).getProducerName();
        doReturn(new long[]{7L, 9L}, new long[]{7L, 10L}, new long[]{8L, 0L})
                .when(publishContext).getProperty(MSG_PROP_REPL_SOURCE_POSITION);
        Position position = PositionFactory.create(1L, 1L);

        messageDeduplication.recordMessagePersistedRepl(publishContext, position);
        messageDeduplication.recordMessagePersistedRepl(publishContext, position);
        MessageDeduplication.ReplSourcePosition nextPosition =
                new MessageDeduplication.ReplSourcePosition(7L, 10L);
        assertEquals(messageDeduplication.highestReplPositionPersisted.get(geoProducerName), nextPosition);

        messageDeduplication.recordMessagePersistedRepl(publishContext, position);
        MessageDeduplication.ReplSourcePosition laterPosition =
                new MessageDeduplication.ReplSourcePosition(8L, 0L);
        assertEquals(messageDeduplication.highestReplPositionPersisted.get(geoProducerName), laterPosition);
    }

    @Test
    public void testPersistedWatermarksDoNotRegressWhenCallbacksCompleteOutOfOrder() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        Position laterPosition = PositionFactory.create(2L, 0L);
        Position earlierPosition = PositionFactory.create(1L, 9L);

        Topic.PublishContext normalContext = mock(Topic.PublishContext.class);
        doReturn("app-producer").when(normalContext).getProducerName();
        doReturn(10L, 9L).when(normalContext).getSequenceId();
        messageDeduplication.recordMessagePersistedNormal(normalContext, laterPosition);
        messageDeduplication.recordMessagePersistedNormal(normalContext, earlierPosition);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer"), Long.valueOf(10L));

        String geoProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        Topic.PublishContext replicationContext = mock(Topic.PublishContext.class);
        doReturn(geoProducerName).when(replicationContext).getProducerName();
        doReturn(new long[]{8L, 0L}, new long[]{7L, 99L})
                .when(replicationContext).getProperty(MSG_PROP_REPL_SOURCE_POSITION);
        messageDeduplication.recordMessagePersistedRepl(replicationContext, laterPosition);
        messageDeduplication.recordMessagePersistedRepl(replicationContext, earlierPosition);
        assertEquals(messageDeduplication.highestReplPositionPersisted.get(geoProducerName),
                new MessageDeduplication.ReplSourcePosition(8L, 0L));
    }

    @Test
    public void testReplayRecoversMixedV1V2AndInvalidReplicationEntries() {
        String topicName = "persistent://prop/ns/tp";
        String clusterName = "c2";

        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        serviceConfiguration.setClusterName(clusterName);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(topicName).when(topic).getName();
        doReturn(Optional.empty()).when(topic).getShadowSourceTopic();
        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        Map<String, MessageDeduplication.ReplSourcePosition> replayedReplPositions = new HashMap<>();

        MessageMetadata v1Metadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(7L)
                .setHighestSequenceId(9L)
                .setPublishTime(System.currentTimeMillis());
        messageDeduplication.recoverDeduplicationStateFromMetadata(v1Metadata, replayedReplPositions);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 9L);

        MessageMetadata v2Metadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(10L)
                .setPublishTime(System.currentTimeMillis());
        v2Metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
        messageDeduplication.recoverDeduplicationStateFromMetadata(v2Metadata, replayedReplPositions);
        // Source-position properties also occur in V1 records, so preserve the original sequence state.
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 10L);

        // A producer name can be reused with lower sequence ids after its deduplication state is purged.
        MessageMetadata reusedV1Metadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(8L)
                .setPublishTime(System.currentTimeMillis());
        messageDeduplication.recoverDeduplicationStateFromMetadata(reusedV1Metadata, replayedReplPositions);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 8L);

        MessageMetadata invalidV2Metadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(11L)
                .setPublishTime(System.currentTimeMillis());
        invalidV2Metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("invalid");
        messageDeduplication.recoverDeduplicationStateFromMetadata(invalidV2Metadata, replayedReplPositions);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 11L);

        String geoProducerName = REPLICATOR_PREFIX + ".c1-->c2";
        MessageDeduplication.ReplSourcePosition expectedPosition =
                new MessageDeduplication.ReplSourcePosition(7L, 9L);
        assertEquals(replayedReplPositions.get(geoProducerName), expectedPosition);

        MessageMetadata nonFinalChunk = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(12L)
                .setNumChunksFromMsg(2)
                .setChunkId(0)
                .setPublishTime(System.currentTimeMillis());
        nonFinalChunk.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:10");
        messageDeduplication.recoverDeduplicationStateFromMetadata(nonFinalChunk, replayedReplPositions);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 11L);
        var chunkPosition = new MessageDeduplication.ReplSourcePosition(7L, 10L);
        assertEquals(replayedReplPositions.get(geoProducerName), chunkPosition);
    }

    @Test
    public void testReplayRecoversSequenceIdAfterInactiveProducerNameIsReused() throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        int originalInactivityTimeout = configuration.getBrokerDeduplicationProducerInactivityTimeoutMinutes();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(0);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String producerName = "reused-producer";
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication messageDeduplication = persistentTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(messageDeduplication.isEnabled()));
            Position snapshotPosition = messageDeduplication.getManagedCursor().getMarkDeletedPosition();

            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                producer.newMessage().sequenceId(100).value("previous incarnation").send();
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), 100L);
            }
            Awaitility.await().untilAsserted(() -> {
                messageDeduplication.purgeInactiveProducers();
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), -1L);
            });
            configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(originalInactivityTimeout);

            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                assertEquals(producer.getLastSequenceId(), -1L);
                producer.newMessage().sequenceId(0).value("new incarnation").send();
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), 0L);
            }
            // Both incarnations must be replayed, rather than loading their state from a newer snapshot.
            assertEquals(messageDeduplication.getManagedCursor().getMarkDeletedPosition(), snapshotPosition);

            admin.topics().unload(topicName);
            PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication recoveredDeduplication = reloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recoveredDeduplication.isEnabled()));
            assertEquals(recoveredDeduplication.getLastPublishedSequenceId(producerName), 0L);

            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                assertEquals(producer.getLastSequenceId(), 0L);
                Position beforePublish = reloadedTopic.getManagedLedger().getLastConfirmedEntry();
                producer.newMessage().sequenceId(1).value("next message").send();
                Position afterPublish = reloadedTopic.getManagedLedger().getLastConfirmedEntry();
                assertTrue(afterPublish.compareTo(beforePublish) > 0);
                producer.newMessage().sequenceId(0).value("duplicate").send();
                assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), afterPublish);
            }
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
            configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(originalInactivityTimeout);
        }
    }

    @DataProvider
    public Object[][] replicationPositionSuffixes() {
        return new Object[][]{{"_LID"}, {"_EID"}};
    }

    @Test(dataProvider = "replicationPositionSuffixes")
    public void testSnapshotRetainsProducerNameEndingWithReplicationPositionSuffix(String suffix) throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(1);
        try (PulsarClient legacyClient = newLegacyDeduplicationClient()) {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String producerName = configuration.getReplicatorPrefix() + "-application" + suffix;
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication messageDeduplication = persistentTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(messageDeduplication.isEnabled()));

            try (Producer<String> producer = legacyClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                MessageIdImpl messageId = (MessageIdImpl) producer.newMessage()
                        .sequenceId(7).value("message").send();
                Position messagePosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                Awaitility.await().untilAsserted(() -> assertTrue(messageDeduplication.getManagedCursor()
                        .getMarkDeletedPosition().compareTo(messagePosition) >= 0));
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), 7L);
            }

            admin.topics().unload(topicName);
            PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication recoveredDeduplication = reloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recoveredDeduplication.isEnabled()));
            assertEquals(recoveredDeduplication.getLastPublishedSequenceId(producerName), 7L);

            try (Producer<String> producer = legacyClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                assertEquals(producer.getLastSequenceId(), 7L);
                Position beforePublish = reloadedTopic.getManagedLedger().getLastConfirmedEntry();
                producer.newMessage().sequenceId(7).value("duplicate").send();
                assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), beforePublish);
            }
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
        }
    }

    @DataProvider
    public Object[][] legacyReplicationProducerNames() {
        return new Object[][]{{"-application"}, {"-application_LID"}, {"-application_EID"}};
    }

    @Test(dataProvider = "legacyReplicationProducerNames")
    public void testInactiveLegacyProducerWithReplicationPrefixCanReuseName(String nameSuffix) throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        int originalInactivityTimeout = configuration.getBrokerDeduplicationProducerInactivityTimeoutMinutes();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        try (PulsarClient legacyClient = newLegacyDeduplicationClient()) {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String producerName = configuration.getReplicatorPrefix() + nameSuffix;
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication messageDeduplication = persistentTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(messageDeduplication.isEnabled()));

            try (Producer<String> producer = legacyClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                producer.newMessage().sequenceId(100).value("previous incarnation").send();
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), 100L);
            }
            Awaitility.await().until(() -> !messageDeduplication.getInactiveProducers().isEmpty());
            assertTrue(messageDeduplication.getInactiveProducers().containsKey(producerName));
            long inactiveSince = messageDeduplication.getInactiveProducers().get(producerName);
            Awaitility.await().until(() -> System.currentTimeMillis() > inactiveSince);
            configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(0);
            messageDeduplication.purgeInactiveProducers();
            assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), -1L);
            configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(originalInactivityTimeout);

            try (Producer<String> producer = legacyClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                assertEquals(producer.getLastSequenceId(), -1L);
                Position beforePublish = persistentTopic.getManagedLedger().getLastConfirmedEntry();
                producer.newMessage().sequenceId(0).value("new incarnation").send();
                assertTrue(persistentTopic.getManagedLedger().getLastConfirmedEntry().compareTo(beforePublish) > 0);
                assertEquals(messageDeduplication.getLastPublishedSequenceId(producerName), 0L);
            }
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
            configuration.setBrokerDeduplicationProducerInactivityTimeoutMinutes(originalInactivityTimeout);
        }
    }

    private PulsarClient newLegacyDeduplicationClient() throws Exception {
        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl(lookupUrl.toString());
        // Older clients do not advertise the V2 feature; these producer names use normal sequence IDs.
        return InjectedClientCnxClientBuilder.create(clientBuilder,
                (clientConfiguration, eventLoopGroup) -> new ClientCnx(
                        InstrumentProvider.NOOP, clientConfiguration, eventLoopGroup) {
                    @Override
                    protected ByteBuf buildConnectCommand(AuthData authData) throws Exception {
                        BaseCommand command = Commands.newConnectWithoutSerialize(authMethodName(), authData,
                                this.protocolVersion, clientVersion, proxyToTargetBrokerAddress,
                                null, null, null, null, null);
                        command.getConnect().getFeatureFlags().setSupportsReplDedupByLidAndEid(false);
                        return Commands.serializeWithSize(command);
                    }
                });
    }

    @DataProvider
    public Object[][] legacyV1SourcePositionProperty() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "trueFalse")
    public void testLegacyGeoSnapshotDoesNotRejectFreshPositionWithEmptyTail(boolean canVerifyBoundary)
            throws Exception {
        String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        ServiceConfiguration config = pulsar.getConfiguration();
        String replicator = config.getReplicatorPrefix() + ".c1-->" + config.getClusterName();
        admin.topics().createNonPartitionedTopic(topicName);
        if (canVerifyBoundary) {
            admin.topicPolicies().setRetention(topicName, new RetentionPolicies(60, 100));
        }
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
        if (canVerifyBoundary) {
            Awaitility.await().untilAsserted(() ->
                    assertTrue(topic.getManagedLedger().getConfig().getRetentionTimeMillis() > 0));
        }
        MessageMetadata metadata = new MessageMetadata().setProducerName("source-producer")
                .setReplicatedFrom("c1").setSequenceId(7L).setPublishTime(System.currentTimeMillis());
        var positionProperty = metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("8:0");
        Position checkpoint = publishMessage(topic, replicator, metadata, true);
        if (!canVerifyBoundary) {
            MessageMetadata ordinary = new MessageMetadata().setProducerName("ordinary").setSequenceId(0)
                    .setPublishTime(System.currentTimeMillis());
            checkpoint = publishMessage(topic, "ordinary", ordinary, false);
        }
        ManagedCursor cursor = topic.getMessageDeduplication().getManagedCursor();
        markDelete(cursor, checkpoint, Map.of(replicator + "_LID", 8L, replicator + "_EID", 100L))
                .get(10, TimeUnit.SECONDS);
        assertEquals(cursor.getPersistentMarkDeletedPosition(), checkpoint);
        admin.topics().unload(topicName);
        PersistentTopic reloaded = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
        assertFalse(reloaded.getMessageDeduplication().getManagedCursor().hasMoreEntries());
        if (canVerifyBoundary) {
            assertEquals(publishMessage(reloaded, replicator, metadata, true), PositionFactory.create(-1L, -1L));
        }
        positionProperty.setValue("8:1");
        Position stored = publishMessage(reloaded, replicator, metadata, true);
        assertTrue(stored.compareTo(checkpoint) > 0,
                "A mixed legacy pair must not acknowledge a fresh position as a duplicate: " + stored);
        assertEquals(publishMessage(reloaded, replicator, metadata, true), PositionFactory.create(-1L, -1L));
    }

    @Test(dataProvider = "trueFalse")
    public void testGeoReplayDoesNotLowerValidCheckpoint(boolean legacy) throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String replicatorName = configuration.getReplicatorPrefix() + ".c1-->" + configuration.getClusterName();
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            MessageMetadata metadata = new MessageMetadata().setProducerName("source-producer")
                    .setReplicatedFrom("c1").setSequenceId(7L).setPublishTime(System.currentTimeMillis());
            var sourcePosition = metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("8:5");
            Position checkpoint = publishMessage(topic, replicatorName, metadata, true);
            Map<String, Long> snapshot;
            if (legacy) {
                snapshot = Map.of(replicatorName + "_LID", 8L, replicatorName + "_EID", 5L);
            } else {
                MessageMetadata ordinary = new MessageMetadata().setProducerName("ordinary")
                        .setSequenceId(0L).setPublishTime(System.currentTimeMillis());
                // A non-replication boundary cannot establish the watermark in the snapshot.
                checkpoint = publishMessage(topic, "ordinary", ordinary, false);
                snapshot = deduplication.snapshotPersistedSequenceIds();
            }
            ManagedCursor cursor = deduplication.getManagedCursor();
            markDelete(cursor, checkpoint, snapshot).get(10, TimeUnit.SECONDS);
            assertEquals(cursor.getPersistentMarkDeletedPosition(), checkpoint);

            // Model an older retry accepted while the historical deduplication state was unavailable.
            sourcePosition.setValue("8:0");
            ByteBuf entry = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, Unpooled.EMPTY_BUFFER);
            try {
                topic.getManagedLedger().addEntry(ByteBufUtil.getBytes(entry));
            } finally {
                entry.release();
            }
            admin.topics().unload(topicName);
            PersistentTopic reloaded = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            Position beforeRetry = reloaded.getManagedLedger().getLastConfirmedEntry();
            sourcePosition.setValue("8:5");
            assertEquals(publishMessage(reloaded, replicatorName, metadata, true), PositionFactory.create(-1L, -1L));
            assertEquals(reloaded.getManagedLedger().getLastConfirmedEntry(), beforeRetry);
            sourcePosition.setValue("8:6");
            assertTrue(publishMessage(reloaded, replicatorName, metadata, true).compareTo(beforeRetry) > 0);
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
        }
    }

    @Test(dataProvider = "trueFalse")
    public void testGeoReplayRetainsHighestSourcePositionAfterOlderDuplicate(boolean hasLegacySnapshot)
            throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String replicatorPrefix = configuration.getReplicatorPrefix();
            String localCluster = configuration.getClusterName();
            String replicatorName = replicatorPrefix + ".c1-->" + localCluster;
            String idleReplicatorName = replicatorPrefix + ".idle-source-->" + localCluster;
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(deduplication.isEnabled()));

            MessageMetadata metadata = new MessageMetadata().setProducerName("source-producer")
                    .setReplicatedFrom("c1").setSequenceId(7L).setPublishTime(System.currentTimeMillis());
            var sourcePosition = metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
            // Write the target history a legacy broker could have left after accepting an old retry.
            List<String> replayHistory = List.of("7:9", "8:0", "7:9");
            for (int i = 0; i < replayHistory.size(); i++) {
                sourcePosition.setValue(replayHistory.get(i));
                ByteBuf entry = serializeMetadataAndPayload(
                        Commands.ChecksumType.Crc32c, metadata, Unpooled.EMPTY_BUFFER);
                try {
                    Position targetPosition = topic.getManagedLedger().addEntry(ByteBufUtil.getBytes(entry));
                    if (hasLegacySnapshot && i == 0) {
                        // The snapshot can contain a mix of the old entry ID and new ledger ID.
                        markDelete(deduplication.getManagedCursor(), targetPosition, Map.of(
                                replicatorName + "_LID", 8L, replicatorName + "_EID", 100L,
                                // A downgraded broker can carry an old proof forward with different coordinates.
                                "\0pulsar.repl-position:7:9:" + replicatorName, Long.MIN_VALUE,
                                idleReplicatorName + "_LID", 9L, idleReplicatorName + "_EID", 5L))
                                .get(10, TimeUnit.SECONDS);
                    }
                } finally {
                    entry.release();
                }
            }
            admin.topics().unload(topicName);
            PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication recovered = reloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recovered.isEnabled()));
            if (hasLegacySnapshot) {
                assertEquals(recovered.highestReplPositionPersisted.get(idleReplicatorName),
                        new MessageDeduplication.ReplSourcePosition(9, 5, false));
            }

            Position beforeRetry = reloadedTopic.getManagedLedger().getLastConfirmedEntry();
            sourcePosition.setValue("8:0");
            assertEquals(publishMessage(reloadedTopic, replicatorName, metadata, true),
                    PositionFactory.create(-1L, -1L));
            assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), beforeRetry);

            sourcePosition.setValue("8:1");
            Position freshPosition = publishMessage(reloadedTopic, replicatorName, metadata, true);
            assertTrue(freshPosition.compareTo(beforeRetry) > 0);
            assertEquals(recovered.highestReplPositionPersisted.get(replicatorName),
                    new MessageDeduplication.ReplSourcePosition(8, 1));
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
        }
    }

    @Test(dataProvider = "legacyV1SourcePositionProperty")
    public void testLegacyV1SequenceSurvivesReplaySnapshotAndSecondReloadWithLimitOne(
            boolean includeSourcePosition) throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        int originalMaxProducers = configuration.getBrokerDeduplicationMaxNumberOfProducers();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        configuration.setBrokerDeduplicationMaxNumberOfProducers(1);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String producerName = "app-producer";
            String replicatorProducerName = configuration.getReplicatorPrefix() + ".c1-->"
                    + configuration.getClusterName();
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic initialTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication initialDeduplication = initialTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(initialDeduplication.isEnabled()));

            MessageMetadata metadata = new MessageMetadata()
                    .setProducerName(producerName)
                    .setReplicatedFrom("c1")
                    .setSequenceId(7L)
                    .setHighestSequenceId(9L)
                    .setPublishTime(System.currentTimeMillis());
            // Modern sources append this property even when an older target negotiates V1.
            if (includeSourcePosition) {
                metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
            }
            Position persistedPosition = publishLegacyReplicatedMessage(initialTopic, replicatorProducerName, metadata);
            assertEquals(initialDeduplication.getLastPublishedSequenceId(producerName), 9L);
            assertTrue(initialDeduplication.highestReplPositionPersisted.isEmpty());
            assertTrue(initialDeduplication.getManagedCursor().getMarkDeletedPosition()
                    .compareTo(persistedPosition) < 0);

            // The new deduplication instance snapshots the replayed V1 entry, including its possible V2 position.
            configuration.setBrokerDeduplicationEntriesInterval(1);
            admin.topics().unload(topicName);
            PersistentTopic firstReloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication firstRecoveredDeduplication = firstReloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(firstRecoveredDeduplication.isEnabled()));
            assertEquals(firstRecoveredDeduplication.getLastPublishedSequenceId(producerName), 9L);
            ManagedCursor firstCursor = firstRecoveredDeduplication.getManagedCursor();
            assertNotNull(firstCursor.getPersistentMarkDeletedPosition());
            assertTrue(firstCursor.getPersistentMarkDeletedPosition().compareTo(persistedPosition) >= 0);
            Map<String, Long> expectedSnapshot = includeSourcePosition ? Map.of(
                    producerName, 9L,
                    replicatorProducerName + "_LID", 7L,
                    replicatorProducerName + "_EID", 9L,
                    "\0pulsar.repl-position:7:9:" + replicatorProducerName, Long.MIN_VALUE) : Map.of(producerName, 9L);
            assertEquals(firstCursor.getProperties(), expectedSnapshot);

            // Recovery must now use the snapshot, because the deduplication cursor has passed the original entry.
            admin.topics().unload(topicName);
            PersistentTopic secondReloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).join().orElseThrow();
            MessageDeduplication secondRecoveredDeduplication = secondReloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(secondRecoveredDeduplication.isEnabled()));
            assertEquals(secondRecoveredDeduplication.getLastPublishedSequenceId(producerName), 9L);
            assertEquals(secondRecoveredDeduplication.getHighestSequencedPersisted(producerName), Long.valueOf(9L));
            ManagedCursor secondCursor = secondRecoveredDeduplication.getManagedCursor();
            assertTrue(secondCursor.getPersistentMarkDeletedPosition().compareTo(persistedPosition) >= 0);
            assertFalse(secondCursor.hasMoreEntries());
            if (includeSourcePosition) {
                assertEquals(secondRecoveredDeduplication.highestReplPositionPersisted.get(replicatorProducerName),
                        new MessageDeduplication.ReplSourcePosition(7L, 9L));
            } else {
                assertTrue(secondRecoveredDeduplication.highestReplPositionPushed.isEmpty());
                assertTrue(secondRecoveredDeduplication.highestReplPositionPersisted.isEmpty());
            }

            Position beforeRetry = secondReloadedTopic.getManagedLedger().getLastConfirmedEntry();
            Position retryPosition = publishLegacyReplicatedMessage(secondReloadedTopic, replicatorProducerName,
                    metadata);
            assertEquals(retryPosition, PositionFactory.create(-1L, -1L));
            assertEquals(secondReloadedTopic.getManagedLedger().getLastConfirmedEntry(), beforeRetry);
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
            configuration.setBrokerDeduplicationMaxNumberOfProducers(originalMaxProducers);
        }
    }

    @Test
    public void testPeriodicSnapshotDefersUntilDeduplicationCallback() throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        int originalMaxEntries = configuration.getManagedLedgerMaxEntriesPerLedger();
        int originalMinimumRollover = configuration.getManagedLedgerMinLedgerRolloverTimeMinutes();
        double originalMarkDeleteRate = configuration.getManagedLedgerDefaultMarkDeleteRateLimit();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(1);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        configuration.setManagedLedgerMaxEntriesPerLedger(1);
        configuration.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        configuration.setManagedLedgerDefaultMarkDeleteRateLimit(0);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String replicatorName = configuration.getReplicatorPrefix() + ".c1-->"
                    + configuration.getClusterName();
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(deduplication.isEnabled()));

            MessageMetadata metadata = new MessageMetadata().setProducerName("source-producer")
                    .setReplicatedFrom("c1").setSequenceId(7).setPublishTime(System.currentTimeMillis());
            metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
            CountDownLatch closing = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            String ledgerName = topic.getManagedLedger().getName();
            Logger logger = (Logger) LogManager.getLogger(OpAddEntry.class);
            AbstractAppender appender = new AbstractAppender("pause-full-ledger-close", null,
                    PatternLayout.createDefaultLayout(), false, null) {
                @Override
                public void append(LogEvent event) {
                    if (ledgerName.equals(event.getContextData().getValue("managedLedger"))
                            && "Closing ledger for being full".equals(event.getMessage().getFormattedMessage())) {
                        closing.countDown();
                        try {
                            assertTrue(resume.await(15, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
            };
            ExecutorService executor = Executors.newSingleThreadExecutor();
            appender.start();
            logger.addAppender(appender);
            Position persisted;
            try {
                Future<Position> publish = executor.submit(() -> publishMessage(topic, replicatorName, metadata, true));
                assertTrue(closing.await(8, TimeUnit.SECONDS), "Expected a full-ledger rollover");
                persisted = topic.getManagedLedger().getLastConfirmedEntry();
                assertEquals(persisted.getEntryId(), 0L);
                assertFalse(publish.isDone());
                assertFalse(deduplication.highestReplPositionPersisted.containsKey(replicatorName));
                topic.checkDeduplicationSnapshot();
                assertTrue(deduplication.getManagedCursor().getMarkDeletedPosition().compareTo(persisted) < 0,
                        "A timer snapshot cannot pass an unprocessed position");
                resume.countDown();
                assertEquals(publish.get(10, TimeUnit.SECONDS), persisted);
            } finally {
                resume.countDown();
                logger.removeAppender(appender);
                appender.stop();
                executor.shutdownNow();
            }
            ManagedCursor cursor = deduplication.getManagedCursor();
            Awaitility.await().untilAsserted(() -> {
                Position checkpoint = cursor.getPersistentMarkDeletedPosition();
                assertNotNull(checkpoint);
                assertTrue(checkpoint.compareTo(persisted) >= 0);
                assertEquals(cursor.getProperties().get(replicatorName + "_LID"), Long.valueOf(7));
                assertEquals(cursor.getProperties().get(replicatorName + "_EID"), Long.valueOf(9));
            });
            assertEquals(deduplication.highestReplPositionPersisted.get(replicatorName),
                    new MessageDeduplication.ReplSourcePosition(7, 9));

            admin.topics().unload(topicName);
            PersistentTopic reloaded = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication recovered = reloaded.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recovered.isEnabled()));
            assertTrue(recovered.getManagedCursor().getPersistentMarkDeletedPosition().compareTo(persisted) >= 0);
            assertFalse(recovered.getManagedCursor().hasMoreEntries());
            assertEquals(publishMessage(reloaded, replicatorName, metadata, true),
                    PositionFactory.create(-1L, -1L),
                    "Retry must be deduplicated, rather than appended to a new ledger position");
            MessageMetadata next = new MessageMetadata().setProducerName("source-producer")
                    .setReplicatedFrom("c1").setSequenceId(8).setPublishTime(System.currentTimeMillis());
            next.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:10");
            assertTrue(publishMessage(reloaded, replicatorName, next, true).compareTo(persisted) > 0,
                    "A new source position must still be written");
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
            configuration.setManagedLedgerMaxEntriesPerLedger(originalMaxEntries);
            configuration.setManagedLedgerMinLedgerRolloverTimeMinutes(originalMinimumRollover);
            configuration.setManagedLedgerDefaultMarkDeleteRateLimit(originalMarkDeleteRate);
        }
    }

    @Test
    public void testEnablingDeduplicationWaitsForAdmittedPublish() throws Exception {
        String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
        MessageDeduplication deduplication = topic.getMessageDeduplication();
        admin.topicPolicies().setDeduplicationStatus(topicName, false);
        Awaitility.await().untilAsserted(() -> assertEquals(deduplication.getStatus(),
                MessageDeduplication.Status.Disabled));

        var bookKeeper = pulsarTestContext.getMockBookKeeper();
        var handle = bookKeeper.getLedgerMap().get(topic.getManagedLedger().getLastConfirmedEntry().getLedgerId());
        long before = handle.getLength();
        CompletableFuture<Void> response = bookKeeper.addEntryResponseGate();
        ExecutorService sender = Executors.newSingleThreadExecutor();
        try {
            String producer = "producer";
            MessageMetadata first = new MessageMetadata().setProducerName(producer)
                    .setSequenceId(0).setPublishTime(System.currentTimeMillis());
            Future<Position> admitted = sender.submit(() -> publishMessage(topic, producer, first, false));
            Awaitility.await().untilAsserted(() -> assertTrue(handle.getLength() > before));
            admin.topicPolicies().setDeduplicationStatus(topicName, true);
            Awaitility.await().untilAsserted(() -> assertTrue(deduplication.isRecovering()));
            assertFalse(admitted.isDone());

            MessageMetadata next = new MessageMetadata().setProducerName(producer)
                    .setSequenceId(1).setPublishTime(System.currentTimeMillis());
            ExecutionException failure = Assert.expectThrows(ExecutionException.class,
                    () -> publishMessage(topic, producer, next, false));
            assertTrue(failure.getCause() instanceof MessageDeduplication.MessageDupUnknownException);
            response.complete(null);
            Position firstPosition = admitted.get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertTrue(deduplication.isEnabled()));
            assertTrue(publishMessage(topic, producer, next, false).compareTo(firstPosition) > 0);
            assertEquals(publishMessage(topic, producer, next, false), PositionFactory.create(-1L, -1L));
        } finally {
            response.complete(null);
            sender.shutdownNow();
        }
    }

    @Test(dataProvider = "trueFalse")
    public void testDeduplicationSnapshotResumesAfterUncertainAppend(boolean storedBeforeFailure) throws Exception {
        ServiceConfiguration config = pulsar.getConfiguration();
        Integer snapshotInterval = config.getBrokerDeduplicationSnapshotIntervalSeconds();
        int entriesInterval = config.getBrokerDeduplicationEntriesInterval();
        double markDeleteRate = config.getManagedLedgerDefaultMarkDeleteRateLimit();
        long addTimeout = config.getManagedLedgerAddEntryTimeoutSeconds();
        config.setBrokerDeduplicationSnapshotIntervalSeconds(1);
        config.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        config.setManagedLedgerDefaultMarkDeleteRateLimit(0);
        config.setManagedLedgerAddEntryTimeoutSeconds(2);
        ExecutorService sender = Executors.newSingleThreadExecutor();
        var bookKeeper = pulsarTestContext.getMockBookKeeper();
        CompletableFuture<Void> responseGate = null;
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            String producer = "producer";
            MessageMetadata metadata = new MessageMetadata().setProducerName(producer)
                    .setSequenceId(0).setPublishTime(System.currentTimeMillis());
            Position first = publishMessage(topic, producer, metadata, false);
            ManagedCursor initialCursor = topic.getMessageDeduplication().getManagedCursor();
            Awaitility.await().untilAsserted(() -> {
                topic.checkDeduplicationSnapshot();
                assertEquals(initialCursor.getPersistentMarkDeletedPosition(), first);
            });

            var handle = bookKeeper.getLedgerMap().get(first.getLedgerId());
            long originalLength = handle.getLength();
            if (storedBeforeFailure) {
                responseGate = bookKeeper.addEntryResponseGate();
            } else {
                bookKeeper.addEntryFailAfter(0, BKException.Code.WriteException);
            }
            // Fail only the data ledger creation for this topic, so other BookKeeper calls cannot consume the fault.
            byte[] ledgerName = topic.getManagedLedger().getName().getBytes(StandardCharsets.UTF_8);
            AtomicBoolean failCreation = new AtomicBoolean(true);
            doAnswer(invocation -> {
                Map<String, byte[]> customMetadata = invocation.getArgument(7);
                if (Arrays.equals(ledgerName,
                        customMetadata.get(LedgerMetadataUtils.METADATA_PROPERTY_MANAGED_LEDGER_NAME))
                        && !customMetadata.containsKey(LedgerMetadataUtils.METADATA_PROPERTY_CURSOR_NAME)
                        && failCreation.compareAndSet(true, false)) {
                    CreateCallback callback = invocation.getArgument(5);
                    callback.createComplete(BKException.Code.BookieHandleNotAvailableException, null,
                            invocation.getArgument(6));
                    return null;
                }
                return invocation.callRealMethod();
            }).when(bookKeeper).asyncCreateLedger(anyInt(), anyInt(), anyInt(), any(), any(), any(), any(), any());
            metadata.setSequenceId(1);
            Future<Position> append = sender.submit(() -> publishMessage(topic, producer, metadata, false));
            if (storedBeforeFailure) {
                Awaitility.await().untilAsserted(() -> assertTrue(handle.getLength() > originalLength));
            }
            ExecutionException failure = Assert.expectThrows(ExecutionException.class,
                    () -> append.get(10, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof ExecutionException, failure.toString());
            Awaitility.await().untilAsserted(() -> assertFalse(
                    pulsar.getBrokerService().getTopicReference(topicName).orElse(null) == topic));

            PersistentTopic reopened = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication recovered = reopened.getMessageDeduplication();
            metadata.setSequenceId(0);
            assertEquals(publishMessage(reopened, producer, metadata, false), PositionFactory.create(-1L, -1L));
            metadata.setSequenceId(1);
            Position retried = publishMessage(reopened, producer, metadata, false);
            if (storedBeforeFailure) {
                assertEquals(retried, PositionFactory.create(-1L, -1L));
            } else {
                assertTrue(retried.compareTo(first) > 0);
            }
            metadata.setSequenceId(2);
            Position next = publishMessage(reopened, producer, metadata, false);
            assertTrue(next.compareTo(first) > 0);
            assertEquals(recovered.getHighestSequencedPersisted(producer), Long.valueOf(2));
            Awaitility.await().untilAsserted(() -> {
                reopened.checkDeduplicationSnapshot();
                assertEquals(recovered.getManagedCursor().getPersistentMarkDeletedPosition(), next);
            });
        } finally {
            if (responseGate != null) {
                responseGate.completeExceptionally(new IllegalStateException("Simulated lost BookKeeper response"));
            }
            sender.shutdownNow();
            doCallRealMethod().when(bookKeeper)
                    .asyncCreateLedger(anyInt(), anyInt(), anyInt(), any(), any(), any(), any(), any());
            config.setBrokerDeduplicationSnapshotIntervalSeconds(snapshotInterval);
            config.setBrokerDeduplicationEntriesInterval(entriesInterval);
            config.setManagedLedgerDefaultMarkDeleteRateLimit(markDeleteRate);
            config.setManagedLedgerAddEntryTimeoutSeconds(addTimeout);
        }
    }

    @Test
    public void testSnapshotPersistenceFailureCanRetryAndRecoverBothStateTypes() throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        int originalMaxProducers = configuration.getBrokerDeduplicationMaxNumberOfProducers();
        double originalMarkDeleteRateLimit = configuration.getManagedLedgerDefaultMarkDeleteRateLimit();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(1);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        configuration.setBrokerDeduplicationMaxNumberOfProducers(1);
        configuration.setManagedLedgerDefaultMarkDeleteRateLimit(0);
        try {
            String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String producerName = "app-producer";
            String replicatorProducerName = configuration.getReplicatorPrefix() + ".c1-->"
                    + configuration.getClusterName();
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(deduplication.isEnabled()));
            ManagedCursor cursor = deduplication.getManagedCursor();
            MessageMetadata metadata = new MessageMetadata().setProducerName(producerName).setSequenceId(0)
                    .setPublishTime(System.currentTimeMillis());
            Position initialPosition = publishMessage(topic, producerName, metadata, false);
            Awaitility.await().untilAsserted(() -> {
                deduplication.takeSnapshot();
                assertEquals(cursor.getPersistentMarkDeletedPosition(), initialPosition);
            });
            assertTrue(cursor.getStats().getPersistLedgerSucceed() > 0);

            metadata.setSequenceId(9);
            publishMessage(topic, producerName, metadata, false);
            MessageMetadata replicatedMetadata = new MessageMetadata().setProducerName("remote-producer")
                    .setReplicatedFrom("c1").setSequenceId(5).setPublishTime(System.currentTimeMillis());
            replicatedMetadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");
            Position failedSnapshotPosition = publishMessage(topic, replicatorProducerName, replicatedMetadata, true);
            long ledgerErrors = cursor.getStats().getPersistLedgerErrors();
            long metadataErrors = cursor.getStats().getPersistZookeeperErrors();
            // A cursor first falls back to the metadata store after a BookKeeper write failure.
            // Fail that fallback too, so the snapshot failure reaches MessageDeduplication.
            String cursorPath = "/managed-ledgers/" + topic.getManagedLedger().getName() + "/" + cursor.getName();
            mockZooKeeper.failConditional(KeeperException.Code.SYSTEMERROR,
                    (operation, path) -> operation == MockZooKeeper.Op.SET && path.equals(cursorPath));
            // Close only this cursor's ledger so unrelated background writes cannot consume the fault.
            pulsarTestContext.getMockBookKeeper().getLedgerMap()
                    .get(((ManagedCursorImpl) cursor).getCursorLedger()).close();
            Awaitility.await().untilAsserted(() -> {
                deduplication.takeSnapshot();
                assertEquals(cursor.getStats().getPersistLedgerErrors(), ledgerErrors + 1);
                assertEquals(cursor.getStats().getPersistZookeeperErrors(), metadataErrors + 1);
            });
            assertEquals(cursor.getMarkDeletedPosition(), failedSnapshotPosition);
            assertEquals(cursor.getPersistentMarkDeletedPosition(), initialPosition,
                    "The failed snapshot must not have reached durable storage");

            // Retry the same logical position without a new publish once the storage faults clear.
            Map<String, Long> expectedSnapshot = Map.of(producerName, 9L,
                    replicatorProducerName + "_LID", 7L, replicatorProducerName + "_EID", 9L,
                    "\0pulsar.repl-position:7:9:" + replicatorProducerName, Long.MIN_VALUE);
            Awaitility.await().untilAsserted(() -> {
                deduplication.takeSnapshot();
                assertEquals(cursor.getPersistentMarkDeletedPosition(), failedSnapshotPosition);
                assertEquals(cursor.getProperties(), expectedSnapshot);
            });

            // Require persistence before unloading: closing a dirty cursor can itself repair a failed write.
            admin.topics().unload(topicName);
            PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topicName, false).get(10, TimeUnit.SECONDS).orElseThrow();
            MessageDeduplication recovered = reloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recovered.isEnabled()));
            assertEquals(recovered.getManagedCursor().getProperties(), expectedSnapshot);
            assertFalse(recovered.getManagedCursor().hasMoreEntries());
            assertEquals(recovered.getLastPublishedSequenceId(producerName), 9L);
            assertEquals(recovered.highestReplPositionPushed.get(replicatorProducerName),
                    new MessageDeduplication.ReplSourcePosition(7, 9));
            assertEquals(recovered.highestReplPositionPersisted.get(replicatorProducerName),
                    new MessageDeduplication.ReplSourcePosition(7, 9));
            Position beforeRetry = reloadedTopic.getManagedLedger().getLastConfirmedEntry();
            assertEquals(publishMessage(reloadedTopic, producerName, metadata, false),
                    PositionFactory.create(-1L, -1L));
            assertEquals(publishMessage(reloadedTopic, replicatorProducerName, replicatedMetadata, true),
                    PositionFactory.create(-1L, -1L));
            assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), beforeRetry);
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
            configuration.setBrokerDeduplicationMaxNumberOfProducers(originalMaxProducers);
            configuration.setManagedLedgerDefaultMarkDeleteRateLimit(originalMarkDeleteRateLimit);
        }
    }

    @DataProvider
    public Object[][] legacyShadowSnapshotWatermarks() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "legacyShadowSnapshotWatermarks")
    public void testShadowRecoversLegacySnapshotWithoutReplay(boolean hasWrongWatermark) throws Exception {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        Integer originalSnapshotInterval = configuration.getBrokerDeduplicationSnapshotIntervalSeconds();
        int originalEntriesInterval = configuration.getBrokerDeduplicationEntriesInterval();
        configuration.setBrokerDeduplicationSnapshotIntervalSeconds(0);
        configuration.setBrokerDeduplicationEntriesInterval(Integer.MAX_VALUE);
        try {
            String sourceTopicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
            String shadowTopicName = sourceTopicName + "-shadow";
            String producerName = "original-producer";
            String shadowProducerName = ShadowReplicator.getShadowProducerName(configuration.getReplicatorPrefix(),
                    sourceTopicName, shadowTopicName);
            admin.topics().createNonPartitionedTopic(sourceTopicName);
            admin.topics().createShadowTopic(shadowTopicName, sourceTopicName);
            admin.topics().setShadowTopics(sourceTopicName, List.of(shadowTopicName));
            PersistentTopic sourceTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(sourceTopicName, false).join().orElseThrow();
            PersistentTopic shadowTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(shadowTopicName, false).join().orElseThrow();
            MessageDeduplication initialDeduplication = shadowTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> {
                assertTrue(initialDeduplication.isEnabled());
                assertNotNull(sourceTopic.getShadowReplicators().get(shadowTopicName));
                ShadowReplicator replicator =
                        (ShadowReplicator) sourceTopic.getShadowReplicators().get(shadowTopicName);
                assertEquals(replicator.getState().toString(), "Started");
            });

            Position sourcePosition;
            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(sourceTopicName)
                    .producerName(producerName).enableBatching(false).create()) {
                MessageIdImpl messageId = (MessageIdImpl) producer.newMessage()
                        .sequenceId(7).value("persisted source message").send();
                sourcePosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
            }
            MessageDeduplication.ReplSourcePosition expectedPosition = new MessageDeduplication.ReplSourcePosition(
                    sourcePosition.getLedgerId(), sourcePosition.getEntryId());
            Awaitility.await().untilAsserted(() -> assertEquals(
                    initialDeduplication.highestReplPositionPersisted.get(shadowProducerName), expectedPosition));
            // Stop live replication so the historical snapshot remains the only recovery input.
            admin.topics().removeShadowTopics(sourceTopicName);
            sourceTopic.removeShadowReplicator(shadowTopicName).get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertTrue(sourceTopic.getShadowReplicators().isEmpty()));

            Map<String, Long> legacySnapshot = new HashMap<>();
            legacySnapshot.put(producerName, 7L);
            if (hasWrongWatermark) {
                // Old recovery could mistake a Geo source position for this Shadow source's physical position.
                // Use a larger value to catch recovery that incorrectly keeps the maximum of the two.
                legacySnapshot.put(shadowProducerName + "_LID", sourcePosition.getLedgerId() + 100L);
                legacySnapshot.put(shadowProducerName + "_EID", sourcePosition.getEntryId() + 100L);
            }
            ManagedCursor cursor = initialDeduplication.getManagedCursor();
            assertEquals(shadowTopic.getManagedLedger().getLastConfirmedEntry(), sourcePosition);
            assertTrue(cursor.getMarkDeletedPosition().compareTo(sourcePosition) < 0);
            markDelete(cursor, sourcePosition, legacySnapshot).get(10, TimeUnit.SECONDS);
            assertEquals(cursor.getProperties(), legacySnapshot);

            admin.topics().unload(shadowTopicName);
            PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopic(shadowTopicName, false).join().orElseThrow();
            MessageDeduplication recoveredDeduplication = reloadedTopic.getMessageDeduplication();
            Awaitility.await().untilAsserted(() -> assertTrue(recoveredDeduplication.isEnabled()));
            assertEquals(recoveredDeduplication.getManagedCursor().getMarkDeletedPosition(), sourcePosition);
            assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), sourcePosition);
            assertFalse(recoveredDeduplication.getManagedCursor().hasMoreEntries(),
                    "Recovery must use the snapshot boundary because no source entries remain to replay");
            assertEquals(recoveredDeduplication.highestReplPositionPushed,
                    Map.of(shadowProducerName, expectedPosition));
            assertEquals(recoveredDeduplication.highestReplPositionPersisted,
                    Map.of(shadowProducerName, expectedPosition));
            assertEquals(recoveredDeduplication.getLastPublishedSequenceId(producerName), 7L);

            MessageMetadata retriedMetadata = new MessageMetadata().setProducerName(producerName)
                    .setSequenceId(7L).setPublishTime(System.currentTimeMillis());
            Position retryPosition = publishLegacyReplicatedMessage(reloadedTopic, shadowProducerName, retriedMetadata);
            assertEquals(retryPosition, PositionFactory.create(-1L, -1L));
            assertEquals(reloadedTopic.getManagedLedger().getLastConfirmedEntry(), sourcePosition);
        } finally {
            configuration.setBrokerDeduplicationSnapshotIntervalSeconds(originalSnapshotInterval);
            configuration.setBrokerDeduplicationEntriesInterval(originalEntriesInterval);
        }
    }

    @Test
    public void testEmptyShadowDoesNotRecoverInvalidSourcePosition() throws Exception {
        String sourceTopicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        String shadowTopicName = sourceTopicName + "-shadow";
        admin.topics().createNonPartitionedTopic(sourceTopicName);
        admin.topics().createShadowTopic(shadowTopicName, sourceTopicName);
        PersistentTopic shadowTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(shadowTopicName, false).join().orElseThrow();
        Awaitility.await().untilAsserted(() -> assertTrue(shadowTopic.getMessageDeduplication().isEnabled()));
        assertTrue(shadowTopic.getManagedLedger().getLastConfirmedEntry().getEntryId() < 0);

        admin.topics().unload(shadowTopicName);
        PersistentTopic reloadedTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(shadowTopicName, false).join().orElseThrow();
        MessageDeduplication recoveredDeduplication = reloadedTopic.getMessageDeduplication();
        Awaitility.await().untilAsserted(() -> assertTrue(recoveredDeduplication.isEnabled()));
        assertFalse(recoveredDeduplication.getManagedCursor().hasMoreEntries());
        assertTrue(recoveredDeduplication.highestReplPositionPushed.isEmpty());
        assertTrue(recoveredDeduplication.highestReplPositionPersisted.isEmpty());
    }

    private Position publishLegacyReplicatedMessage(PersistentTopic topic, String replicatorProducerName,
                                                    MessageMetadata metadata) throws Exception {
        return publishMessage(topic, replicatorProducerName, metadata, false);
    }

    private Position publishMessage(PersistentTopic topic, String producerName, MessageMetadata metadata,
                                    boolean supportsReplDedupByLidAndEid) throws Exception {
        CompletableFuture<Position> completed = new CompletableFuture<>();
        ByteBuf entry = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, Unpooled.EMPTY_BUFFER);
        try {
            topic.publishMessage(entry, new Topic.PublishContext() {
                private final Map<String, Object> properties = new HashMap<>();

                @Override
                public String getProducerName() {
                    return producerName;
                }

                @Override
                public long getSequenceId() {
                    return metadata.getSequenceId();
                }

                @Override
                public long getHighestSequenceId() {
                    return metadata.getHighestSequenceId();
                }

                @Override
                public String getOriginalProducerName() {
                    return metadata.getProducerName();
                }

                @Override
                public long getOriginalSequenceId() {
                    return metadata.getSequenceId();
                }

                @Override
                public long getOriginalHighestSequenceId() {
                    return metadata.getHighestSequenceId();
                }

                @Override
                public boolean supportsReplDedupByLidAndEid() {
                    return supportsReplDedupByLidAndEid;
                }

                @Override
                public Object getProperty(String key) {
                    return properties.get(key);
                }

                @Override
                public void setProperty(String key, Object value) {
                    properties.put(key, value);
                }

                @Override
                public void completed(Exception exception, long ledgerId, long entryId) {
                    if (exception == null) {
                        completed.complete(PositionFactory.create(ledgerId, entryId));
                    } else {
                        completed.completeExceptionally(exception);
                    }
                }
            });
            return completed.get(10, TimeUnit.SECONDS);
        } finally {
            entry.release();
        }
    }

    @Test
    public void testReplayRecoverGeoReplicationWatermarkSkipsMarkers() {
        String topicName = "persistent://prop/ns/tp";

        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        serviceConfiguration.setClusterName("c2");
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn(topicName).when(topic).getName();
        doReturn(Optional.empty()).when(topic).getShadowSourceTopic();

        MessageDeduplication messageDeduplication = new MessageDeduplication(pulsarService, topic,
                mock(ManagedLedger.class));
        Map<String, MessageDeduplication.ReplSourcePosition> replayedReplPositions = new HashMap<>();
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("app-producer")
                .setReplicatedFrom("c1")
                .setSequenceId(1L)
                .setMarkerType(MarkerType.REPLICATED_SUBSCRIPTION_UPDATE_VALUE)
                .setPublishTime(System.currentTimeMillis());
        metadata.addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION).setValue("7:9");

        messageDeduplication.recoverDeduplicationStateFromMetadata(metadata, replayedReplPositions);

        assertTrue(replayedReplPositions.isEmpty());
        assertEquals(messageDeduplication.highestSequencedPushed.get("app-producer").longValue(), 1L);
        assertEquals(messageDeduplication.getHighestSequencedPersisted("app-producer").longValue(), 1L);
    }

    @Test
    public void testIsDuplicateWithFailure() {

        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);

        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();
        doReturn(mock(PulsarResources.class)).when(pulsarService).getPulsarResources();
        doReturn(mock(CompactionServiceFactory.class)).when(pulsarService).getCompactionServiceFactory();

        ManagedLedger managedLedger = mock(ManagedLedger.class);
        MessageDeduplication messageDeduplication = spy(new MessageDeduplication(pulsarService,
                mock(PersistentTopic.class), managedLedger));
        doReturn(true).when(messageDeduplication).isEnabled();

        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);

        doAnswer(invocationOnMock -> {
            Object[] args = invocationOnMock.getArguments();
            Runnable test = (Runnable) args[0];
            test.run();
            return null;
        }).when(eventLoopGroup).submit(any(Runnable.class));

        BrokerService brokerService = mock(BrokerService.class);
        doReturn(eventLoopGroup).when(brokerService).executor();
        doReturn(pulsarService).when(brokerService).pulsar();
        doReturn(pulsarService).when(brokerService).getPulsar();
        doReturn(new BacklogQuotaManager(pulsarService)).when(brokerService).getBacklogQuotaManager();
        doReturn(AsyncTokenBucket.DEFAULT_SNAPSHOT_CLOCK).when(pulsarService).getMonotonicClock();

        PersistentTopic persistentTopic = spyWithClassAndConstructorArgs(PersistentTopic.class,
                "topic-1", brokerService, managedLedger, messageDeduplication);

        String producerName1 = "producer1";
        ByteBuf byteBuf1 = getMessage(producerName1, 0);
        Topic.PublishContext publishContext1 = getPublishContext(producerName1, 0);

        String producerName2 = "producer2";
        ByteBuf byteBuf2 = getMessage(producerName2, 1);
        Topic.PublishContext publishContext2 = getPublishContext(producerName2, 1);

        persistentTopic.publishMessage(byteBuf1, publishContext1);
        persistentTopic.addComplete(PositionFactory.create(0, 1), null, publishContext1);
        verify(managedLedger, times(1)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        Long lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 0);
        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 0);

        persistentTopic.publishMessage(byteBuf2, publishContext2);
        persistentTopic.addComplete(PositionFactory.create(0, 2), null, publishContext2);
        verify(managedLedger, times(2)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName2);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);
        byteBuf2.release();

        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName2);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);
        byteBuf1.release();

        byteBuf1 = getMessage(producerName1, 1);
        publishContext1 = getPublishContext(producerName1, 1);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        persistentTopic.addComplete(PositionFactory.create(0, 3), null, publishContext1);
        verify(managedLedger, times(3)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);
        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 1);
        byteBuf1.release();

        byteBuf1 = getMessage(producerName1, 5);
        publishContext1 = getPublishContext(producerName1, 5);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        persistentTopic.addComplete(PositionFactory.create(0, 4), null, publishContext1);
        verify(managedLedger, times(4)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);
        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);
        byteBuf1.release();

        // publish dup
        byteBuf1 = getMessage(producerName1, 0);
        publishContext1 = getPublishContext(producerName1, 0);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        verify(managedLedger, times(4)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);
        verify(publishContext1, times(1)).completed(eq(null), eq(-1L), eq(-1L));
        byteBuf1.release();

        // publish message unknown dup status
        byteBuf1 = getMessage(producerName1, 6);
        publishContext1 = getPublishContext(producerName1, 6);
        // don't complete message
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        verify(managedLedger, times(5)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 6);
        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 5);
        byteBuf1.release();

        // publish same message again
        byteBuf1 = getMessage(producerName1, 6);
        publishContext1 = getPublishContext(producerName1, 6);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        verify(managedLedger, times(5)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        verify(publishContext1, times(1))
                .completed(any(MessageDeduplication.MessageDupUnknownException.class), eq(-1L), eq(-1L));

        // complete seq 6 message eventually
        persistentTopic.addComplete(PositionFactory.create(0, 5), null, publishContext1);
        byteBuf1.release();

        // try dup
        byteBuf1 = getMessage(producerName1, 6);
        publishContext1 = getPublishContext(producerName1, 6);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        verify(managedLedger, times(5)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        verify(publishContext1, times(1)).completed(eq(null), eq(-1L), eq(-1L));
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 6);
        byteBuf1.release();

        // try new message
        byteBuf1 = getMessage(producerName1, 8);
        publishContext1 = getPublishContext(producerName1, 8);
        persistentTopic.publishMessage(byteBuf1, publishContext1);
        verify(managedLedger, times(6)).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        persistentTopic.addComplete(PositionFactory.create(0, 5), null, publishContext1);
        lastSequenceIdPushed = messageDeduplication.highestSequencedPushed.get(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 8);
        lastSequenceIdPushed = messageDeduplication.getHighestSequencedPersisted(producerName1);
        assertNotNull(lastSequenceIdPushed);
        assertEquals(lastSequenceIdPushed.longValue(), 8);
        byteBuf1.release();

    }

    public ByteBuf getMessage(String producerName, long seqId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setProducerName(producerName)
                .setSequenceId(seqId)
                .setPublishTime(System.currentTimeMillis());

        ByteBuf payload = Unpooled.copiedBuffer(new byte[0]);
        ByteBuf byteBuf = serializeMetadataAndPayload(
                Commands.ChecksumType.Crc32c, messageMetadata, payload);
        payload.release();
        return byteBuf;
    }

    public Topic.PublishContext getPublishContext(String producerName, long seqId) {
        return spy(new Topic.PublishContext() {
            @Override
            public String getProducerName() {
                return producerName;
            }

            public long getSequenceId() {
                return seqId;
            }

            @Override
            public void completed(Exception e, long ledgerId, long entryId) {

            }
        });
    }

    public Topic.PublishContext getPublishContext(String producerName, long seqId, long lastSequenceId) {
        return spy(new Topic.PublishContext() {
            @Override
            public String getProducerName() {
                return producerName;
            }

            @Override
            public long getSequenceId() {
                return seqId;
            }

            @Override
            public long getHighestSequenceId() {
                return lastSequenceId;
            }

            @Override
            public void completed(Exception e, long ledgerId, long entryId) {

            }
        });
    }

    private MessageDeduplication newEnabledMessageDeduplication() {
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        serviceConfiguration.setBrokerDeduplicationEntriesInterval(BROKER_DEDUPLICATION_ENTRIES_INTERVAL);
        serviceConfiguration.setBrokerDeduplicationMaxNumberOfProducers(BROKER_DEDUPLICATION_MAX_NUMBER_PRODUCERS);
        serviceConfiguration.setReplicatorPrefix(REPLICATOR_PREFIX);
        doReturn(serviceConfiguration).when(pulsarService).getConfiguration();

        PersistentTopic topic = mock(PersistentTopic.class);
        doReturn("persistent://prop/ns/tp").when(topic).getName();
        MessageDeduplication messageDeduplication = spyWithClassAndConstructorArgs(MessageDeduplication.class,
                pulsarService, topic, mock(ManagedLedger.class));
        doReturn(true).when(messageDeduplication).isEnabled();
        return messageDeduplication;
    }

    private Topic.PublishContext getReplPublishContext(String producerName, AtomicReference<long[]> sourcePosition) {
        Topic.PublishContext publishContext = mock(Topic.PublishContext.class);
        doReturn(producerName).when(publishContext).getProducerName();
        doReturn(true).when(publishContext).supportsReplDedupByLidAndEid();
        doAnswer(invocation -> MSG_PROP_REPL_SOURCE_POSITION.equals(invocation.getArgument(0))
                ? sourcePosition.get() : null).when(publishContext).getProperty(any());
        return publishContext;
    }

    // The test methods share the broker (most of them don't use it) and use topics of their own. After a failed
    // method, the next one gets a new broker (TestRetrySupport).
    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        this.conf.setBrokerDeduplicationEnabled(true);
        this.conf.setEnableShadowTopics(true);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testMessageDeduplication() throws Exception {
        String topicName = "persistent://prop/ns-abc/testMessageDeduplication";
        String producerName = "test-producer";
        Producer<String> producer = pulsarClient
                .newProducer(Schema.STRING)
                .producerName(producerName)
                .topic(topicName)
                .create();
        final PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topicName).get().orElse(null);
        assertNotNull(persistentTopic);
        final MessageDeduplication messageDeduplication = persistentTopic.getMessageDeduplication();
        assertFalse(messageDeduplication.getInactiveProducers().containsKey(producerName));
        producer.close();
        Awaitility.await().untilAsserted(() -> assertTrue(messageDeduplication
                .getInactiveProducers().containsKey(producerName)));
        admin.topicPolicies().setDeduplicationStatus(topicName, false);
        Awaitility.await().untilAsserted(() -> {
                    final Boolean deduplicationStatus = admin.topicPolicies().getDeduplicationStatus(topicName);
                    Assert.assertNotNull(deduplicationStatus);
                    Assert.assertFalse(deduplicationStatus);
                });
        messageDeduplication.purgeInactiveProducers();
        assertTrue(messageDeduplication.getInactiveProducers().isEmpty());
    }

    @Test(dataProvider = "trueFalse", timeOut = 60000)
    public void testReconnectDuringInactiveProducerPurge(boolean disconnectAfterReconnect) throws Exception {
        String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        String producerName = "reconnecting-producer";
        try (Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName)
                .startMessageId(MessageId.earliest).create()) {
            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                    .producerName(producerName).enableBatching(false).create()) {
                producer.newMessage().sequenceId(5).value("before-reconnect").send();
            }
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topicName)
                    .get().orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            Awaitility.await().until(() -> {
                Long inactiveSince = deduplication.getInactiveProducers().get(producerName);
                return inactiveSince != null && inactiveSince < System.currentTimeMillis();
            });
            long originalInactiveSince = deduplication.getInactiveProducers().get(producerName);

            CountDownLatch candidateSelected = new CountDownLatch(1);
            CountDownLatch resumePurge = new CountDownLatch(1);
            // Pause the actual purge after it reads the expired entry, without replacing its maps or callbacks.
            AbstractAppender appender = new AbstractAppender("pause-dedup-purge", null,
                    PatternLayout.createDefaultLayout(), false, null) {
                @Override
                public void append(LogEvent event) {
                    if (event.getLoggerName().equals(MessageDeduplication.class.getName())
                            && event.getMessage().getFormattedMessage()
                                    .equals("Purging dedup information for producer")
                            && producerName.equals(event.getContextData().getValue("producerName"))) {
                        candidateSelected.countDown();
                        try {
                            assertTrue(resumePurge.await(30, TimeUnit.SECONDS), "Purge was not resumed");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
            };
            Logger logger = (Logger) LogManager.getLogger(MessageDeduplication.class);
            ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("dedup-purge-test"));
            int inactivityTimeout = conf.getBrokerDeduplicationProducerInactivityTimeoutMinutes();
            appender.start();
            logger.addAppender(appender);
            conf.setBrokerDeduplicationProducerInactivityTimeoutMinutes(0);
            try {
                Future<?> purge = executor.submit(topic::checkMessageDeduplicationInfo);
                assertTrue(candidateSelected.await(30, TimeUnit.SECONDS), "Purge did not select the expired producer");
                try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                        .producerName(producerName).enableBatching(false).create()) {
                    producer.newMessage().sequenceId(6).value("after-reconnect").send();
                    assertFalse(deduplication.getInactiveProducers().containsKey(producerName));
                    Long refreshedInactiveSince = null;
                    if (disconnectAfterReconnect) {
                        producer.close();
                        Awaitility.await().untilAsserted(() -> {
                            Long inactiveSince = deduplication.getInactiveProducers().get(producerName);
                            assertNotNull(inactiveSince);
                            assertTrue(inactiveSince > originalInactiveSince,
                                    "The replacement producer must have a refreshed inactivity timestamp");
                        });
                        refreshedInactiveSince = deduplication.getInactiveProducers().get(producerName);
                    }
                    resumePurge.countDown();
                    purge.get(30, TimeUnit.SECONDS);

                    if (disconnectAfterReconnect) {
                        assertEquals(deduplication.getInactiveProducers().get(producerName), refreshedInactiveSince,
                                "The stale purge must preserve the refreshed inactivity record");
                        try (Producer<String> retryProducer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                                .producerName(producerName).enableBatching(false).create()) {
                            assertEquals(retryProducer.newMessage().sequenceId(6).value("retry").send(),
                                    new MessageIdImpl(-1, -1, -1),
                                    "A retry after reconnect and disconnect must still be deduplicated");
                        }
                    } else {
                        assertEquals(producer.newMessage().sequenceId(6).value("retry").send(),
                                new MessageIdImpl(-1, -1, -1), "A retry after reconnect must still be deduplicated");
                    }
                    assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "before-reconnect");
                    assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "after-reconnect");
                    assertFalse(reader.hasMessageAvailable(), "The retry must not add another stored message");
                }
            } finally {
                resumePurge.countDown();
                executor.shutdownNow();
                conf.setBrokerDeduplicationProducerInactivityTimeoutMinutes(inactivityTimeout);
                logger.removeAppender(appender);
                appender.stop();
                assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
            }
        }
    }

    @Test(timeOut = 60000)
    public void testSnapshotAfterDeduplicationIsReenabled() throws Exception {
        String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        String producerName = "snapshot-producer";
        int snapshotInterval = conf.getBrokerDeduplicationEntriesInterval();
        // Keep the initial publish below the entry threshold so the interval-triggered snapshot can be paused.
        // After re-enabling, the next two publishes trigger an entry-count snapshot.
        conf.setBrokerDeduplicationEntriesInterval(2);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                .producerName(producerName).enableBatching(false).create()) {
            producer.newMessage().sequenceId(0).value("before-disable").send();
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topicName)
                    .get().orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            admin.topicPolicies().setDeduplicationSnapshotInterval(topicName, 1);
            Awaitility.await().untilAsserted(() -> assertEquals(
                    topic.getHierarchyTopicPolicies().getDeduplicationSnapshotIntervalSeconds().get(),
                    Integer.valueOf(1)));

            CountDownLatch snapshotStarted = new CountDownLatch(1);
            CountDownLatch resumeSnapshot = new CountDownLatch(1);
            CountDownLatch cursorUnavailable = new CountDownLatch(1);
            AtomicBoolean pauseSnapshot = new AtomicBoolean(true);
            // Pause the monitor's production entry point after its enabled/cursor checks, then disable via Admin.
            AbstractAppender appender = new AbstractAppender("pause-dedup-snapshot", null,
                    PatternLayout.createDefaultLayout(), false, null) {
                @Override
                public void append(LogEvent event) {
                    if (!event.getLoggerName().equals(MessageDeduplication.class.getName())
                            || !topicName.equals(event.getContextData().getValue("topic"))) {
                        return;
                    }
                    // These messages come from MessageDeduplication.takeSnapshot(Position); keep the matchers in sync.
                    String message = event.getMessage().getFormattedMessage();
                    if (message.equals("Taking snapshot of sequence ids map")
                            && pauseSnapshot.compareAndSet(true, false)) {
                        snapshotStarted.countDown();
                        try {
                            assertTrue(resumeSnapshot.await(30, TimeUnit.SECONDS), "Snapshot was not resumed");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    } else if (message.equals("Cursor is null when taking snapshot for")) {
                        cursorUnavailable.countDown();
                    }
                }
            };
            Logger logger = (Logger) LogManager.getLogger(MessageDeduplication.class);
            Level originalLevel = logger.getLevel();
            ExecutorService executor = Executors.newSingleThreadExecutor(
                    new DefaultThreadFactory("dedup-snapshot-test"));
            appender.start();
            logger.addAppender(appender);
            Configurator.setLevel(logger.getName(), Level.DEBUG);
            try {
                Future<?> snapshot = executor.submit(topic::checkDeduplicationSnapshot);
                assertTrue(snapshotStarted.await(30, TimeUnit.SECONDS), "Snapshot did not start");
                admin.topicPolicies().setDeduplicationStatus(topicName, false);
                Awaitility.await().until(() -> deduplication.getStatus() == MessageDeduplication.Status.Disabled
                        && deduplication.getManagedCursor() == null);
                resumeSnapshot.countDown();
                snapshot.get(30, TimeUnit.SECONDS);
                assertEquals(cursorUnavailable.getCount(), 0L, "Snapshot must encounter the deleted cursor");

                admin.topicPolicies().setDeduplicationStatus(topicName, true);
                Awaitility.await().until(deduplication::isEnabled);
                ManagedCursor cursor = deduplication.getManagedCursor();
                producer.newMessage().sequenceId(1).value("after-enable-1").send();
                producer.newMessage().sequenceId(2).value("after-enable-2").send();
                Position lastPosition = topic.getManagedLedger().getLastConfirmedEntry();
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertEquals(cursor.getMarkDeletedPosition(), lastPosition,
                            "Reenabled deduplication must resume snapshot progress");
                    assertEquals(cursor.getProperties(), Map.of(producerName, 2L));
                });
            } finally {
                resumeSnapshot.countDown();
                executor.shutdownNow();
                logger.removeAppender(appender);
                Configurator.setLevel(logger.getName(), originalLevel);
                appender.stop();
                assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
            }
        } finally {
            conf.setBrokerDeduplicationEntriesInterval(snapshotInterval);
        }
    }

    // The REST produce API publishes without a producer. The topic doesn't deduplicate such a publish, since it tracks
    // the sequence IDs per producer, but counts its entry toward the snapshot interval
    @Test(timeOut = 60000)
    public void testPublishWithoutProducer() throws Exception {
        String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        int snapshotInterval = conf.getBrokerDeduplicationEntriesInterval();
        conf.setBrokerDeduplicationEntriesInterval(2);
        try {
            admin.topics().createNonPartitionedTopic(topicName);
            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topicName)
                    .get().orElseThrow();
            MessageDeduplication deduplication = topic.getMessageDeduplication();
            Awaitility.await().until(deduplication::isEnabled);

            // Both publishes are persisted, though with the same sequence ID, and the second one reaches the
            // snapshot interval
            publish(topic, null, 1).get(10, TimeUnit.SECONDS);
            Position position = publish(topic, null, 1).get(10, TimeUnit.SECONDS);
            assertEquals(topic.getNumberOfEntries(), 2);
            assertTrue(deduplication.highestSequencedPushed.isEmpty());
            assertTrue(deduplication.highestSequencedPersisted.isEmpty());
            ManagedCursor cursor = deduplication.getManagedCursor();
            Awaitility.await().untilAsserted(() -> assertEquals(cursor.getMarkDeletedPosition(), position));

            // A producer's duplicate is still dropped: acknowledged with the position -1:-1, without being persisted
            publish(topic, "producer", 1).get(10, TimeUnit.SECONDS);
            assertEquals(publish(topic, "producer", 1).get(10, TimeUnit.SECONDS), PositionFactory.create(-1, -1));
            assertEquals(topic.getNumberOfEntries(), 3);
        } finally {
            conf.setBrokerDeduplicationEntriesInterval(snapshotInterval);
        }
    }

    // Publishes a message from the producer, or without a producer when the name is null, and returns the position
    // the topic acknowledges it with
    private CompletableFuture<Position> publish(PersistentTopic topic, String producerName, long sequenceId) {
        CompletableFuture<Position> position = new CompletableFuture<>();
        ByteBuf message = getMessage(producerName != null ? producerName : "RestProducer", sequenceId);
        try {
            topic.publishMessage(message, new Topic.PublishContext() {
                @Override
                public String getProducerName() {
                    return producerName;
                }

                @Override
                public long getSequenceId() {
                    return sequenceId;
                }

                @Override
                public void completed(Exception e, long ledgerId, long entryId) {
                    if (e != null) {
                        position.completeExceptionally(e);
                    } else {
                        position.complete(PositionFactory.create(ledgerId, entryId));
                    }
                }
            });
        } finally {
            message.release();
        }
        return position;
    }

    @Test
    public void testMessageDeduplicationShouldNotWorkForSystemTopic() throws PulsarAdminException {
        final String localName = UUID.randomUUID().toString();
        final String namespace = "prop/ns-abc";
        final String prefix = "persistent://%s/".formatted(namespace);
        final String topic = prefix + localName;
        admin.topics().createNonPartitionedTopic(topic);

        // broker level policies
        final String eventSystemTopic = prefix + SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME;
        final Optional<Topic> optionalTopic = pulsar.getBrokerService().getTopic(eventSystemTopic, true).join();
        assertTrue(optionalTopic.isPresent());
        final Topic ptRef = optionalTopic.get();
        assertTrue(ptRef.isSystemTopic());
        assertFalse(ptRef.isDeduplicationEnabled());

        // namespace level policies
        admin.namespaces().setDeduplicationStatus(namespace, true);
        assertTrue(ptRef.isSystemTopic());
        assertFalse(ptRef.isDeduplicationEnabled());

        // topic level policies
        admin.topicPolicies().setDeduplicationStatus(eventSystemTopic, true);
        assertTrue(ptRef.isSystemTopic());
        assertFalse(ptRef.isDeduplicationEnabled());
    }
}
