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

import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.Unpooled;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.MockBrokerInterceptor;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.SharedPulsarCluster;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Slf4j
@Test(groups = "broker-api")
public class PersistentDispatcherSingleActiveConsumerTest extends SharedPulsarBaseTest {

    @Test
    public void testSkipReadEntriesFromCloseCursor() throws Exception {
        final String topicName = newTopicName();
        final String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        for (int i = 0; i < 10; i++) {
            producer.send("message-" + i);
        }
        producer.close();

        // Get the dispatcher of the topic.
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().get();

        ManagedCursor cursor = Mockito.mock(ManagedCursorImpl.class);
        Mockito.doReturn(subscription).when(cursor).getName();
        Subscription sub = Mockito.mock(PersistentSubscription.class);
        Mockito.doReturn(topic).when(sub).getTopic();
        // Mock the dispatcher.
        PersistentDispatcherSingleActiveConsumer dispatcher =
                Mockito.spy(new PersistentDispatcherSingleActiveConsumer(cursor,
                        CommandSubscribe.SubType.Exclusive, 0, topic, sub));

        // Mock a consumer
        Consumer consumer = Mockito.mock(Consumer.class);
        consumer.getAvailablePermits();
        Mockito.doReturn(10).when(consumer).getAvailablePermits();
        Mockito.doReturn(10).when(consumer).getAvgMessagesPerEntry();
        Mockito.doReturn("test").when(consumer).consumerName();
        Mockito.doReturn(true).when(consumer).isWritable();
        Mockito.doReturn(false).when(consumer).readCompacted();

        // Make the consumer as the connected active consumer.
        dispatcher.getConsumers().add(consumer);
        Mockito.doReturn(consumer).when(dispatcher).getActiveConsumer();

        // Make the count + 1 when call the scheduleReadEntriesWithDelay(...).
        AtomicInteger callScheduleReadEntriesWithDelayCnt = new AtomicInteger(0);
        Mockito.doAnswer(inv -> {
            callScheduleReadEntriesWithDelayCnt.getAndIncrement();
            return inv.callRealMethod();
        }).when(dispatcher).scheduleReadEntriesWithDelay(Mockito.eq(consumer), Mockito.anyLong());

        // Make the count + 1 when call the readEntriesFailed(...).
        AtomicInteger callReadEntriesFailed = new AtomicInteger(0);
        Mockito.doAnswer(inv -> {
            callReadEntriesFailed.getAndIncrement();
            return inv.callRealMethod();
        }).when(dispatcher).readEntriesFailed(Mockito.any(), Mockito.any(), Mockito.anyLong());

        Mockito.doReturn(false).when(cursor).isClosed();

        // Mock the readEntriesOrWait(...) to simulate the cursor is closed.
        Mockito.doAnswer(inv -> {
            final var callback = (AsyncCallbacks.ReadEntriesCallback) inv.getArgument(2);
            callback.readEntriesFailed(new ManagedLedgerException.CursorAlreadyClosedException("cursor closed"),
                    null);
            return null;
        }).when(cursor).asyncReadEntriesWithSkipOrWait(Mockito.anyInt(), Mockito.anyLong(), Mockito.any(),
                Mockito.any(), Mockito.any(), Mockito.any());

        dispatcher.readMoreEntries(consumer);

        // Verify: the readEntriesFailed should be called once and
        // the scheduleReadEntriesWithDelay should not be called.
        Awaitility.await().untilAsserted(() -> Assert.assertTrue(callReadEntriesFailed.get() == 1
                && callScheduleReadEntriesWithDelayCnt.get() == 0));

        // Verify: the topic can be deleted successfully.
        admin.topics().delete(topicName, false);
    }

    /**
     * The read-failure backoff settings ({@code dispatcherReadFailureBackoffInitialTimeInMs} and its siblings)
     * are dynamic, but the dispatcher builds its read-failure {@code Backoff} once in its constructor from the
     * values it reads there, and no configuration listener exists for them. A dynamic-config update therefore
     * never reaches a dispatcher that is already running: it keeps backing off with the value captured at
     * construction until the topic is unloaded or the broker restarts. The running dispatcher must retry a
     * failed read with the live (dynamically updated) value. Reproduces apache/pulsar#28224.
     */
    @Test
    public void testReadFailureBackoffFollowsDynamicConfigUpdate() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription sub = topic.getSubscription(subscription);

        ServiceConfiguration config = getConfig();
        int originalInitialTimeInMs = config.getDispatcherReadFailureBackoffInitialTimeInMs();
        // The value the running dispatcher captures in its constructor.
        config.setDispatcherReadFailureBackoffInitialTimeInMs(100);
        AtomicLong scheduledRetryDelayMillis = new AtomicLong(-1);
        try {
            PersistentDispatcherSingleActiveConsumer dispatcher =
                    new PersistentDispatcherSingleActiveConsumer(sub.getCursor(),
                            CommandSubscribe.SubType.Exclusive, 0, topic, sub) {
                        @Override
                        protected void scheduleReadOnActiveConsumer() {
                            // The test only drives the read-failure path; do not arm a real read.
                        }

                        @Override
                        void scheduleReadEntriesWithDelay(Consumer consumer, long delayMillis) {
                            scheduledRetryDelayMillis.set(delayMillis);
                        }
                    };

            Consumer consumer = mock(Consumer.class);
            dispatcher.addConsumer(consumer).get();

            // A dynamic-config update mutates exactly this ServiceConfiguration instance in place
            // (BrokerService#configValueChanged sets the field on pulsar.getConfiguration()), which is the
            // same object the running dispatcher reads its settings from.
            config.setDispatcherReadFailureBackoffInitialTimeInMs(10_000);

            dispatcher.readEntriesFailed(new ManagedLedgerException("read failed"), consumer, 0);

            long delayMillis = scheduledRetryDelayMillis.get();
            // Backoff#next applies up to ±5% jitter around the initial delay.
            Assert.assertTrue(delayMillis >= 9_000 && delayMillis <= 11_000,
                    "A read failure on the running dispatcher must retry with the dynamically updated "
                            + "dispatcherReadFailureBackoffInitialTimeInMs (10000 ms), but the retry was scheduled "
                            + "with " + delayMillis + " ms: the dispatcher built its read-failure Backoff from the "
                            + "value captured at construction (100 ms) and the dynamic-config update never reached "
                            + "the running dispatcher");
        } finally {
            config.setDispatcherReadFailureBackoffInitialTimeInMs(originalInitialTimeInMs);
        }
        admin.topics().delete(topicName, false);
    }

    @Test
    public void testRetryAtOnceWhenOffloadReadHandleWasClosed() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription sub = topic.getSubscription(subscription);
        List<Long> retryDelaysMillis = new ArrayList<>();
        PersistentDispatcherSingleActiveConsumer dispatcher =
                new PersistentDispatcherSingleActiveConsumer(sub.getCursor(),
                        CommandSubscribe.SubType.Exclusive, 0, topic, sub) {
                    @Override
                    protected void scheduleReadOnActiveConsumer() {
                        // The test only drives the read-failure path; do not arm a real read.
                    }

                    @Override
                    void scheduleReadEntriesWithDelay(Consumer consumer, long delayMillis) {
                        retryDelaysMillis.add(delayMillis);
                    }
                };
        Consumer consumer = mock(Consumer.class);
        dispatcher.addConsumer(consumer).get();

        // The managed ledger converts the failure of the read handle like this before it calls the dispatcher.
        dispatcher.readEntriesFailed(ManagedLedgerImpl.createManagedLedgerException(
                new CompletionException(new ManagedLedgerException.OffloadReadHandleClosedException())), consumer, 0);

        assertThat(retryDelaysMillis).containsExactly(1L);
        admin.topics().delete(topicName, false);
    }

    @DataProvider
    public static Object[][] singleActiveConsumerTypes() {
        return new Object[][] {{CommandSubscribe.SubType.Exclusive}, {CommandSubscribe.SubType.Failover}};
    }

    @Test(dataProvider = "singleActiveConsumerTypes")
    public void testRepeatedFilterFailuresIncreaseRetryDelay(CommandSubscribe.SubType type) throws Exception {
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        try {
            admin.topics().createSubscription(topicName, "s1", MessageId.earliest);
            PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
            ManagedCursor cursor = mock(ManagedCursor.class);
            Consumer consumer = mock(Consumer.class);
            when(consumer.getAvgMessagesPerEntry()).thenReturn(1);
            List<Long> delays = new ArrayList<>();
            var dispatcher = new PersistentDispatcherSingleActiveConsumer(cursor, type, 0, topic,
                    topic.getSubscription("s1")) {
                private boolean failFilter;

                void completeRead(long entryId, boolean failFilter) throws Exception {
                    this.failFilter = failFilter;
                    EntryImpl entry = EntryImpl.createWithRetainedDuplicate(PositionFactory.create(1, entryId),
                            Unpooled.EMPTY_BUFFER, null, new MessageMetadata());
                    // The read callback is private: no read was issued, so the current read epoch is 0.
                    Method readEntriesComplete = PersistentDispatcherSingleActiveConsumer.class.getDeclaredMethod(
                            "readEntriesComplete", List.class, Consumer.class, long.class, long.class);
                    readEntriesComplete.setAccessible(true);
                    readEntriesComplete.invoke(this, List.of(entry), consumer, DEFAULT_CONSUMER_EPOCH, 0L);
                    assertThat(entry.refCnt()).isZero();
                }

                @Override
                protected void scheduleReadOnActiveConsumer() {
                    // Drive read completions synchronously.
                }

                @Override
                protected EntryFilter.FilterResult runFiltersForEntry(List<EntryFilter> filters, Entry entry,
                        MessageMetadata metadata, Consumer consumer) {
                    if (failFilter) {
                        throw new IllegalStateException("filter failed");
                    }
                    return EntryFilter.FilterResult.ACCEPT;
                }

                @Override
                void scheduleReadEntriesWithDelay(Consumer consumer, long delay) {
                    delays.add(delay);
                }

                @Override
                protected void dispatchEntriesToConsumer(Consumer consumer, List<Entry> entries,
                        EntryBatchSizes batchSizes, EntryBatchIndexesAcks indexesAcks, SendMessageInfo info,
                        long epoch) {
                    entries.forEach(Entry::release);
                    batchSizes.recyle();
                    indexesAcks.recycle();
                }
            };
            dispatcher.addConsumer(consumer).join();

            for (int i = 0; i < 4; i++) {
                dispatcher.completeRead(1, true);
            }
            verify(cursor, times(4)).seek(PositionFactory.create(1, 1), false);

            // A successful retry halves the backoff for the next failure.
            dispatcher.completeRead(1, false);
            dispatcher.completeRead(2, true);
            verify(cursor).seek(PositionFactory.create(1, 2), false);

            long initial = getConfig().getDispatcherReadFailureBackoffInitialTimeInMs();
            long max = getConfig().getDispatcherReadFailureBackoffMaxTimeInMs();
            long[] expected = {initial, initial * 2, max, max, max / 2};
            assertThat(delays).hasSize(expected.length);
            for (int i = 0; i < expected.length; i++) {
                // Backoff.next() subtracts up to 10% jitter, but never goes below the initial delay.
                assertThat(delays.get(i)).as("retry %s in %s", i + 1, delays)
                        .isBetween(Math.max(initial, expected[i] - expected[i] / 10), expected[i]);
            }
        } finally {
            admin.topics().delete(topicName, false);
        }
    }

    @Test
    public void testDispatchQuotaWhenSendMessageInfoReusedBeforeWriteCompletes() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription sub = topic.getSubscription(subscription);
        DispatchRateLimiter rateLimiter = mock(DispatchRateLimiter.class);
        PersistentDispatcherSingleActiveConsumer dispatcher =
                new PersistentDispatcherSingleActiveConsumer(sub.getCursor(),
                        CommandSubscribe.SubType.Exclusive, 0, topic, sub) {
                    @Override
                    public Optional<DispatchRateLimiter> getRateLimiter() {
                        return Optional.of(rateLimiter);
                    }
                };
        // The write to the consumer connection stays pending until the test completes it.
        Promise<Void> writePromise = ImmediateEventExecutor.INSTANCE.newPromise();
        Consumer consumer = mock(Consumer.class);
        when(consumer.sendMessages(any(), any(), any(), anyInt(), anyLong(), anyLong(), any(), anyLong()))
                .thenReturn(writePromise);

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        sendMessageInfo.setTotalMessages(3);
        sendMessageInfo.setTotalBytes(300);
        dispatcher.dispatchEntriesToConsumer(consumer, List.of(mock(Entry.class)), EntryBatchSizes.get(1),
                EntryBatchIndexesAcks.get(1), sendMessageInfo, DEFAULT_CONSUMER_EPOCH);

        // Another dispatch on this thread reuses the thread-local SendMessageInfo before the write completes.
        SendMessageInfo nextSendMessageInfo = SendMessageInfo.getThreadLocal();
        nextSendMessageInfo.setTotalMessages(7);
        nextSendMessageInfo.setTotalBytes(700);
        writePromise.setSuccess(null);

        // The dispatch quota must be charged with the counts of the messages that were written.
        verify(rateLimiter).consumeDispatchQuota(3, 300);
    }

    @DataProvider
    public static Object[][] closeDelayMs() {
        return new Object[][] { { 500 }, { 2000 } };
    }

    @Test(dataProvider = "closeDelayMs")
    public void testOverrideInactiveConsumer(long closeDelayMs) throws Exception {
        final var interceptor = new Interceptor();
        SharedPulsarCluster.get().getPulsarService().getBrokerService().setInterceptor(interceptor);
        final var topic = newTopicName();
        @Cleanup final var client = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl()).build();
        @Cleanup final var consumer = client.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        final var dispatcher = ((PersistentTopic) SharedPulsarCluster.get().getPulsarService().getBrokerService()
                .getTopicIfExists(TopicName.get(topic).toString()).get().orElseThrow())
                .getSubscription("sub").dispatcher;
        Assert.assertEquals(dispatcher.getConsumers().size(), 1);

        // Generally `isActive` could only be false after `channelInactive` is called, setting it with false directly
        // to avoid race condition.
        final var latch = new CountDownLatch(1);
        interceptor.latch.set(latch);
        interceptor.injectCloseLatency.set(true);
        interceptor.delayMs = closeDelayMs;
        // Simulate the real case because `channelInactive` is always called in the event loop thread
        final var cnx = (ServerCnx) dispatcher.getConsumers().get(0).cnx();
        cnx.ctx().executor().execute(() -> {
            try {
                cnx.channelInactive(cnx.ctx());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        @Cleanup final var mockConsumer = Mockito.mock(Consumer.class);
        Assert.assertTrue(latch.await(1, TimeUnit.SECONDS));
        if (closeDelayMs < 1000) {
            dispatcher.addConsumer(mockConsumer).get();
            Assert.assertEquals(dispatcher.getConsumers().size(), 1);
            Assert.assertSame(mockConsumer, dispatcher.getConsumers().get(0));
        } else {
            try {
                dispatcher.addConsumer(mockConsumer).get();
                Assert.fail();
            } catch (ExecutionException e) {
                Assert.assertTrue(e.getCause() instanceof BrokerServiceException.ConsumerBusyException);
            }
        }
    }

    private static class Interceptor extends MockBrokerInterceptor {

        final AtomicBoolean injectCloseLatency = new AtomicBoolean(false);
        final AtomicReference<CountDownLatch> latch = new AtomicReference<>();
        long delayMs = 500;

        @Override
        public void onConnectionClosed(ServerCnx cnx) {
            if (injectCloseLatency.compareAndSet(true, false)) {
                Optional.ofNullable(latch.get()).ifPresent(CountDownLatch::countDown);
                latch.set(null);
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }
}
