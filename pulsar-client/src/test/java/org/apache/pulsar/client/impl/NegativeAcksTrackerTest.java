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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.trace.Span;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class NegativeAcksTrackerTest {

    private static final RedeliveryBackoff ONE_HOUR_FOR_FIRST_REDELIVERY_ELSE_ONE_SECOND =
            redeliveryCount -> redeliveryCount == 1 ? TimeUnit.HOURS.toMillis(1) : TimeUnit.SECONDS.toMillis(1);

    @Test
    @SuppressWarnings("unchecked")
    public void testShorterBackoffAfterLongerBackoffIsRedeliveredOnTime() {
        @Cleanup("stop")
        Timer timer = new HashedWheelTimer(new DefaultThreadFactory("pulsar-timer", true), 1, TimeUnit.MILLISECONDS);
        List<Set<MessageId>> redeliveries = new CopyOnWriteArrayList<>();
        ConsumerImpl<byte[]> consumer = mockConsumer(timer);
        when(consumer.getPartitionIndex()).thenReturn(3);
        doAnswer(invocation -> {
            redeliveries.add(Set.copyOf((Set<MessageId>) invocation.getArgument(0)));
            return null;
        }).when(consumer).redeliverUnacknowledgedMessages(any(Set.class));

        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(consumer, newConf());

        tracker.add(mockMessage(new MessageIdImpl(1L, 1L, 3), 1)); // 1 hour backoff
        tracker.add(mockMessage(new MessageIdImpl(1L, 2L, 3), 0)); // 1 second backoff

        // The message with the short backoff must not wait for the timer of the message with the long backoff
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(redeliveries).as("redeliveries within 5 seconds").hasSize(1));
        assertThat(redeliveries.get(0)).containsExactly(new MessageIdImpl(1L, 2L, 3));
        assertThat(tracker.getNackedMessagesCount()).as("messages still waiting for their backoff").isEqualTo(1);
    }

    @Test
    public void testEarlierNackReplacesPendingTimeout() {
        Timer timer = mock(Timer.class);
        Timeout longTimeout = mock(Timeout.class);
        Timeout shortTimeout = mock(Timeout.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
                .thenReturn(longTimeout, shortTimeout);

        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(mockConsumer(timer), newConf());

        tracker.add(mockMessage(new MessageIdImpl(1L, 1L, -1), 1)); // 1 hour backoff
        verify(timer, times(1)).newTimeout(any(TimerTask.class), eq(TimeUnit.HOURS.toMillis(1)),
                eq(TimeUnit.MILLISECONDS));
        verify(longTimeout, never()).cancel();

        tracker.add(mockMessage(new MessageIdImpl(1L, 2L, -1), 0)); // 1 second backoff
        verify(timer, times(1)).newTimeout(any(TimerTask.class), eq(TimeUnit.SECONDS.toMillis(1)),
                eq(TimeUnit.MILLISECONDS));
        verify(longTimeout, times(1)).cancel();
        verify(shortTimeout, never()).cancel();
    }

    @Test
    public void testSameOrLaterNackKeepsPendingTimeout() {
        Timer timer = mock(Timer.class);
        Timeout timeout = mock(Timeout.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(timeout);

        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(mockConsumer(timer), newConf());

        tracker.add(mockMessage(new MessageIdImpl(1L, 1L, -1), 0)); // 1 second backoff
        tracker.add(mockMessage(new MessageIdImpl(1L, 2L, -1), 0)); // 1 second backoff, due slightly later
        tracker.add(mockMessage(new MessageIdImpl(1L, 3L, -1), 1)); // 1 hour backoff

        // Nacks that are not due before the pending timeout share it
        verify(timer, times(1)).newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS));
        verify(timeout, never()).cancel();
        assertThat(tracker.getNackedMessagesCount()).isEqualTo(3);
    }

    @Test
    public void testReplacedTimeoutDoesNotRedeliver() throws Exception {
        Timer timer = mock(Timer.class);
        Timeout longTimeout = mock(Timeout.class);
        Timeout shortTimeout = mock(Timeout.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
                .thenReturn(longTimeout, shortTimeout);
        ConsumerImpl<byte[]> consumer = mockConsumer(timer);

        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(consumer, newConf());

        tracker.add(mockMessage(new MessageIdImpl(1L, 1L, -1), 1)); // 1 hour backoff
        tracker.add(mockMessage(new MessageIdImpl(1L, 2L, -1), 0)); // 1 second backoff
        ArgumentCaptor<TimerTask> tasks = ArgumentCaptor.forClass(TimerTask.class);
        verify(timer, times(2)).newTimeout(tasks.capture(), anyLong(), eq(TimeUnit.MILLISECONDS));

        // A task that was already running when its timeout got replaced has to leave the nacked messages alone
        tasks.getAllValues().get(0).run(longTimeout);

        verify(consumer, never()).redeliverUnacknowledgedMessages(any(Set.class));
        assertThat(tracker.getNackedMessagesCount()).isEqualTo(2);
    }

    @Test
    public void testAddAfterCloseIsIgnored() {
        Timer timer = mock(Timer.class);
        Timeout timeout = mock(Timeout.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(timeout);

        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(mockConsumer(timer), newConf());

        tracker.add(mockMessage(new MessageIdImpl(1L, 1L, -1), 1));
        verify(timer, times(1)).newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS));
        tracker.close();

        tracker.add(new MessageIdImpl(1L, 2L, -1));
        tracker.add(mockMessage(new MessageIdImpl(1L, 3L, -1), 1));

        verify(timer, times(1)).newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS));
        verify(timeout, times(1)).cancel();
        assertThat(tracker.getNackedMessagesCount()).isZero();
    }

    @DataProvider
    public Object[][] chunkedNegativeAckCases() {
        return new Object[][]{
                {false, false, false}, {false, false, true},
                {false, true, false}, {false, true, true},
                {true, false, false}, {true, false, true},
                {true, true, false}, {true, true, true}
        };
    }

    @Test(dataProvider = "chunkedNegativeAckCases")
    @SuppressWarnings("unchecked")
    public void testChunkedNegativeAckRedeliversAllChunks(boolean topicWrapped, boolean tracing,
                                                       boolean nackMessage) throws Exception {
        Timer timer = mock(Timer.class);
        Timeout timeout = mock(Timeout.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(timeout);
        ConsumerImpl<byte[]> consumer = mockConsumer(timer);
        MessageIdImpl firstChunk = new MessageIdImpl(1L, 7L, 0);
        MessageIdImpl secondChunk = new MessageIdImpl(1L, 10L, 0);
        MessageIdImpl lastChunk = new MessageIdImpl(2L, 3L, 0);
        ChunkMessageIdImpl chunkId = new ChunkMessageIdImpl(firstChunk, lastChunk);
        if (tracing) {
            chunkId.setTracingSpan(Span.getInvalid());
        }
        consumer.unAckedChunkedMessageIdSequenceMap.put(chunkId,
                new MessageIdImpl[]{firstChunk, secondChunk, lastChunk});
        MessageIdImpl unrelatedFirst = new MessageIdImpl(1L, 8L, 0);
        MessageIdImpl unrelatedLast = new MessageIdImpl(1L, 9L, 0);
        ChunkMessageIdImpl unrelatedId = new ChunkMessageIdImpl(unrelatedFirst, unrelatedLast);
        consumer.unAckedChunkedMessageIdSequenceMap.put(unrelatedId,
                new MessageIdImpl[]{unrelatedFirst, unrelatedLast});
        MessageId messageId = topicWrapped
                ? new TopicMessageIdImpl("persistent://public/default/topic-partition-0", chunkId) : chunkId;
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setNegativeAckRedeliveryBackoff(redeliveryCount -> 0);
        @Cleanup
        NegativeAcksTracker tracker = new NegativeAcksTracker(consumer, conf);
        if (nackMessage) {
            tracker.add(mockMessage(messageId, 0));
        } else {
            tracker.add(messageId);
        }

        ArgumentCaptor<TimerTask> task = ArgumentCaptor.forClass(TimerTask.class);
        verify(timer).newTimeout(task.capture(), eq(0L), eq(TimeUnit.MILLISECONDS));
        task.getValue().run(timeout);

        ArgumentCaptor<Set<MessageId>> redelivery = ArgumentCaptor.forClass(Set.class);
        verify(consumer).redeliverUnacknowledgedMessages(redelivery.capture());
        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(redelivery.getValue())
                    .as("all chunks must be requested, topicWrapped=%s, tracing=%s, nackMessage=%s",
                            topicWrapped, tracing, nackMessage)
                    .contains(firstChunk, secondChunk, lastChunk)
                    .doesNotContain(unrelatedFirst, unrelatedLast);
            softly.assertThat(consumer.unAckedChunkedMessageIdSequenceMap)
                    .as("redelivery must remove only the requested chunk sequence")
                    .containsOnlyKeys(unrelatedId);
            if (topicWrapped && tracing) {
                softly.assertThat(redelivery.getValue().stream().anyMatch(id -> id == messageId))
                        .as("the tracing interceptor must retain the original ID with its owner topic")
                        .isTrue();
            }
        });
    }

    private static ConsumerConfigurationData<?> newConf() {
        ConsumerConfigurationData<?> conf = new ConsumerConfigurationData<>();
        conf.setNegativeAckRedeliveryBackoff(ONE_HOUR_FOR_FIRST_REDELIVERY_ELSE_ONE_SECOND);
        return conf;
    }

    @SuppressWarnings("unchecked")
    private static ConsumerImpl<byte[]> mockConsumer(Timer timer) {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer);
        ConsumerImpl<byte[]> consumer = mock(ConsumerImpl.class);
        when(consumer.getClient()).thenReturn(client);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        return consumer;
    }

    private static Message<?> mockMessage(MessageId messageId, int redeliveryCount) {
        Message<?> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(messageId);
        when(message.getRedeliveryCount()).thenReturn(redeliveryCount);
        return message;
    }
}
