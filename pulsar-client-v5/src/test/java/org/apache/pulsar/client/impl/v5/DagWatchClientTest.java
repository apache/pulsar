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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.TopicName;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

public class DagWatchClientTest {

    private static final String TOPIC = "topic://public/default/dag-watch-test";

    /** A watch that has received its initial layout, so a later disconnect is a reconnect case. */
    private static DagWatchClient watchWithLayout(PulsarClientImpl v4Client) {
        DagWatchClient watch = new DagWatchClient(v4Client, TopicName.get(TOPIC));
        watch.onUpdate(new ScalableTopicDAG().setEpoch(1L), TOPIC);
        return watch;
    }

    @Test
    public void testDisconnectSchedulesReconnectWhileClientOpen() {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        Timer timer = mock(Timer.class);
        when(v4Client.timer()).thenReturn(timer);
        DagWatchClient watch = watchWithLayout(v4Client);

        watch.connectionClosed();

        verify(timer).newTimeout(any(TimerTask.class), anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testDisconnectDoesNotReconnectWhileClientClosing() {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        when(v4Client.isClosed()).thenReturn(true);
        DagWatchClient watch = watchWithLayout(v4Client);

        watch.connectionClosed();

        verify(v4Client, never()).timer();
    }

    @Test(timeOut = 30_000)
    public void testCloseDuringReconnectDoesNotOpenSessionOnNewConnection() throws Exception {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        Timer timer = mock(Timer.class);
        when(v4Client.timer()).thenReturn(timer);
        // attach() asks for the feature flag after its first `closed` check and before it publishes the
        // connection: park it there, so that close() runs while the connection is not visible to it.
        ClientCnx cnx = mock(ClientCnx.class);
        CountDownLatch attachParked = new CountDownLatch(1);
        CountDownLatch releaseAttach = new CountDownLatch(1);
        when(cnx.isSupportsScalableTopics()).thenAnswer(invocation -> {
            attachParked.countDown();
            releaseAttach.await();
            return true;
        });
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.writeAndFlush(any())).thenReturn(mock(ChannelFuture.class));
        when(cnx.ctx()).thenReturn(ctx);
        when(v4Client.getConnection(TOPIC)).thenReturn(CompletableFuture.completedFuture(cnx));
        DagWatchClient watch = watchWithLayout(v4Client);

        watch.connectionClosed();
        ArgumentCaptor<TimerTask> reconnect = ArgumentCaptor.forClass(TimerTask.class);
        verify(timer).newTimeout(reconnect.capture(), anyLong(), any(TimeUnit.class));
        Thread reconnectThread = new Thread(() -> {
            try {
                reconnect.getValue().run(null);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        reconnectThread.start();
        try {
            assertThat(attachParked.await(10, TimeUnit.SECONDS)).isTrue();
            watch.close();
        } finally {
            releaseAttach.countDown();
        }
        reconnectThread.join(TimeUnit.SECONDS.toMillis(10));
        assertThat(reconnectThread.isAlive()).isFalse();

        // The watch was closed before the connection was attached: nothing may be left registered on it,
        // and no lookup may open a broker-side session that nothing would close.
        verify(cnx, never()).registerDagWatchSession(anyLong(), any());
        verify(ctx, never()).writeAndFlush(any());
    }

    @Test
    public void testSetListenerDeliversLayoutReceivedBeforeIt() {
        DagWatchClient watch = watchWithLayout(mock(PulsarClientImpl.class));
        // Epoch 1 is the initial layout, which the caller applies itself. Epoch 2 arrives while it does.
        watch.onUpdate(new ScalableTopicDAG().setEpoch(2L), TOPIC);
        List<String> changes = new ArrayList<>();

        watch.setListener((newLayout, oldLayout) -> changes.add(oldLayout.epoch() + "->" + newLayout.epoch()));

        assertThat(changes).containsExactly("1->2");
    }

    @Test
    public void testSetListenerDeliversNothingWhenNoLayoutArrivedSinceStart() {
        DagWatchClient watch = watchWithLayout(mock(PulsarClientImpl.class));
        List<String> changes = new ArrayList<>();

        watch.setListener((newLayout, oldLayout) -> changes.add(oldLayout.epoch() + "->" + newLayout.epoch()));
        assertThat(changes).isEmpty();

        watch.onUpdate(new ScalableTopicDAG().setEpoch(2L), TOPIC);
        assertThat(changes).containsExactly("1->2");
    }

    @Test(timeOut = 30_000)
    public void testLayoutArrivingWhileListenerRunsIsDeliveredAfterIt() throws Exception {
        DagWatchClient watch = watchWithLayout(mock(PulsarClientImpl.class));
        watch.onUpdate(new ScalableTopicDAG().setEpoch(2L), TOPIC);
        List<String> changes = new CopyOnWriteArrayList<>();
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Thread caller = new Thread(() -> watch.setListener((newLayout, oldLayout) -> {
            changes.add(oldLayout.epoch() + "->" + newLayout.epoch());
            delivering.countDown();
            awaitUninterruptibly(resume);
        }));
        caller.start();
        try {
            assertThat(delivering.await(10, TimeUnit.SECONDS)).isTrue();

            // Epoch 3 arrives on the I/O thread while the caller's thread is still delivering epoch 2: the
            // I/O thread must neither wait for that delivery nor call the listener alongside it.
            watch.onUpdate(new ScalableTopicDAG().setEpoch(3L), TOPIC);
            assertThat(changes).containsExactly("1->2");
        } finally {
            // Let the caller's thread finish even if an assertion failed.
            resume.countDown();
            caller.join();
        }
        assertThat(changes).containsExactly("1->2", "2->3");
    }

    @Test
    public void testListenerErrorDoesNotStopLaterLayouts() {
        DagWatchClient watch = watchWithLayout(mock(PulsarClientImpl.class));
        List<String> changes = new ArrayList<>();
        watch.setListener((newLayout, oldLayout) -> {
            changes.add(oldLayout.epoch() + "->" + newLayout.epoch());
            if (changes.size() == 1) {
                throw new Error("listener failure");
            }
        });

        // Whether or not the Error reaches the I/O thread, the layouts that follow must still be delivered.
        catchThrowable(() -> watch.onUpdate(new ScalableTopicDAG().setEpoch(2L), TOPIC));
        watch.onUpdate(new ScalableTopicDAG().setEpoch(3L), TOPIC);

        assertThat(changes).containsExactly("1->2", "2->3");
    }

    @Test
    public void testRejectedLookupFailsStartWithItsErrorCategory() {
        assertThat(startFailure(ServerError.TopicNotFound))
                .hasCauseInstanceOf(PulsarClientException.NotFoundException.class);
        assertThat(startFailure(ServerError.AuthorizationError))
                .hasCauseInstanceOf(PulsarClientException.AuthorizationException.class);
        assertThat(startFailure(ServerError.AuthenticationError))
                .hasCauseInstanceOf(PulsarClientException.AuthenticationException.class);
    }

    /** How {@link DagWatchClient#start} fails when the broker rejects the lookup with {@code error}. */
    private static Throwable startFailure(ServerError error) {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        // The broker's answer is fed in by the test: the connection never opens.
        when(v4Client.getConnection(TOPIC)).thenReturn(new CompletableFuture<>());
        DagWatchClient watch = new DagWatchClient(v4Client, TopicName.get(TOPIC));
        CompletableFuture<ClientSegmentLayout> start = watch.start();

        watch.onError(error, "rejected");

        return catchThrowable(start::join);
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
