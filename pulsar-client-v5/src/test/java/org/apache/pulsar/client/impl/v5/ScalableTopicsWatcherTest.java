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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.GenericFutureListener;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.NamespaceName;
import org.testng.annotations.Test;

public class ScalableTopicsWatcherTest {

    private static final String A = "topic://public/default/a";
    private static final String B = "topic://public/default/b";
    private static final String C = "topic://public/default/c";

    /** Records the listener calls, one line each. */
    private static class RecordingListener implements ScalableTopicsWatcher.Listener {
        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public void onSnapshot(List<String> topics) {
            calls.add("snapshot " + topics.stream().sorted().toList());
        }

        @Override
        public void onDiff(List<String> added, List<String> removed) {
            calls.add("added " + added + " removed " + removed);
        }
    }

    /** A started watcher that has received its initial snapshot, of topics A and B. */
    private static ScalableTopicsWatcher watcherWithSnapshot() {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        // The broker's events are fed in by the tests: the connection never opens.
        when(v4Client.getAnyBrokerProxyConnection()).thenReturn(new CompletableFuture<>());
        ScalableTopicsWatcher watcher =
                new ScalableTopicsWatcher(v4Client, NamespaceName.get("public/default"), Map.of());
        CompletableFuture<List<String>> initial = watcher.start();
        watcher.onSnapshot(List.of(A, B));
        assertThat(initial).isCompletedWithValue(List.of(A, B));
        return watcher;
    }

    @Test
    public void testSetListenerDeliversChangesReceivedBeforeIt() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        // C is created and B deleted while the caller attaches to A and B.
        watcher.onDiff(List.of(C), List.of());
        watcher.onDiff(List.of(), List.of(B));
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);

        assertThat(listener.calls).containsExactly("added [" + C + "] removed [" + B + "]");
    }

    @Test
    public void testSetListenerDeliversNothingWhenNothingChangedSinceStart() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);
        assertThat(listener.calls).isEmpty();

        watcher.onDiff(List.of(C), List.of());
        assertThat(listener.calls).containsExactly("added [" + C + "] removed []");
    }

    @Test
    public void testTopicAddedAndRemovedBeforeSetListenerIsNotDelivered() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        watcher.onDiff(List.of(C), List.of());
        watcher.onDiff(List.of(), List.of(C));
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);

        assertThat(listener.calls).isEmpty();
    }

    @Test
    public void testTopicRemovedAndAddedBeforeSetListenerIsDeliveredAsBoth() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        // B is deleted and created again: the listener must drop what it attached to and attach again.
        watcher.onDiff(List.of(), List.of(B));
        watcher.onDiff(List.of(B), List.of());
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);

        assertThat(listener.calls).containsExactly("added [" + B + "] removed [" + B + "]");
    }

    @Test
    public void testTopicOfSnapshotAddedAgainThenRemovedBeforeSetListenerIsDeliveredAsRemoved() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        // The broker can report a topic of the initial snapshot as added again; B is then deleted.
        watcher.onDiff(List.of(B), List.of());
        watcher.onDiff(List.of(), List.of(B));
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);

        assertThat(listener.calls).containsExactly("added [] removed [" + B + "]");
    }

    @Test
    public void testSnapshotBeforeSetListenerIsDeliveredWhole() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        watcher.onDiff(List.of(C), List.of());
        // A reconnect resyncs the set, and a change follows.
        watcher.onSnapshot(List.of(A, C));
        watcher.onDiff(List.of(B), List.of(A));
        RecordingListener listener = new RecordingListener();

        watcher.setListener(listener);

        assertThat(listener.calls).containsExactly("snapshot [" + B + ", " + C + "]");
        assertThat(watcher.currentSetForTesting()).containsExactlyInAnyOrder(B, C);
    }

    @Test(timeOut = 30_000)
    public void testChangeArrivingWhileListenerRunsIsDeliveredAfterIt() throws Exception {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        watcher.onDiff(List.of(C), List.of());
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        RecordingListener listener = new RecordingListener() {
            @Override
            public void onDiff(List<String> added, List<String> removed) {
                super.onDiff(added, removed);
                delivering.countDown();
                awaitUninterruptibly(resume);
            }
        };
        Thread caller = new Thread(() -> watcher.setListener(listener));
        caller.start();
        try {
            assertThat(delivering.await(10, TimeUnit.SECONDS)).isTrue();

            // B is deleted, on the I/O thread, while the caller's thread is still delivering C: the I/O
            // thread must neither wait for that delivery nor call the listener alongside it.
            watcher.onDiff(List.of(), List.of(B));
            assertThat(listener.calls).containsExactly("added [" + C + "] removed []");
        } finally {
            // Let the caller's thread finish even if an assertion failed.
            resume.countDown();
            caller.join();
        }
        assertThat(listener.calls).containsExactly(
                "added [" + C + "] removed []",
                "added [] removed [" + B + "]");
    }

    @Test
    public void testListenerErrorDoesNotStopLaterChanges() {
        ScalableTopicsWatcher watcher = watcherWithSnapshot();
        RecordingListener listener = new RecordingListener() {
            @Override
            public void onDiff(List<String> added, List<String> removed) {
                super.onDiff(added, removed);
                if (calls.size() == 1) {
                    throw new Error("listener failure");
                }
            }
        };
        watcher.setListener(listener);

        // Whether or not the Error reaches the I/O thread, the changes that follow must still be delivered.
        catchThrowable(() -> watcher.onDiff(List.of(C), List.of()));
        watcher.onDiff(List.of(), List.of(B));

        assertThat(listener.calls).containsExactly(
                "added [" + C + "] removed []",
                "added [] removed [" + B + "]");
    }

    @Test
    public void testErrorAfterInitialSnapshotSchedulesReconnect() {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        Timer timer = mock(Timer.class);
        when(v4Client.getAnyBrokerProxyConnection()).thenReturn(new CompletableFuture<>());
        when(v4Client.timer()).thenReturn(timer);
        ScalableTopicsWatcher watcher =
                new ScalableTopicsWatcher(v4Client, NamespaceName.get("public/default"), Map.of());
        CompletableFuture<List<String>> initial = watcher.start();
        watcher.onSnapshot(List.of(A, B));
        assertThat(initial).isCompletedWithValue(List.of(A, B));

        // The broker rejects the reconnect's subscribe while keeping the connection
        // open: the watcher must retry with backoff instead of going dead.
        watcher.onError(ServerError.ServiceNotReady, "Broker not ready");

        verify(timer).newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testRejectedResubscribeRetriesBackOff() throws Exception {
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        Timer timer = mock(Timer.class);
        List<Long> delays = new ArrayList<>();
        List<TimerTask> reconnectTasks = new ArrayList<>();
        when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
                .thenAnswer(invocation -> {
                    reconnectTasks.add(invocation.getArgument(0));
                    delays.add(invocation.getArgument(1));
                    return mock(Timeout.class);
                });
        // A broker connection whose subscribe writes always succeed; whether the
        // broker then accepts or rejects the subscribe is fed in via onError/onDiff.
        ClientCnx cnx = mock(ClientCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        ChannelFuture writeFuture = mock(ChannelFuture.class);
        when(cnx.isSupportsScalableTopics()).thenReturn(true);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.writeAndFlush(any())).thenReturn(writeFuture);
        when(writeFuture.isSuccess()).thenReturn(true);
        when(writeFuture.addListener(any())).thenAnswer(invocation -> {
            GenericFutureListener<ChannelFuture> listener = invocation.getArgument(0);
            listener.operationComplete(writeFuture);
            return writeFuture;
        });
        when(v4Client.getAnyBrokerProxyConnection())
                .thenReturn(new CompletableFuture<>(), CompletableFuture.completedFuture(cnx));
        when(v4Client.timer()).thenReturn(timer);
        ScalableTopicsWatcher watcher =
                new ScalableTopicsWatcher(v4Client, NamespaceName.get("public/default"), Map.of());
        watcher.start();
        watcher.onSnapshot(List.of(A, B));

        // Three reject cycles: each reconnect's write succeeds, then the broker
        // rejects that subscribe. The write success must not reset the backoff,
        // or every retry is pinned at the initial ~100 ms delay.
        for (int cycle = 0; cycle < 3; cycle++) {
            watcher.onError(ServerError.AuthorizationError, "Rejected");
            reconnectTasks.get(cycle).run(null);
        }
        watcher.onError(ServerError.AuthorizationError, "Rejected");

        assertThat(delays).hasSize(4);
        assertThat(delays.get(1)).isGreaterThan(delays.get(0));
        assertThat(delays.get(2)).isGreaterThan(delays.get(1));
        assertThat(delays.get(3)).isGreaterThan(delays.get(2));

        // Once a diff confirms the session is live, the next rejection starts
        // from the initial delay again.
        reconnectTasks.get(3).run(null);
        watcher.onDiff(List.of(C), List.of());
        watcher.onError(ServerError.ServiceNotReady, "Broker not ready");
        assertThat(delays).hasSize(5);
        assertThat(delays.get(4)).isLessThan(delays.get(3));
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
