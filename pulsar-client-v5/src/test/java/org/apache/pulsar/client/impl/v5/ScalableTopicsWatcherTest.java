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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.BaseCommand;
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

    /**
     * Issue #28065: close() racing an in-flight attach or reconnect. The reconnect
     * continuation checks {@code closed}, then assigns {@code cnx} and registers the
     * watcher; close() reads {@code cnx} to decide what to clean up. When close() runs
     * while the continuation is between its {@code closed} check and its {@code cnx}
     * assignment, {@code cnx} is still null (connectionClosed() cleared it), close()
     * skips the cleanup, and the continuation then registers the watcher and sends the
     * watch request: the namespace watch is left registered on the connection and open
     * on the broker after close() returned.
     *
     * <p>The capability probe between the {@code closed} check and the {@code cnx}
     * assignment is the only hook there, so this test parks the reconnect continuation
     * in it and runs close() there.
     */
    @Test(timeOut = 60_000)
    public void testCloseDuringReconnectDoesNotLeaveWatchRegistered() throws Exception {
        // The v4 client hands out one connection for start() and another for the reconnect.
        CompletableFuture<ClientCnx> firstConn = new CompletableFuture<>();
        CompletableFuture<ClientCnx> secondConn = new CompletableFuture<>();
        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        when(v4Client.getAnyBrokerProxyConnection()).thenReturn(firstConn, secondConn);

        // A timer that captures the reconnect task instead of running it on the wheel.
        List<TimerTask> scheduledReconnects = new CopyOnWriteArrayList<>();
        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(TimerTask.class), anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> {
                    scheduledReconnects.add(inv.getArgument(0));
                    return null;
                });
        when(v4Client.timer()).thenReturn(timer);

        ScalableTopicsWatcher watcher =
                new ScalableTopicsWatcher(v4Client, NamespaceName.get("public/default"), Map.of());

        // The first attach succeeds and the initial snapshot arrives.
        ClientCnx firstCnx = mock(ClientCnx.class);
        ChannelFuture writeOk = mock(ChannelFuture.class);
        ChannelHandlerContext firstCtx = mock(ChannelHandlerContext.class);
        when(firstCnx.isSupportsScalableTopics()).thenReturn(true);
        when(firstCtx.writeAndFlush(any())).thenReturn(writeOk);
        when(firstCnx.ctx()).thenReturn(firstCtx);
        CompletableFuture<List<String>> initial = watcher.start();
        firstConn.complete(firstCnx);
        watcher.onSnapshot(List.of(A));
        assertThat(initial).isCompletedWithValue(List.of(A));

        // The connection drops: the watcher's cnx becomes null and a reconnect is scheduled.
        watcher.connectionClosed();
        assertThat(scheduledReconnects).hasSize(1);

        // The reconnect target's capability probe parks the continuation between its
        // `closed` check and its `cnx` assignment — the race window from the issue.
        List<String> secondCnxEvents = new CopyOnWriteArrayList<>();
        CountDownLatch probeBlocked = new CountDownLatch(1);
        CountDownLatch probeResume = new CountDownLatch(1);
        ClientCnx secondCnx = mock(ClientCnx.class);
        when(secondCnx.isSupportsScalableTopics()).thenAnswer(inv -> {
            probeBlocked.countDown();
            probeResume.await();
            return true;
        });
        doAnswer(inv -> {
            secondCnxEvents.add("register:" + inv.getArgument(0));
            return null;
        }).when(secondCnx).registerScalableTopicsWatcher(anyLong(), any());
        doAnswer(inv -> {
            secondCnxEvents.add("remove:" + inv.getArgument(0));
            return null;
        }).when(secondCnx).removeScalableTopicsWatcher(anyLong());
        ChannelHandlerContext secondCtx = mock(ChannelHandlerContext.class);
        when(secondCtx.writeAndFlush(any())).thenAnswer(inv -> {
            Object frame = inv.getArgument(0);
            secondCnxEvents.add(commandName(frame));
            ReferenceCountUtil.release(frame);
            return writeOk;
        });
        when(secondCnx.ctx()).thenReturn(secondCtx);

        // The reconnect continuation runs on this thread and parks in the probe.
        Timeout timeout = mock(Timeout.class);
        Thread reconnectThread = new Thread(() -> {
            try {
                scheduledReconnects.get(0).run(timeout);
                secondConn.complete(secondCnx);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, "reconnect-thread");
        CountDownLatch closeReturned = new CountDownLatch(1);
        Thread closer = new Thread(() -> {
            watcher.close();
            closeReturned.countDown();
        }, "closer-thread");
        reconnectThread.start();
        try {
            assertThat(probeBlocked.await(10, TimeUnit.SECONDS))
                    .as("reconnect continuation did not reach the capability probe").isTrue();

            // close() runs while the continuation is between its `closed` check and
            // its `cnx` assignment.
            closer.start();

            // Current code: close() returns at once — cnx is still null, so the cleanup
            // is skipped and the reconnect then registers the watch. A fix that holds a
            // lock across the capability probe makes close() wait for the reconnect to
            // finish; release the probe after a bounded wait in that case too. Either
            // way the continuation is released only after close() has completed or is
            // provably waiting, so the interleaving from the issue is the one that runs.
            closeReturned.await(5, TimeUnit.SECONDS);
        } finally {
            probeResume.countDown();
        }

        reconnectThread.join(TimeUnit.SECONDS.toMillis(30));
        closer.join(TimeUnit.SECONDS.toMillis(30));
        assertThat(reconnectThread.isAlive()).as("reconnect continuation never finished").isFalse();
        assertThat(closer.isAlive()).as("close() never finished").isFalse();

        // Expected: after close() and the in-flight reconnect, the namespace watch is
        // not left registered on the connection and no watch request is left open.
        int liveRegistrations = 0;
        boolean sessionOpen = false;
        for (String event : secondCnxEvents) {
            if (event.startsWith("register:")) {
                liveRegistrations++;
            } else if (event.startsWith("remove:")) {
                liveRegistrations = Math.max(0, liveRegistrations - 1);
            } else if (event.equals("watch")) {
                sessionOpen = true;
            } else if (event.equals("close")) {
                sessionOpen = false;
            }
        }
        assertThat(liveRegistrations)
                .as("namespace watch still registered on the connection after close(): %s", secondCnxEvents)
                .isZero();
        assertThat(sessionOpen)
                .as("namespace watch session left open on the broker after close(): %s", secondCnxEvents)
                .isFalse();
    }

    /** Name of the command in a wire frame, for assertions about what the watcher wrote. */
    private static String commandName(Object frame) {
        if (!(frame instanceof ByteBuf buf)) {
            return "other:" + frame;
        }
        buf.readerIndex(0);
        buf.skipBytes(4); // total size
        int cmdSize = buf.readInt();
        byte[] bytes = new byte[cmdSize];
        buf.readBytes(bytes);
        BaseCommand cmd = new BaseCommand();
        cmd.parseFrom(bytes);
        BaseCommand.Type type = cmd.getType();
        return switch (type) {
            case WATCH_SCALABLE_TOPICS -> "watch";
            case WATCH_SCALABLE_TOPICS_CLOSE -> "close";
            default -> "other:" + type;
        };
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
