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
package org.apache.pulsar.tests.performance.tools;

import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.invoke.VarHandle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.MessageIdAdv;

/**
 * The details of an application's first duplicates and messages out of order: the message's two deliveries, or for one
 * out of order the device's one before it, with their pods, and what the first pod had done when the second delivery
 * came. It tells a message that a closing pod acknowledged too late from one that another pod got while the first one
 * went on.
 *
 * <p>Each receiving thread of a scalable pod writes its last deliveries into arrays of its own, without a lock or an
 * allocation. A thread that receives a duplicate only leaves a note of it. Another thread looks for the first delivery,
 * so that the search holds up no acknowledgment. The V5 client doesn't tell what became of an acknowledgment, so only
 * when the pod called it is known.
 */
final class DeliveryDetails implements AutoCloseable {
    static final String FILE_NAME = "delivery-details.csv";
    static final int MAX_DETAILS = 100;
    // Of all the threads of an application, the running ones and as many that have ended: about 14 MB
    private static final int RECENT_DELIVERIES = 196_608;
    private static final int MAX_RECENT_OF_THREAD = 8_192;
    private static final int MIN_RECENT_OF_THREAD = 16;
    private static final long POLL_MILLIS = 20;

    enum Kind {
        DUPLICATE, OUT_OF_ORDER
    }

    /** What the pod of the first delivery had done with it when the second one came. */
    enum Outcome {
        /** It had acknowledged it, and wasn't closing. */
        WENT_ON,
        /** It had acknowledged it, and had crashed. */
        CRASHED,
        /** It had acknowledged it before it began to close, and was closing or closed. */
        CLOSED_LATER,
        /** Its call to acknowledge it ended after it had begun to close. */
        CLOSING,
        /** Its call to acknowledge it was still going on, or had failed. */
        ACKNOWLEDGING,
        /** It hadn't called the client to acknowledge it, but did so later. */
        ACKNOWLEDGED_LATER,
        /** It never called the client to acknowledge it. */
        NEVER,
        /** The first delivery isn't known any more, or never was, as with the v4 client. */
        UNKNOWN
    }

    /** When a pod began to close, or crashed, after which it never closes. */
    static final class PodClose {
        private volatile boolean begun;
        private volatile boolean crashed;
        private volatile long nanos;

        void begin() {
            if (!begun) {
                nanos = System.nanoTime();
                begun = true;
            }
        }

        void crash() {
            nanos = System.nanoTime();
            crashed = true;
        }

        boolean begun() {
            return begun;
        }

        boolean crashed() {
            return crashed;
        }
    }

    /** A delivery; whether it is acknowledged is only final when {@code settled}. */
    private record Delivery(int pod, PodClose close, long sequence, String messageId, long receivedNanos,
                            boolean called, long calledNanos, boolean acknowledged, long acknowledgedNanos,
                            boolean settled) {
    }

    private static final class Detail {
        private final Kind kind;
        private final String topic;
        private final long deviceId;
        private final long sequence;
        private final String messageId;
        private final int pod;
        private final long receivedNanos;
        private final int redeliveryCount;
        // Until the search is over, and null without the deliveries of the thread
        private Recent thread;
        private long index;
        private Recent otherThread;
        private long otherIndex;
        private boolean searched;
        private Delivery delivery;
        private Delivery other;

        private Detail(Kind kind, String topic, long deviceId, long sequence, String messageId, int pod,
                       long receivedNanos, int redeliveryCount) {
            this.kind = kind;
            this.topic = topic;
            this.deviceId = deviceId;
            this.sequence = sequence;
            this.messageId = messageId;
            this.pod = pod;
            this.receivedNanos = receivedNanos;
            this.redeliveryCount = redeliveryCount;
        }
    }

    // To write the times of System.nanoTime() as times of the clock
    private final long originNanos = System.nanoTime();
    private final long originEpochMicros = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
    private final int maxThreads;
    private final int recentOfThread;
    // Both guarded by the first: those that receive, and those that have ended, in that order
    private final Set<Recent> threads = new LinkedHashSet<>();
    private final ArrayDeque<Recent> endedThreads = new ArrayDeque<>();
    // The last delivery of those that ended too long ago
    private long forgottenNanos;
    private boolean forgotten;
    // Guards the details and the search
    private final Object searchLock = new Object();
    private final List<Detail> details = new ArrayList<>();
    private final Object notesLock = new Object();
    private final List<Detail> notes = new ArrayList<>();
    private volatile int noted;
    private Thread searcher;
    private boolean closed;

    /** @param threads how many threads of the application receive at a time */
    DeliveryDetails(int threads) {
        maxThreads = Math.max(1, threads);
        recentOfThread = Math.max(MIN_RECENT_OF_THREAD,
                Math.min(MAX_RECENT_OF_THREAD, RECENT_DELIVERIES / 2 / maxThreads));
    }

    /**
     * The last deliveries of a receiving thread of the pod. Only that thread writes, and publishes with the counts what
     * it wrote. Others read a place, and then that it wasn't written again meanwhile.
     */
    final class Recent {
        private final int pod;
        private final PodClose close;
        // Created with the first message
        private long[] devices;
        private long[] sequences;
        private long[] ledgers;
        private long[] entries;
        private int[] partitions;
        private int[] batchIndexes;
        private long[] received;
        private long[] called;
        private long[] acknowledged;
        // Those of this thread that the search doesn't have yet
        private final List<Detail> unpublished = new ArrayList<>();
        // The place of a delivery is written from when the first is raised until the second is
        private volatile long begun;
        private volatile long count;
        private volatile long calledCount;
        private volatile long acknowledgedCount;
        private volatile boolean ended;

        private Recent(int pod, PodClose close) {
            this.pod = pod;
            this.close = close;
        }

        /** @param nanos when the thread got the message from the client */
        void received(long deviceId, long sequence, Object messageId, long nanos) {
            if (devices == null) {
                devices = new long[recentOfThread];
                sequences = new long[recentOfThread];
                ledgers = new long[recentOfThread];
                entries = new long[recentOfThread];
                partitions = new int[recentOfThread];
                batchIndexes = new int[recentOfThread];
                received = new long[recentOfThread];
                called = new long[recentOfThread];
                acknowledged = new long[recentOfThread];
            }
            long index = count;
            int slot = (int) (index % recentOfThread);
            begun = index + 1;
            VarHandle.storeStoreFence();
            MessageIdAdv id = messageId instanceof MessageIdAdv adv ? adv : null;
            devices[slot] = deviceId;
            sequences[slot] = sequence;
            ledgers[slot] = id != null ? id.getLedgerId() : -1;
            entries[slot] = id != null ? id.getEntryId() : -1;
            partitions[slot] = id != null ? id.getPartitionIndex() : -1;
            batchIndexes[slot] = id != null ? id.getBatchIndex() : -1;
            received[slot] = nanos;
            count = index + 1;
        }

        /** The thread calls the client now to acknowledge everything that it received so far. */
        void acknowledging() {
            calledCount = setSince(calledCount, called);
        }

        /** The client's call to acknowledge it has returned. */
        void acknowledged() {
            acknowledgedCount = setSince(acknowledgedCount, acknowledged);
            publish();
        }

        private long setSince(long from, long[] times) {
            long nanos = System.nanoTime();
            long until = count;
            for (long i = Math.max(from, until - recentOfThread); i < until; i++) {
                times[(int) (i % recentOfThread)] = nanos;
            }
            return until;
        }

        private void publish() {
            if (!unpublished.isEmpty()) {
                note(unpublished);
                unpublished.clear();
            }
        }

        @VisibleForTesting
        long lastSequence() {
            long last = count - 1;
            return last < 0 ? -1 : sequences[(int) (last % recentOfThread)];
        }

        /** The thread has ended; its last deliveries stay known for a while. */
        void ended() {
            ended = true;
            synchronized (threads) {
                threads.remove(this);
                endedThreads.add(this);
                if (endedThreads.size() > maxThreads) {
                    Recent oldest = endedThreads.remove();
                    if (oldest.count > 0) {
                        forgetUntil(oldest.received[(int) ((oldest.count - 1) % recentOfThread)]);
                    }
                }
            }
            publish();
        }

        // Whether what was read of the delivery's place before is that delivery's
        private boolean kept(long index) {
            VarHandle.loadLoadFence();
            return index >= begun - recentOfThread;
        }

        // Null when its place has been taken by a later one
        private Delivery delivery(long index) {
            int slot = (int) (index % recentOfThread);
            // Read first: a thread that has ended acknowledges nothing any more
            boolean settled = ended;
            boolean isAcknowledged = acknowledgedCount > index;
            boolean isCalled = calledCount > index;
            Delivery delivery = new Delivery(pod, close, sequences[slot], DeliveryDetails.messageId(ledgers[slot],
                    entries[slot], partitions[slot], batchIndexes[slot]), received[slot], isCalled,
                    isCalled ? called[slot] : 0, isAcknowledged, isAcknowledged ? acknowledged[slot] : 0,
                    settled || isAcknowledged);
            return kept(index) ? delivery : null;
        }
    }

    Recent thread(int pod, PodClose close) {
        Recent recent = new Recent(pod, close);
        synchronized (threads) {
            threads.add(recent);
        }
        // Not with the first duplicate, whose thread is to acknowledge it without a delay
        synchronized (notesLock) {
            if (searcher == null && !closed) {
                searcher = new Thread(this::search, "iot-delivery-details");
                searcher.setDaemon(true);
                searcher.start();
            }
        }
        return recent;
    }

    // With the lock on the threads
    private void forgetUntil(long nanos) {
        if (!forgotten || nanos - forgottenNanos > 0) {
            forgottenNanos = nanos;
            forgotten = true;
        }
    }

    /**
     * Notes a duplicate or a message out of order. The search gets it when the thread has acknowledged the message.
     *
     * @param thread the deliveries of the thread that received it, the last of which is this one, or null
     * @param receivedNanos when the thread got it from the client
     */
    void add(Kind kind, String topic, long deviceId, long sequence, Object messageId, int pod, long receivedNanos,
             int redeliveryCount, Recent thread) {
        if (noted >= MAX_DETAILS) {
            return;
        }
        String id = messageId instanceof MessageIdAdv adv ? messageId(adv.getLedgerId(), adv.getEntryId(),
                adv.getPartitionIndex(), adv.getBatchIndex()) : "";
        Detail detail = new Detail(kind, topic, deviceId, sequence, id, pod, receivedNanos, redeliveryCount);
        if (thread == null) {
            note(List.of(detail));
            return;
        }
        detail.thread = thread;
        detail.index = thread.count - 1;
        thread.unpublished.add(detail);
    }

    private void note(List<Detail> some) {
        synchronized (notesLock) {
            for (Detail detail : some) {
                if (noted < MAX_DETAILS && !closed) {
                    noted++;
                    notes.add(detail);
                }
            }
            notesLock.notifyAll();
        }
    }

    // Until every detail that will come is complete
    private void search() {
        try {
            while (true) {
                boolean complete = searchOnce();
                synchronized (notesLock) {
                    if (closed || complete && noted >= MAX_DETAILS && notes.isEmpty()) {
                        return;
                    }
                    if (notes.isEmpty()) {
                        // For the next one, or to look again at the acknowledgments that are still to come
                        notesLock.wait(complete ? 0 : POLL_MILLIS);
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Returns whether every detail so far is complete
    private boolean searchOnce() {
        synchronized (searchLock) {
            synchronized (notesLock) {
                details.addAll(notes);
                notes.clear();
            }
            boolean complete = true;
            for (Detail detail : details) {
                if (!detail.searched) {
                    findOther(detail);
                    detail.searched = true;
                }
                if (detail.thread != null) {
                    Delivery delivery = detail.thread.delivery(detail.index);
                    // One that has been overwritten since it was read last isn't known to the end
                    detail.delivery = delivery != null ? delivery : detail.delivery;
                    if (delivery == null || delivery.settled()) {
                        detail.thread = null;
                    }
                }
                if (detail.otherThread != null) {
                    Delivery other = detail.otherThread.delivery(detail.otherIndex);
                    detail.other = other != null ? other : detail.other;
                    if (other == null || other.settled()) {
                        detail.otherThread = null;
                    }
                }
                complete &= detail.thread == null && detail.otherThread == null;
            }
            return complete;
        }
    }

    // The one before it, or for a duplicate the next one after it if there's none before: two threads that receive a
    // message at once can be told apart in the other order than they received it
    private void findOther(Detail detail) {
        List<Recent> all = new ArrayList<>();
        synchronized (threads) {
            all.addAll(threads);
            all.addAll(endedThreads);
        }
        long nearest = Long.MAX_VALUE;
        boolean before = false;
        for (Recent recent : all) {
            long count = recent.count;
            for (long i = count - 1; i >= Math.max(0, count - recentOfThread); i--) {
                int slot = (int) (i % recentOfThread);
                if (recent.devices[slot] != detail.deviceId || recent == detail.thread && i == detail.index
                        || detail.kind == Kind.DUPLICATE && recent.sequences[slot] != detail.sequence) {
                    continue;
                }
                long earlier = detail.receivedNanos - recent.received[slot];
                boolean isBefore = earlier > 0 || earlier == 0 && (recent != detail.thread || i < detail.index);
                if (!isBefore && (before || detail.kind != Kind.DUPLICATE)) {
                    continue;
                }
                if (isBefore && !before || Math.abs(earlier) < nearest) {
                    Delivery other = recent.delivery(i);
                    if (other != null) {
                        detail.other = other;
                        detail.otherThread = recent;
                        detail.otherIndex = i;
                        nearest = Math.abs(earlier);
                        before = isBefore;
                    }
                }
            }
        }
        if (detail.kind == Kind.OUT_OF_ORDER && detail.other != null && isForgotten(all, detail.other)) {
            detail.other = null;
            detail.otherThread = null;
        }
    }

    // Whether a delivery that isn't known any more could have come after this one: then it isn't the device's last
    private boolean isForgotten(List<Recent> all, Delivery delivery) {
        synchronized (threads) {
            if (forgotten && forgottenNanos - delivery.receivedNanos() >= 0) {
                return true;
            }
        }
        for (Recent recent : all) {
            long begun = recent.begun;
            // The oldest one that it has, or a newer one that has just taken its place
            if (begun > recentOfThread
                    && recent.received[(int) (begun % recentOfThread)] - delivery.receivedNanos() > 0) {
                return true;
            }
        }
        return false;
    }

    private static String messageId(long ledgerId, long entryId, int partition, int batchIndex) {
        return ledgerId + ":" + entryId + ":" + partition + ":" + batchIndex;
    }

    /** Ends the search, after the receiving threads have ended. */
    @Override
    public void close() throws InterruptedException {
        Thread search;
        synchronized (notesLock) {
            closed = true;
            search = searcher;
            notesLock.notifyAll();
        }
        if (search != null) {
            search.join();
        }
        searchOnce();
    }

    /** What the first delivery's pod had done; null for a delivery that isn't known. */
    private static Outcome outcome(Delivery first, long secondNanos) {
        if (first == null || first.close() == null || !first.called() && !first.settled()) {
            return Outcome.UNKNOWN;
        }
        if (!first.called()) {
            return Outcome.NEVER;
        }
        if (first.calledNanos() - secondNanos >= 0) {
            return Outcome.ACKNOWLEDGED_LATER;
        }
        if (!first.acknowledged() || first.acknowledgedNanos() - secondNanos >= 0) {
            return first.acknowledged() || first.settled() ? Outcome.ACKNOWLEDGING : Outcome.UNKNOWN;
        }
        PodClose close = first.close();
        if (!close.begun() && !close.crashed || close.nanos - secondNanos >= 0) {
            return Outcome.WENT_ON;
        }
        if (close.crashed) {
            return Outcome.CRASHED;
        }
        return first.acknowledgedNanos() - close.nanos >= 0 ? Outcome.CLOSING : Outcome.CLOSED_LATER;
    }

    /** Writes the details, if there are any, once this is closed. */
    void write(Path path) throws IOException {
        synchronized (searchLock) {
            if (details.isEmpty()) {
                return;
            }
            try (BufferedWriter writer = Files.newBufferedWriter(path)) {
                writer.write("kind,outcome,topic,device,redeliveryCount");
                for (String delivery : List.of("first", "second")) {
                    writer.write("," + String.join(",", List.of("Sequence", "MessageId", "Pod", "ReceivedEpochMicros",
                            "AcknowledgeCalledEpochMicros", "AcknowledgedEpochMicros", "PodClosingEpochMicros").stream()
                            .map(name -> delivery + name).toList()));
                }
                writer.write("\n");
                for (Detail detail : details) {
                    Delivery other = detail.other;
                    Delivery own = detail.delivery != null ? detail.delivery : new Delivery(detail.pod, null,
                            detail.sequence, detail.messageId, detail.receivedNanos, false, 0, false, 0,
                            false);
                    boolean swapped = other != null && detail.kind == Kind.DUPLICATE
                            && other.receivedNanos() - own.receivedNanos() > 0;
                    Delivery first = swapped ? own : other;
                    Delivery second = swapped ? other : own;
                    Outcome outcome = outcome(first, second.receivedNanos());
                    writer.write(detail.kind + "," + outcome + "," + DeliveryGaps.Result.csv(detail.topic) + ","
                            // That of the second delivery, which isn't known when the noted one was the first
                            + detail.deviceId + "," + (swapped ? "" : detail.redeliveryCount) + ","
                            + csv(first) + "," + csv(second) + "\n");
                }
            }
        }
    }

    private String csv(Delivery delivery) {
        if (delivery == null) {
            return ",,,,,,";
        }
        PodClose close = delivery.close();
        return delivery.sequence() + "," + delivery.messageId() + "," + delivery.pod() + ","
                + epochMicros(delivery.receivedNanos()) + ","
                + (delivery.called() ? epochMicros(delivery.calledNanos()) : "") + ","
                + (delivery.acknowledged() ? epochMicros(delivery.acknowledgedNanos()) : "") + ","
                + (close != null && (close.begun() || close.crashed) ? epochMicros(close.nanos) : "");
    }

    private long epochMicros(long nanos) {
        return originEpochMicros + TimeUnit.NANOSECONDS.toMicros(nanos - originNanos);
    }
}
