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

package org.apache.bookkeeper.mledger;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.common.util.ObjectMapperFactory;

/** Timing owned by one sampled SEND. Asynchronous callbacks capture this object, never a recyclable context. */
public final class PublishTrace {
    public interface Context {
        default PublishTrace getPublishTrace() {
            return null;
        }
    }

    public enum Stage {
        PUBLISH_INTERCEPTOR_ON_PUBLISH, DEDUPLICATION, ML_BATCH_QUEUE, ML_BATCH_DRAIN_QUEUE, ML_QUEUE,
        ML_INTERCEPTOR_ADD_ENTRY, WRITABLE_LEDGER_WAIT, WRITABLE_LEDGER_DRAIN,
        ML_ADD_ENTRY_PAYLOAD_INTERCEPTOR, BOOKKEEPER_ADD_TO_CALLBACK, ML_CALLBACK_QUEUE,
        ML_ENTRY_CACHE_INSERT, LEDGER_CLOSE_WAIT, TOPIC_COMPLETE, RECORD_PERSISTED_DEDUPLICATION,
        SYNC_MAX_READ_POSITION, RECEIPT_QUEUE, RECEIPT_SEND, TRANSACTION_BUFFER_LOCK_WAIT,
        ADMISSION_LOCK_WAIT, DRAIN_LOCK_WAIT,
        TRANSACTION_BUFFER_PUBLISH_QUEUE, TRANSACTION_BUFFER_RECOVERY_WAIT, TRANSACTION_BUFFER_FIRST_SNAPSHOT_WAIT,
        TRANSACTION_BUFFER_TXN_STATE_CHECK, TRANSACTION_BUFFER_WRITE_OP_RECORD, TRANSACTION_BUFFER_HANDOFF_LOCK_WAIT,
        TRANSACTION_BUFFER_POST_APPEND, TRANSACTION_BUFFER_TRACK_POSITION;

        private String stageName() {
            return switch (this) {
                case RECORD_PERSISTED_DEDUPLICATION -> "topic_complete.record_persisted_deduplication";
                case SYNC_MAX_READ_POSITION -> "topic_complete.sync_max_read_position";
                case WRITABLE_LEDGER_DRAIN -> "writable_ledger_wait.drain";
                case ADMISSION_LOCK_WAIT, DRAIN_LOCK_WAIT -> "transaction_buffer_lock_wait";
                default -> name().toLowerCase(Locale.ROOT);
            };
        }

        private boolean perAttempt() {
            return this == ML_ADD_ENTRY_PAYLOAD_INTERCEPTOR || this == BOOKKEEPER_ADD_TO_CALLBACK
                    || this == ML_CALLBACK_QUEUE;
        }

        private boolean executorQueue() {
            return this == ML_QUEUE || this == ML_BATCH_QUEUE || this == ML_BATCH_DRAIN_QUEUE
                    || this == RECEIPT_QUEUE || this == ML_CALLBACK_QUEUE;
        }
    }

    private static final Stage[] STAGES = Stage.values();
    private static final int LIMIT = 3;
    private static final int SLOTS = STAGES.length + 3 * (LIMIT - 1);
    private final long[] start = new long[SLOTS];
    private final long[] end = new long[SLOTS];
    // A zero timestamp is valid. Publish only complete intervals, except for a superseded storage write.
    private final boolean[] present = new boolean[SLOTS];
    private final String[] outcomes = new String[LIMIT];
    private final long thresholdNs;
    private final long traceStart;
    private int attempts;
    private String path = "non_transactional";
    private String admission;
    private String dedup;
    private boolean hasDrain;
    private long drainStart;

    public PublishTrace(long thresholdMs) {
        thresholdNs = TimeUnit.MILLISECONDS.toNanos(thresholdMs);
        traceStart = System.nanoTime();
    }

    @VisibleForTesting
    long getTraceStart() {
        return traceStart;
    }

    public static PublishTrace from(Object ctx) {
        return ctx instanceof Context c ? c.getPublishTrace() : null;
    }

    public static long now(PublishTrace trace) {
        return trace == null ? 0 : System.nanoTime();
    }

    public static void finish(PublishTrace trace, Stage stage, long start) {
        if (trace != null) {
            trace.interval(stage, start, System.nanoTime());
        }
    }

    public synchronized void path(String value) {
        path = value;
    }

    public synchronized void admission(String value) {
        admission = value;
    }

    public synchronized void dedup(long begin, boolean duplicate) {
        interval(Stage.DEDUPLICATION, begin, System.nanoTime());
        dedup = duplicate ? "duplicate" : "not_duplicate";
    }

    public synchronized void interval(Stage stage, long begin, long finish) {
        interval(stage, 1, begin, finish);
    }

    public synchronized void drainStart(long value) {
        hasDrain = true;
        drainStart = value;
    }

    public synchronized int beginWrite(long payloadStart, long payloadEnd, boolean processed) {
        int attempt = ++attempts;
        if (attempt <= LIMIT) {
            if (processed) {
                interval(Stage.ML_ADD_ENTRY_PAYLOAD_INTERCEPTOR, attempt, payloadStart, payloadEnd);
            }
            start[slot(Stage.BOOKKEEPER_ADD_TO_CALLBACK, attempt)] = System.nanoTime();
        }
        return attempt;
    }

    public synchronized void completeWrite(int attempt, long time, String result) {
        if (attempt > 0 && attempt <= LIMIT && outcomes[attempt - 1] == null) {
            outcomes[attempt - 1] = result;
            int slot = slot(Stage.BOOKKEEPER_ADD_TO_CALLBACK, attempt);
            end[slot] = time;
            present[slot] = true;
        }
    }

    private static int slot(Stage stage, int attempt) {
        return attempt == 1 ? stage.ordinal() : STAGES.length + (attempt - 2) * 3
                + stage.ordinal() - Stage.ML_ADD_ENTRY_PAYLOAD_INTERCEPTOR.ordinal();
    }

    public synchronized void interval(Stage stage, int attempt, long begin, long finish) {
        if (attempt > 0 && attempt <= LIMIT) {
            int slot = slot(stage, attempt);
            start[slot] = begin;
            end[slot] = finish;
            present[slot] = true;
        }
    }

    /** Creates the independent, single-line log message only after a qualifying receipt submission. */
    public synchronized String receipt(String topic, long begin, long finish) {
        long duration = finish - traceStart;
        if (duration < thresholdNs) {
            return null;
        }
        interval(Stage.RECEIPT_SEND, begin, finish);
        ObjectNode event = ObjectMapperFactory.getMapper().getObjectMapper().createObjectNode();
        event.put("event", "broker_publish_trace").put("topic", topic).put("path", path)
                .put("outcome", "receipt_submitted").put("trace_start_ns", traceStart).put("duration_ns", duration);
        if (admission != null) {
            event.put("admission_result", admission);
        }
        if (attempts > LIMIT) {
            event.put("omitted_attempts", attempts - LIMIT);
        }
        var spans = event.putArray("spans");
        for (Stage stage : STAGES) {
            int count = stage.perAttempt() ? Math.min(attempts, LIMIT) : 1;
            for (int attempt = 1; attempt <= count; attempt++) {
                int slot = slot(stage, attempt);
                if (!present[slot]) {
                    continue;
                }
                ObjectNode span = spans.addObject().put("stage", stage.stageName());
                if (stage.perAttempt()) {
                    span.put("attempt", attempt);
                }
                if (stage == Stage.BOOKKEEPER_ADD_TO_CALLBACK) {
                    span.put("result", outcomes[attempt - 1]);
                } else if (stage == Stage.DEDUPLICATION) {
                    span.put("result", dedup);
                } else if (stage == Stage.ML_BATCH_DRAIN_QUEUE) {
                    span.put("shared", true);
                } else if (stage == Stage.DRAIN_LOCK_WAIT) {
                    span.put("site", "drain");
                } else if (stage == Stage.ADMISSION_LOCK_WAIT) {
                    span.put("site", "admission");
                }
                if (stage.executorQueue()) {
                    span.put("enqueue_ns", start[slot]).put("task_start_ns", end[slot]);
                } else if (stage == Stage.TRANSACTION_BUFFER_PUBLISH_QUEUE) {
                    span.put("enqueue_ns", start[slot]).put("dequeue_ns", end[slot]);
                    if (hasDrain) {
                        span.put("drain_start_ns", drainStart);
                    }
                } else {
                    span.put("start_ns", start[slot]);
                    if (stage != Stage.BOOKKEEPER_ADD_TO_CALLBACK || !"superseded".equals(outcomes[attempt - 1])) {
                        span.put("end_ns", end[slot]);
                    }
                }
            }
        }
        return event.toString();
    }
}
