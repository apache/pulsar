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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import com.google.common.annotations.VisibleForTesting;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Summary;
import io.prometheus.metrics.model.registry.Collector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandleAttributes;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandleStats;
import org.apache.pulsar.common.naming.TopicName;

public class PendingAckHandleStatsImpl implements PendingAckHandleStats {
    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);
    /** simpleclient's default sliding window for summary quantiles; the 1.x default is 5 minutes. */
    private static final long QUANTILE_WINDOW_SECONDS = TimeUnit.MINUTES.toSeconds(10);
    private static Counter commitTxnCounter;
    private static Counter abortTxnCounter;
    private static Summary commitTxnLatency;
    private static boolean exposeTopicLevelMetrics0;
    /**
     * The number of open handles per namespace. It is only used with the namespace-level layout, whose series are
     * shared by all handles of a namespace and can be removed only when the last one is closed.
     */
    private static final ConcurrentHashMap<String, Integer> NAMESPACE_HANDLES = new ConcurrentHashMap<>();

    private final String[] labelSucceed;
    private final String[] labelFailed;
    private final String[] commitLatencyLabel;

    private final String namespace;
    private final String topic;
    private final String subscription;

    /** Set when this handle released its namespace-level series, so that closing it twice releases them only once. */
    private final AtomicBoolean namespaceReleased = new AtomicBoolean();

    private final LongAdder commitTxnSucceedCounter = new LongAdder();
    private final LongAdder commitTxnFailedCounter = new LongAdder();
    private final LongAdder abortTxnSucceedCounter = new LongAdder();
    private final LongAdder abortTxnFailedCounter = new LongAdder();

    /**
     * Set when the topic and subscription series of this handle were removed, so that a late record does not
     * create them again. It stays false with the namespace-level layout, whose series are shared by all handles.
     * It is read and written only while holding {@link #closeLock}, so that a record never re-creates a series
     * that {@link #close()} is removing.
     */
    private boolean closed;
    private final Object closeLock = new Object();

    private volatile PendingAckHandleAttributes attributes = null;
    private static final AtomicReferenceFieldUpdater<PendingAckHandleStatsImpl, PendingAckHandleAttributes>
            ATTRIBUTES_UPDATER = AtomicReferenceFieldUpdater.newUpdater(
                    PendingAckHandleStatsImpl.class, PendingAckHandleAttributes.class, "attributes");

    public PendingAckHandleStatsImpl(String topic, String subscription, boolean exposeTopicLevelMetrics) {
        initialize(exposeTopicLevelMetrics);

        String namespace;
        if (StringUtils.isBlank(topic)) {
            namespace = topic = "unknown";
        } else {
            try {
                namespace = TopicName.get(topic).getNamespace();
            } catch (IllegalArgumentException ex) {
                namespace = "unknown";
            }
        }

        this.namespace = namespace;
        this.topic = topic;
        this.subscription = subscription;

        labelSucceed = exposeTopicLevelMetrics0
                ? new String[]{namespace, topic, subscription, "succeed"} : new String[]{namespace, "succeed"};
        labelFailed = exposeTopicLevelMetrics0
                ? new String[]{namespace, topic, subscription, "failed"} : new String[]{namespace, "failed"};
        commitLatencyLabel = exposeTopicLevelMetrics0
                ? new String[]{namespace, topic, subscription} : new String[]{namespace};

        if (!exposeTopicLevelMetrics0) {
            NAMESPACE_HANDLES.merge(namespace, 1, Integer::sum);
        }
    }

    @Override
    public void recordCommitTxn(boolean success, long nanos) {
        String[] labels;
        LongAdder counter;
        if (success) {
            labels = labelSucceed;
            counter = commitTxnSucceedCounter;
        } else {
            labels = labelFailed;
            counter = commitTxnFailedCounter;
        }
        recordIfOpen(() -> {
            if (success) {
                commitTxnLatency.labelValues(commitLatencyLabel).observe(TimeUnit.NANOSECONDS.toMicros(nanos));
            }
            commitTxnCounter.labelValues(labels).inc();
        });
        counter.increment();
    }

    @Override
    public void recordAbortTxn(boolean success) {
        recordIfOpen(() -> abortTxnCounter.labelValues(success ? labelSucceed : labelFailed).inc());
        var counter = success ? abortTxnSucceedCounter : abortTxnFailedCounter;
        counter.increment();
    }

    /**
     * Writes to the Prometheus series of this handle. With the topic-level layout the write runs under
     * {@link #closeLock} and only while the handle is open. With the namespace-level layout it runs under the lock
     * of the namespace entry, which {@link #close()} also holds while it removes the shared series, and only while
     * the namespace has an open handle, so that a record never creates a series that was removed. A record of a
     * closed handle still counts as long as another handle keeps the shared series of the namespace.
     */
    private void recordIfOpen(Runnable record) {
        if (exposeTopicLevelMetrics0) {
            synchronized (closeLock) {
                if (!closed) {
                    record.run();
                }
            }
            return;
        }
        NAMESPACE_HANDLES.computeIfPresent(namespace, (ns, handles) -> {
            record.run();
            return handles;
        });
    }

    @Override
    public void close() {
        if (exposeTopicLevelMetrics0) {
            synchronized (closeLock) {
                closed = true;
                commitTxnCounter.remove(this.labelSucceed);
                commitTxnCounter.remove(this.labelFailed);
                abortTxnCounter.remove(this.labelSucceed);
                abortTxnCounter.remove(this.labelFailed);
                commitTxnLatency.remove(this.commitLatencyLabel);
            }
        } else if (namespaceReleased.compareAndSet(false, true)) {
            // The namespace-level series are shared by all handles of the namespace: remove them with the last one.
            NAMESPACE_HANDLES.computeIfPresent(namespace, (ns, handles) -> {
                if (handles > 1) {
                    return handles - 1;
                }
                commitTxnCounter.remove(ns, "succeed");
                commitTxnCounter.remove(ns, "failed");
                abortTxnCounter.remove(ns, "succeed");
                abortTxnCounter.remove(ns, "failed");
                commitTxnLatency.remove(ns);
                return null;
            });
        }
    }

    @Override
    public long getCommitSuccessCount() {
        return commitTxnSucceedCounter.sum();
    }

    @Override
    public long getCommitFailedCount() {
        return commitTxnFailedCounter.sum();
    }

    @Override
    public long getAbortSuccessCount() {
        return abortTxnSucceedCounter.sum();
    }

    @Override
    public long getAbortFailedCount() {
        return abortTxnFailedCounter.sum();
    }

    @Override
    public PendingAckHandleAttributes getAttributes() {
        if (attributes != null) {
            return attributes;
        }
        return ATTRIBUTES_UPDATER.updateAndGet(PendingAckHandleStatsImpl.this,
                old -> old != null ? old : new PendingAckHandleAttributes(topic, subscription));
    }

    /**
     * Unregisters the static metrics and forgets the open handles, so that the next handle registers them again
     * with the layout it asks for.
     */
    @VisibleForTesting
    static void resetForTest() {
        for (var metric : new Collector[]{
                commitTxnCounter, abortTxnCounter, commitTxnLatency}) {
            if (metric != null) {
                PrometheusRegistry.defaultRegistry.unregister(metric);
            }
        }
        NAMESPACE_HANDLES.clear();
        INITIALIZED.set(false);
    }

    static void initialize(boolean exposeTopicLevelMetrics) {
        if (INITIALIZED.compareAndSet(false, true)) {
            exposeTopicLevelMetrics0 = exposeTopicLevelMetrics;

            String[] labelNames = exposeTopicLevelMetrics
                    ? new String[]{"namespace", "topic", "subscription", "status"}
                    : new String[]{"namespace", "status"};

            // Nothing exports exemplars, so the metrics skip the sampling that 1.x metrics do by default.
            commitTxnCounter = Counter.builder()
                    .name("pulsar_txn_tp_committed_count")
                    .help("-")
                    .labelNames(labelNames)
                    .withoutExemplars()
                    .register();

            abortTxnCounter = Counter.builder()
                    .name("pulsar_txn_tp_aborted_count")
                    .help("-")
                    .labelNames(labelNames)
                    .withoutExemplars()
                    .register();

            commitTxnLatency = Summary.builder()
                    .name("pulsar_txn_tp_commit_latency")
                    .help("-")
                    .quantile(0.5, 0.01)
                    .quantile(0.9, 0.01)
                    .quantile(0.99, 0.01)
                    .quantile(0.999, 0.01)
                    .maxAgeSeconds(QUANTILE_WINDOW_SECONDS)
                    .labelNames(exposeTopicLevelMetrics
                            ? new String[]{"namespace", "topic", "subscription"} : new String[]{"namespace"})
                    .withoutExemplars()
                    .register();
        }
    }
}
