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
package org.apache.pulsar.functions.instance.stats;

import com.google.common.collect.EvictingQueue;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionStatus;

@CustomLog
public abstract class ComponentStatsManager implements AutoCloseable {

    protected String[] metricsLabels;

    protected ScheduledFuture<?> scheduledFuture;

    protected final FunctionCollectorRegistry collectorRegistry;

    @SuppressWarnings("unchecked") // empty queue is used as a typed return value
    protected final EvictingQueue<FunctionStatus.ExceptionInformation> emptyQueue =
            EvictingQueue.create(0);

    /** Serialize eviction and insertion with snapshots so status readers never iterate the live queue. */
    static final class ExceptionHistory {
        private static final int CAPACITY = 10;
        private final EvictingQueue<FunctionStatus.ExceptionInformation> exceptions = EvictingQueue.create(CAPACITY);

        synchronized void add(FunctionStatus.ExceptionInformation info) {
            exceptions.add(info);
        }

        synchronized EvictingQueue<FunctionStatus.ExceptionInformation> snapshot() {
            EvictingQueue<FunctionStatus.ExceptionInformation> snapshot = EvictingQueue.create(CAPACITY);
            snapshot.addAll(exceptions);
            return snapshot;
        }
    }

    public static final String USER_METRIC_PREFIX = "user_metric_";

    public static final String[] METRICS_LABEL_NAMES =
            {"tenant", "namespace", "name", "instance_id", "cluster", "fqfn"};

    protected static final String[] EXCEPTION_METRICS_LABEL_NAMES;

    private static final PrometheusTextFormatWriter TEXT_WRITER = PrometheusTextFormatWriter.builder()
            .setIncludeCreatedTimestamps(false).build();

    static {
        EXCEPTION_METRICS_LABEL_NAMES = Arrays.copyOf(METRICS_LABEL_NAMES, METRICS_LABEL_NAMES.length + 1);
        EXCEPTION_METRICS_LABEL_NAMES[METRICS_LABEL_NAMES.length] = "error";
    }

    public static ComponentStatsManager getStatsManager(FunctionCollectorRegistry collectorRegistry,
                                  String[] metricsLabels,
                                  ScheduledExecutorService scheduledExecutorService,
                                  FunctionDetails.ComponentType componentType) {
        switch (componentType) {
            case FUNCTION:
                return new FunctionStatsManager(collectorRegistry, metricsLabels, scheduledExecutorService);
            case SOURCE:
                return new SourceStatsManager(collectorRegistry, metricsLabels, scheduledExecutorService);
            case SINK:
                return new SinkStatsManager(collectorRegistry, metricsLabels, scheduledExecutorService);
            default:
                throw new RuntimeException("Unknown component type: " + componentType);
        }
    }

    public ComponentStatsManager(FunctionCollectorRegistry collectorRegistry,
                                 String[] metricsLabels,
                                 ScheduledExecutorService scheduledExecutorService) {

        this.collectorRegistry = collectorRegistry;
        this.metricsLabels = metricsLabels;

        scheduledFuture = scheduledExecutorService.scheduleAtFixedRate(() -> {
            try {
                reset();
            } catch (Exception e) {
                log.error().exception(e).log("Failed to reset metrics for 1min window");
            }
        }, 1, 1, TimeUnit.MINUTES);
    }

    public abstract void reset();

    public abstract void incrTotalReceived();

    public abstract void incrTotalProcessedSuccessfully();

    public abstract void incrSysExceptions(Throwable sysException);

    public abstract void incrUserExceptions(Throwable userException);

    public abstract void incrSourceExceptions(Throwable userException);

    public abstract void incrSinkExceptions(Throwable userException);

    public abstract void setLastInvocation(long ts);


    public abstract void processTimeEnd(long startTime);

    public abstract double getTotalProcessedSuccessfully();

    public abstract double getTotalRecordsReceived();

    public abstract double getTotalSysExceptions();

    public abstract double getTotalUserExceptions();

    public abstract double getLastInvocation();

    public abstract double getAvgProcessLatency();

    public abstract double getTotalProcessedSuccessfully1min();

    public abstract double getTotalRecordsReceived1min();

    public abstract double getTotalSysExceptions1min();

    public abstract double getTotalUserExceptions1min();

    public abstract double getAvgProcessLatency1min();

    public abstract EvictingQueue<FunctionStatus.ExceptionInformation>
    getLatestUserExceptions();

    public abstract EvictingQueue<FunctionStatus.ExceptionInformation>
    getLatestSystemExceptions();

    public abstract EvictingQueue<FunctionStatus.ExceptionInformation>
    getLatestSourceExceptions();

    public abstract EvictingQueue<FunctionStatus.ExceptionInformation>
    getLatestSinkExceptions();

    public String getStatsAsString() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        TEXT_WRITER.write(out, collectorRegistry.scrape());
        return out.toString(StandardCharsets.UTF_8);
    }

    /** A counter with the component labels, shared with the other instances on the same registry. */
    protected Counter counter(String name, String help) {
        return collectorRegistry.registerIfNotExist(name, Counter.builder()
                .name(name)
                .help(help)
                .labelNames(METRICS_LABEL_NAMES)
                .build());
    }

    /** A gauge with the component labels, shared with the other instances on the same registry. */
    protected Gauge gauge(String name, String help) {
        return collectorRegistry.registerIfNotExist(name, Gauge.builder()
                .name(name)
                .help(help)
                .labelNames(METRICS_LABEL_NAMES)
                .build());
    }

    /** A gauge with the component labels plus the exception message, set to 1 when an exception is reported. */
    protected Gauge exceptionGauge(String name, String help) {
        return collectorRegistry.registerIfNotExist(name, Gauge.builder()
                .name(name)
                .help(help)
                .labelNames(EXCEPTION_METRICS_LABEL_NAMES)
                .build());
    }

    protected FunctionStatus.ExceptionInformation getExceptionInfo(Throwable th, long ts) {
        FunctionStatus.ExceptionInformation exceptionInfo = new FunctionStatus.ExceptionInformation();
        exceptionInfo.setMsSinceEpoch(ts);
        String msg = String.format("[%s]: %s", th.getClass().getName(), th.getMessage());
        if (msg != null) {
            exceptionInfo.setExceptionString(msg);
        }
        return exceptionInfo;
    }


    @Override
    public void close() {
        if (scheduledFuture != null) {
            scheduledFuture.cancel(false);
            scheduledFuture = null;
        }
    }
}
