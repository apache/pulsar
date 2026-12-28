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
package org.apache.pulsar.tests.performance.launcher;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * A scenario's {@code topicStats} section: how the launcher samples the topics' backlogs and message counters during
 * the run. Two scenarios that are compared need the same, since sampling costs the brokers CPU.
 *
 * <pre>
 * topicStats:
 *   source: metrics
 *   intervalSeconds: 5
 * </pre>
 *
 * @param source {@code admin} for a request of the admin API per topic, see {@link TopicStatsSampler}, the default;
 *               {@code metrics} for one of each broker's Prometheus metrics, see {@link MetricsStatsSampler}, the
 *               default of scalable topics, whose segments' counters the admin API doesn't have; {@code none}
 * @param intervalSeconds with {@code metrics}, the time between two samples
 */
record TopicStatsSettings(String source, int intervalSeconds) {
    static final String ADMIN = "admin";
    static final String METRICS = "metrics";
    static final String NONE = "none";
    static final int DEFAULT_INTERVAL_SECONDS = 5;
    private static final String SOURCE = "source";
    private static final String INTERVAL_SECONDS = "intervalSeconds";

    /** Reads the section, which may be missing, of a scenario with scalable topics or without. */
    static TopicStatsSettings read(JsonNode section, boolean scalable) {
        if (!section.isMissingNode() && !section.isNull() && !section.isObject()) {
            throw new IllegalArgumentException("topicStats must be a mapping with " + SOURCE + " and "
                    + INTERVAL_SECONDS);
        }
        section.fieldNames().forEachRemaining(field -> {
            if (!List.of(SOURCE, INTERVAL_SECONDS).contains(field)) {
                throw new IllegalArgumentException("topicStats." + field + " isn't a setting; topicStats has "
                        + SOURCE + " and " + INTERVAL_SECONDS);
            }
        });
        String source = section.path(SOURCE).asText(scalable ? METRICS : ADMIN);
        if (!List.of(ADMIN, METRICS, NONE).contains(source)) {
            throw new IllegalArgumentException("topicStats.source must be one of " + List.of(ADMIN, METRICS, NONE)
                    + ", not " + source);
        }
        if (scalable && ADMIN.equals(source)) {
            throw new IllegalArgumentException("topics.scalable needs topicStats.source metrics or none, since the"
                    + " admin API doesn't have the segments' message counters");
        }
        JsonNode interval = section.path(INTERVAL_SECONDS);
        if (interval.isMissingNode() || interval.isNull()) {
            return new TopicStatsSettings(source, DEFAULT_INTERVAL_SECONDS);
        }
        if (!interval.isIntegralNumber() || !interval.canConvertToInt() || interval.intValue() < 1) {
            throw new IllegalArgumentException("topicStats." + INTERVAL_SECONDS + " must be a whole number of seconds,"
                    + " 1 or more; topicStats." + SOURCE + ": " + NONE + " turns the sampling off");
        }
        if (ADMIN.equals(source)) {
            throw new IllegalArgumentException("topicStats." + INTERVAL_SECONDS + " needs topicStats." + SOURCE
                    + ": " + METRICS);
        }
        return new TopicStatsSettings(source, interval.intValue());
    }

    /**
     * Fails for a scenario that needs the admin API's stats.
     *
     * @param remote whether the topics are replicated to a remote cluster, whose replicators only it has
     * @param checksBacklog whether the launcher checks the backlog after the run with it
     */
    void check(boolean remote, boolean checksBacklog) {
        if (!ADMIN.equals(source) && (remote || checksBacklog)) {
            throw new IllegalArgumentException("topicStats.source " + source + " doesn't support "
                    + (remote ? "cluster.remote" : "applications.mode latestState") + ", which needs " + ADMIN);
        }
    }
}
