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

package org.apache.pulsar.broker.service;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;

/** The effective immutable rule and the previously applied logical rule, if an exact rule overrides it. */
public record PublishTraceRule(Scope scope, double rate, long thresholdMs, long periodSeconds, long expiresAt,
                               PublishTraceRule fallback) {
    public enum Scope { BROKER, LOGICAL, EXACT }

    public PublishTraceRule(Scope scope, PublishTraceRequest request, long deadline) {
        this(scope, request.sampleRate(), request.minDurationMs(), request.periodSeconds(), deadline, null);
    }

    public PublishTraceRule overriding(PublishTraceRule previous) {
        return new PublishTraceRule(scope, rate, thresholdMs, periodSeconds, expiresAt, previous);
    }

    public PublishTraceRule active(long now) {
        return now < expiresAt ? this : fallback == null ? null : fallback.active(now);
    }

    public boolean samples() {
        return rate == 1 || (rate > 0 && ThreadLocalRandom.current().nextDouble() < rate);
    }

    public boolean matches(PublishTraceRule other) {
        return rate == other.rate && thresholdMs == other.thresholdMs && periodSeconds == other.periodSeconds;
    }

    public static Result unsupportedShadowTopic(String target) {
        return Result.failed(target, "Publish tracing is unsupported on Shadow topics", false);
    }

    public Result result(String target, String status) {
        return new Result(target, status, rate, thresholdMs, Instant.ofEpochMilli(expiresAt).toString(), null, null);
    }
}
