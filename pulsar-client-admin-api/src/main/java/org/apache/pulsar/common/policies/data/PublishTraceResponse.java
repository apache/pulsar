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

package org.apache.pulsar.common.policies.data;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Value;
import lombok.experimental.Accessors;

/** Per-target outcomes of a temporary publish-trace request. */
@Value
@Accessors(fluent = true)
@AllArgsConstructor
@NoArgsConstructor(access = AccessLevel.PRIVATE, force = true)
public class PublishTraceResponse {
    @JsonProperty("results")
    List<Result> results;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Value
    @Accessors(fluent = true)
    @AllArgsConstructor
    @NoArgsConstructor(access = AccessLevel.PRIVATE, force = true)
    public static class Result {
        @JsonProperty("target")
        String target;
        @JsonProperty("status")
        String status;
        @JsonProperty("sample_rate")
        Double sampleRate;
        @JsonProperty("min_duration_ms")
        Long minDurationMs;
        @JsonProperty("expires_at")
        String expiresAt;
        @JsonProperty("reason")
        String reason;
        @JsonProperty("retryable")
        Boolean retryable;

        public static Result failed(String target, String reason, boolean retryable) {
            return new Result(target, "failed", null, null, null, reason, retryable);
        }
    }
}
