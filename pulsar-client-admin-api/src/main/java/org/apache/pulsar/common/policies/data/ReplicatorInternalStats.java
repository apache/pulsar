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

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import lombok.Value;
import lombok.experimental.Accessors;

/** Snapshot of one persistent topic's outbound replicator, including its unfinished cursor reads. */
@JsonInclude(JsonInclude.Include.ALWAYS)
@Value
@Accessors(fluent = true)
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
public class ReplicatorInternalStats {
    Integer producerQueueSize;
    int producerQueueMaxSize;
    Boolean sendingMessageSchemaCompatible;
    Failure lastProducerStartFailure;
    Failure lastReadFailure;
    Failure lastPublishFailure;
    ProducerRetry lastProducerRetry;
    List<ReadTask> inFlightTasks;

    @JsonCreator
    public ReplicatorInternalStats(
            @JsonProperty("producerQueueSize") Integer producerQueueSize,
            @JsonProperty("producerQueueMaxSize") int producerQueueMaxSize,
            @JsonProperty("sendingMessageSchemaCompatible") Boolean sendingMessageSchemaCompatible,
            @JsonProperty("lastProducerStartFailure") Failure lastProducerStartFailure,
            @JsonProperty("lastReadFailure") Failure lastReadFailure,
            @JsonProperty("lastPublishFailure") Failure lastPublishFailure,
            @JsonProperty("lastProducerRetry") ProducerRetry lastProducerRetry,
            @JsonProperty("inFlightTasks") List<ReadTask> inFlightTasks) {
        this.producerQueueSize = producerQueueSize;
        this.producerQueueMaxSize = producerQueueMaxSize;
        this.sendingMessageSchemaCompatible = sendingMessageSchemaCompatible;
        this.lastProducerStartFailure = lastProducerStartFailure;
        this.lastReadFailure = lastReadFailure;
        this.lastPublishFailure = lastPublishFailure;
        this.lastProducerRetry = lastProducerRetry;
        this.inFlightTasks = inFlightTasks;
    }

    @Value
    @Accessors(fluent = true)
    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class Failure {
        long timestamp;
        String message;

        @JsonCreator
        public Failure(
                @JsonProperty("timestamp") long timestamp,
                @JsonProperty("message") String message) {
            this.timestamp = timestamp;
            this.message = message;
        }
    }

    @JsonInclude(JsonInclude.Include.ALWAYS)
    @Value
    @Accessors(fluent = true)
    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class ProducerRetry {
        long timestamp;
        String reason;
        String sourcePosition;

        @JsonCreator
        public ProducerRetry(
                @JsonProperty("timestamp") long timestamp,
                @JsonProperty("reason") String reason,
                @JsonProperty("sourcePosition") String sourcePosition) {
            this.timestamp = timestamp;
            this.reason = reason;
            this.sourcePosition = sourcePosition;
        }
    }

    @JsonInclude(JsonInclude.Include.ALWAYS)
    @Value
    @Accessors(fluent = true)
    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class ReadTask {
        String readPos;
        int readingEntries;
        Integer entries;
        int completedEntries;
        boolean skipReadResultDueToCursorRewind;
        String readException;

        @JsonCreator
        public ReadTask(
                @JsonProperty("readPos") String readPos,
                @JsonProperty("readingEntries") int readingEntries,
                @JsonProperty("entries") Integer entries,
                @JsonProperty("completedEntries") int completedEntries,
                @JsonProperty("skipReadResultDueToCursorRewind") boolean skipReadResultDueToCursorRewind,
                @JsonProperty("readException") String readException) {
            this.readPos = readPos;
            this.readingEntries = readingEntries;
            this.entries = entries;
            this.completedEntries = completedEntries;
            this.skipReadResultDueToCursorRewind = skipReadResultDueToCursorRewind;
            this.readException = readException;
        }
    }
}
