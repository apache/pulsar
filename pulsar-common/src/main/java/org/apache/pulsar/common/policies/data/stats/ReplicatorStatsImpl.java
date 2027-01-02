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
package org.apache.pulsar.common.policies.data.stats;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import lombok.Data;
import org.apache.pulsar.common.policies.data.ReplicatorHealth;
import org.apache.pulsar.common.policies.data.ReplicatorStats;

/**
 * Statistics about a replicator.
 */
@Data
@SuppressWarnings("deprecation") // Implements deprecated ReplicatorStats rate fields for backward compatibility
public class ReplicatorStatsImpl implements ReplicatorStats {

    /** Total rate of messages received from the remote cluster (msg/s). */
    public double msgRateIn;

    @JsonIgnore
    private final LongAdder msgInCount = new LongAdder();

    /** Total throughput received from the remote cluster (bytes/s). */
    public double msgThroughputIn;

    @JsonIgnore
    private final LongAdder bytesInCount = new LongAdder();

    /** Total rate of messages delivered to the replication-subscriber (msg/s). */
    public double msgRateOut;

    @JsonIgnore
    private final LongAdder msgOutCount = new LongAdder();

    /** Total throughput delivered to the replication-subscriber (bytes/s). */
    public double msgThroughputOut;

    @JsonIgnore
    private final LongAdder bytesOutCount = new LongAdder();

    /** Total rate of messages expired (msg/s). */
    public double msgRateExpired;

    @JsonIgnore
    private final LongAdder msgExpiredCount = new LongAdder();

    /** Number of messages pending to be replicated to remote cluster. */
    public long replicationBacklog;

    /** is the replication-subscriber up and running to replicate to remote cluster. */
    public boolean connected;

    /** Time in seconds from the time a message was produced to the time when it is about to be replicated. */
    public long replicationDelayInSeconds;

    /** Address of incoming replication connection. */
    public String inboundConnection;

    /** Timestamp of incoming connection establishment time. */
    public String inboundConnectedSince;

    /** Address of outbound replication connection. */
    public String outboundConnection;

    /** Timestamp of outbound connection establishment time. */
    public String outboundConnectedSince;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String replicatorState;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String producerState;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public ReplicatorHealth replicatorHealth;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long lastCursorReadStartedAt;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long lastSendStartedAt;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long lastReplicationSucceededAt;

    public ReplicatorStatsImpl add(ReplicatorStatsImpl stats) {
        Objects.requireNonNull(stats);
        this.msgRateIn += stats.msgRateIn;
        this.msgThroughputIn += stats.msgThroughputIn;
        this.msgRateOut += stats.msgRateOut;
        this.msgThroughputOut += stats.msgThroughputOut;
        this.msgInCount.add(stats.getMsgInCount());
        this.bytesInCount.add(stats.getBytesInCount());
        this.msgOutCount.add(stats.getMsgOutCount());
        this.bytesOutCount.add(stats.getBytesOutCount());
        this.msgRateExpired += stats.msgRateExpired;
        this.msgExpiredCount.add(stats.getMsgExpiredCount());
        this.replicationBacklog += stats.replicationBacklog;
        this.connected &= stats.connected;
        this.replicationDelayInSeconds = Math.max(this.replicationDelayInSeconds, stats.replicationDelayInSeconds);
        return this;
    }

    @Override
    @JsonProperty
    public long getMsgInCount() {
        return msgInCount.sum();
    }

    @JsonProperty
    private void setMsgInCount(long count) {
        msgInCount.reset();
        msgInCount.add(count);
    }

    @Override
    @JsonProperty
    public long getBytesInCount() {
        return bytesInCount.sum();
    }

    @JsonProperty
    private void setBytesInCount(long count) {
        bytesInCount.reset();
        bytesInCount.add(count);
    }

    public void incrementPublishCount(int numOfMessages, long msgSizeInBytes) {
        msgInCount.add(numOfMessages);
        bytesInCount.add(msgSizeInBytes);
    }

    @Override
    @JsonProperty
    public long getMsgOutCount() {
        return msgOutCount.sum();
    }

    @JsonProperty
    private void setMsgOutCount(long count) {
        msgOutCount.reset();
        msgOutCount.add(count);
    }

    public void incrementMsgOutCounter() {
        msgOutCount.increment();
    }

    @Override
    @JsonProperty
    public long getBytesOutCount() {
        return bytesOutCount.sum();
    }

    @JsonProperty
    private void setBytesOutCount(long count) {
        bytesOutCount.reset();
        bytesOutCount.add(count);
    }

    public void incrementBytesOutCounter(long bytes) {
        bytesOutCount.add(bytes);
    }

    @Override
    @JsonProperty
    public long getMsgExpiredCount() {
        return msgExpiredCount.sum();
    }

    @JsonProperty
    private void setMsgExpiredCount(long count) {
        msgExpiredCount.reset();
        msgExpiredCount.add(count);
    }

    public void incrementMsgExpiredCount() {
        msgExpiredCount.increment();
    }

    public void addMsgExpiredCount(long count) {
        msgExpiredCount.add(count);
    }
}
