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

import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.ToString;
import org.apache.pulsar.common.policies.data.ConsumerStats;
import org.apache.pulsar.common.policies.data.DrainingHash;
import org.apache.pulsar.common.util.DateFormatter;

/**
 * Consumer statistics.
 */
@Data
@SuppressWarnings("deprecation") // Implements deprecated ConsumerStats fields for backward compatibility
public class ConsumerStatsImpl implements ConsumerStats, Cloneable {
    /** the app id. */
    public String appId;

    /** Total rate of messages delivered to the consumer (msg/s). */
    public double msgRateOut;

    /** Total throughput delivered to the consumer (bytes/s). */
    public double msgThroughputOut;

    /** Total bytes delivered to consumer (bytes). */
    public long bytesOutCounter;

    /** Total messages delivered to consumer (msg). */
    public long msgOutCounter;

    /** Total rate of messages redelivered by this consumer (msg/s). */
    public double msgRateRedeliver;

    /**
     * Total rate of message ack (msg/s).
     */
    public double messageAckRate;

    /** The total rate of chunked messages delivered to this consumer. */
    public double chunkedMessageRate;

    /** Name of the consumer. */
    public String consumerName;

    /** Number of available message permits for the consumer. */
    public int availablePermits;

    /**
     * Number of unacknowledged messages for the consumer, where an unacknowledged message is one that has been
     * sent to the consumer but not yet acknowledged. This field is only meaningful when using a
     * {@link org.apache.pulsar.client.api.SubscriptionType} that tracks individual message acknowledgement, like
     * {@link org.apache.pulsar.client.api.SubscriptionType#Shared} or
     * {@link org.apache.pulsar.client.api.SubscriptionType#Key_Shared}.
     */
    public int unackedMessages;

    /** Estimated messages per entry, or zero if no estimate is available. */
    public int avgMessagesPerEntry;

    // Keep the original estimates so rounding the reported mean does not affect subsequent additions.
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @ToString.Exclude
    private transient long messagesPerEntrySum;

    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @ToString.Exclude
    private transient int messagesPerEntryCount;

    /** Flag to verify if consumer is blocked due to reaching threshold of unacked messages. */
    public boolean blockedConsumerOnUnackedMsgs;

    /**
     * For Key_Shared AUTO_SPLIT ordered subscriptions: The current number of hashes in the draining state.
     */
    public int drainingHashesCount;

    /**
     * For Key_Shared AUTO_SPLIT ordered subscriptions: The total number of hashes cleared from the draining state for
     * the consumer.
     */
    public long drainingHashesClearedTotal;

    /**
     * For Key_Shared AUTO_SPLIT ordered subscriptions: The total number of unacked messages for all draining hashes.
     */
    public int drainingHashesUnackedMessages;

    /**
     * For Key_Shared subscription in AUTO_SPLIT ordered mode:
     * Retrieves the draining hashes for this consumer.
     *
     * @return a list of draining hashes for this consumer
     */
    public List<DrainingHash> drainingHashes;

    /** Address of this consumer. */
    private String address;
    /** Timestamp of connection. */
    private String connectedSince;
    /** Client library version. */
    private String clientVersion;

    // ignore this json field to skip from stats in future release. replaced with readable #getLastAckedTime().
    @Deprecated
    public long lastAckedTimestamp;
    // ignore this json field to skip from stats in future release. replaced with readable #getLastConsumedTime().
    @Deprecated
    public long lastConsumedTimestamp;

    // The first timestamp of successfully sending a message to the consumer
    public long firstMessagesSentTimestamp;
    public long lastConsumedFlowTimestamp;
    // The first timestamp of consumer flow request
    public long firstConsumedFlowTimestamp;


    /** Hash ranges assigned to this consumer if in Key_Shared subscription mode. */
    public List<int[]> keyHashRangeArrays;

    /** Metadata (key/value strings) associated with this consumer. */
    public Map<String, String> metadata;

    /** Return a shallow copy of the stats. Collection fields are shared until replaced. */
    @Override
    @SneakyThrows(CloneNotSupportedException.class)
    public ConsumerStatsImpl clone() {
        return (ConsumerStatsImpl) super.clone();
    }

    public ConsumerStatsImpl add(ConsumerStatsImpl stats) {
        Objects.requireNonNull(stats);
        this.msgRateOut += stats.msgRateOut;
        this.messageAckRate += stats.messageAckRate;
        this.chunkedMessageRate += stats.chunkedMessageRate;
        this.msgThroughputOut += stats.msgThroughputOut;
        this.bytesOutCounter += stats.bytesOutCounter;
        this.msgOutCounter += stats.msgOutCounter;
        this.msgRateRedeliver += stats.msgRateRedeliver;
        this.availablePermits += stats.availablePermits;
        this.unackedMessages += stats.unackedMessages;
        // Subscription stats can combine different consumers at the same list position.
        boolean sameConsumer = this.consumerName != null && this.consumerName.equals(stats.consumerName);
        addAvgMessagesPerEntry(stats.avgMessagesPerEntry, sameConsumer);
        this.blockedConsumerOnUnackedMsgs = stats.blockedConsumerOnUnackedMsgs
                || (sameConsumer && this.blockedConsumerOnUnackedMsgs);
        this.drainingHashesCount = stats.drainingHashesCount;
        this.drainingHashesClearedTotal += stats.drainingHashesClearedTotal;
        this.drainingHashesUnackedMessages = stats.drainingHashesUnackedMessages;
        this.drainingHashes = stats.drainingHashes;
        this.keyHashRangeArrays = stats.keyHashRangeArrays;
        this.consumerName = stats.consumerName;
        this.firstMessagesSentTimestamp = stats.firstMessagesSentTimestamp;
        this.firstConsumedFlowTimestamp = stats.firstConsumedFlowTimestamp;
        return this;
    }

    private void addAvgMessagesPerEntry(int estimate, boolean sameConsumer) {
        if (!sameConsumer) {
            messagesPerEntrySum = 0;
            messagesPerEntryCount = 0;
        } else if (messagesPerEntryCount == 0 && avgMessagesPerEntry > 0) {
            // The receiver may already contain a single partition's stats.
            messagesPerEntrySum = avgMessagesPerEntry;
            messagesPerEntryCount = 1;
        }
        if (estimate > 0) {
            messagesPerEntrySum += estimate;
            messagesPerEntryCount++;
        }
        avgMessagesPerEntry = messagesPerEntryCount == 0 ? 0
                : (int) Math.round((double) messagesPerEntrySum / messagesPerEntryCount);
    }

    public String getAddress() {
        return address;
    }

    public void setAddress(String address) {
        this.address = address;
    }

    public String getConnectedSince() {
        return connectedSince;
    }

    public void setConnectedSince(String connectedSince) {
        this.connectedSince = connectedSince;
    }

    public String getClientVersion() {
        return clientVersion;
    }

    public void setClientVersion(String clientVersion) {
        this.clientVersion = clientVersion;
    }

    public String getLastAckedTime() {
        return DateFormatter.format(lastAckedTimestamp);
    }

    public String getLastConsumedTime() {
        return DateFormatter.format(lastConsumedTimestamp);
    }
}
