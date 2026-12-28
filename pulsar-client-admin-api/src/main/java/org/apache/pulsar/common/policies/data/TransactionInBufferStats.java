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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

/**
 * A transaction as observed on one physical topic partition. To interpret the result, the caller must have a
 * message ID from a successful write by this transaction to that partition. Pass its ledger ID to
 * {@link #getTransactionStatus(long)}.
 *
 * <p>Check {@link #tbState} first. Older brokers omit it, giving {@link TransactionStatus#BROKER_UNSUPPORTED}.
 * Retry during recovery.
 * For {@code Ready} and {@code NoSnapshot}, compare the known message's ledger ID with {@link #firstLedgerId}.
 * An empty ledger list or a message ledger ID strictly below the boundary gives
 * {@link TransactionStatus#EXPIRED_OR_TRUNCATED}. Equality is within the retained range.
 * For a retained message, {@code NoSnapshot} gives {@link TransactionStatus#UNKNOWN} because recovery
 * skipped transaction replay when it found no snapshot.
 *
 * <p>Within that range on a ready buffer, a non-null {@link #startPosition} indicates an ongoing transaction.
 * When the start position is absent, {@link #aborted} is true for an aborted transaction and false for a committed
 * transaction on this partition. The broker reports a start position and an abort indication as mutually exclusive.
 */
@Data
@JsonIgnoreProperties("transactionStatus")
public class TransactionInBufferStats {

    /** Outcome of looking up a known transactional message on this partition. */
    public enum TransactionStatus {
        ONGOING,
        COMMITTED,
        ABORTED,
        /** The partition retains no data ledgers, or its first retained ledger is newer than the message's ledger. */
        EXPIRED_OR_TRUNCATED,
        /** The buffer is starting, replaying its state, or writing its first snapshot. Query again once ready. */
        BUFFER_INITIALIZING,
        /**
         * This buffer instance is closed, for example during topic transfer, unload, or deletion.
         * If the partition still exists, query its current owner again.
         */
        BUFFER_CLOSED,
        /**
         * The broker version is too old to support partition-local transaction status lookup.
         * Its stats response omits {@link TransactionInBufferStats#tbState}.
         */
        BROKER_UNSUPPORTED,
        /** The response provides insufficient information to determine an outcome. */
        UNKNOWN
    }

    /** First message position of an ongoing transaction. */
    public String startPosition;

    /** Whether the buffer records this transaction as aborted. */
    public boolean aborted;

    /** Transaction buffer state sampled before the start position and abort flag. Null for older broker responses. */
    public String tbState;

    /** Oldest ledger ID sampled after the transaction lookup. Null for an empty ledger list or an older broker. */
    public Long firstLedgerId;

    /**
     * Determines the transaction's status on the partition that accepted the message.
     *
     * @param messageLedgerId non-negative ledger ID of a message successfully written by this transaction
     *                        to this partition
     * @return the partition-local outcome or the reason it cannot be determined
     * @throws IllegalArgumentException if {@code messageLedgerId} is negative
     */
    @JsonIgnore
    public TransactionStatus getTransactionStatus(long messageLedgerId) {
        if (messageLedgerId < 0) {
            throw new IllegalArgumentException("messageLedgerId must be non-negative: " + messageLedgerId);
        }
        if (tbState == null) {
            return TransactionStatus.BROKER_UNSUPPORTED;
        }
        boolean noSnapshot = "NoSnapshot".equals(tbState);
        if (!"Ready".equals(tbState) && !noSnapshot) {
            switch (tbState) {
                case "None":
                case "Initializing":
                case "FirstSnapshotting":
                    return TransactionStatus.BUFFER_INITIALIZING;
                case "Close":
                case "ClosedAndCleared":
                    return TransactionStatus.BUFFER_CLOSED;
                default:
                    return TransactionStatus.UNKNOWN;
            }
        }
        if (firstLedgerId == null || messageLedgerId < firstLedgerId) {
            return TransactionStatus.EXPIRED_OR_TRUNCATED;
        }
        if (noSnapshot) {
            return TransactionStatus.UNKNOWN;
        }
        if (startPosition != null) {
            return TransactionStatus.ONGOING;
        }
        return aborted ? TransactionStatus.ABORTED : TransactionStatus.COMMITTED;
    }
}
