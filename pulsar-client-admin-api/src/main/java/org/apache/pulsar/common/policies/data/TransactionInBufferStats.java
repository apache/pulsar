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

import lombok.Data;

/**
 * A transaction as observed on one physical topic partition. To interpret the flags, the caller must have a
 * message ID from a successful write by this transaction to that partition.
 *
 * <p>Check {@link #tbState} first. A missing state (older broker) gives no outcome. Retry during recovery.
 * {@code NoSnapshot} means recovery finished with no transaction record. For {@code Ready}, compare the known
 * message's ledger ID with {@link #firstLedgerId}. An absent first ledger or a message ledger below it gives an
 * unknown outcome. Equality is within the retained range.
 *
 * <p>Within that range on a ready buffer, {@link #ongoing} alone means ongoing, {@link #aborted} alone means
 * aborted, and both false means committed on this partition. Retry if both are true (an abort during the query).
 */
@Data
public class TransactionInBufferStats {

    /** First message position of an ongoing transaction. */
    public String startPosition;

    /** Whether the buffer records this transaction as aborted. */
    public boolean aborted;

    /** Transaction buffer state sampled before the transaction flags. */
    public String tbState;

    /** Whether the buffer was tracking this transaction when it read the start position. */
    public boolean ongoing;

    /** Oldest ledger ID in the partition's managed ledger, sampled after the flags. Null for an empty ledger list. */
    public Long firstLedgerId;
}
