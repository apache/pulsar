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
 * A transaction as observed on one physical topic partition. To interpret the result, the caller must have a
 * message ID from a successful write by this transaction to that partition.
 *
 * <p>Check {@link #tbState} first. A missing state (older broker) gives no outcome. Retry during recovery.
 * {@code NoSnapshot} means recovery finished with no transaction record. For {@code Ready}, compare the known
 * message's ledger ID with {@link #firstLedgerId}. An absent first ledger or a message ledger below it gives an
 * unknown outcome. Equality is within the retained range.
 *
 * <p>Within that range on a ready buffer, a non-null {@link #startPosition} indicates an ongoing transaction.
 * When the start position is absent, {@link #aborted} is true for an aborted transaction and false for a committed
 * transaction on this partition. Retry if a response contains both a start position and an abort indication.
 */
@Data
public class TransactionInBufferStats {

    /** First message position of an ongoing transaction. */
    public String startPosition;

    /** Whether the buffer records this transaction as aborted. */
    public boolean aborted;

    /** Transaction buffer state sampled before the start position and abort flag. */
    public String tbState;

    /** Oldest ledger ID sampled after the transaction lookup. Null for an empty ledger list. */
    public Long firstLedgerId;
}
