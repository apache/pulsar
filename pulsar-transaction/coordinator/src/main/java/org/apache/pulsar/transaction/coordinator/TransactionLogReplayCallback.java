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
package org.apache.pulsar.transaction.coordinator;

import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.transaction.coordinator.proto.TransactionMetadataEntry;

/**
 * The callback of transaction log replay the transaction operate.
 */
public interface TransactionLogReplayCallback {

    /**
     * Transaction log replay complete callback for transaction metadata store.
     */
    void replayComplete();

    /**
     * Transaction log replay failed callback. The replay has stopped before the end of the log, and neither
     * {@link #replayComplete()} nor {@link #handleMetadataEntry} is called anymore.
     *
     * @param exception the failure that stopped the replay
     */
    default void replayFailed(Throwable exception) {
    }

    /**
     * Handle metadata entry.
     *
     * @param position the transaction operation position
     * @param transactionMetadataEntry the metadata entry of transaction
     */
    void handleMetadataEntry(Position position, TransactionMetadataEntry transactionMetadataEntry);
}