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
package org.apache.pulsar.tests.performance.tools;

import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;
import org.apache.pulsar.client.api.v5.Transaction;

/** A gateway's producer of a topic, through the client that the topic needs. */
interface GatewayProducer {
    /**
     * Sends a device's message, keyed by the device.
     *
     * @param deliverAt when the broker is to deliver the message, which is asked for once the message is built, so
     *                  that building it doesn't take from the delay; null for at once
     * @return completes when the broker has stored the message
     */
    CompletableFuture<?> send(long deviceId, long sequenceId, byte[] payload, LongSupplier deliverAt);

    /** Creates a transaction for the producer's messages. Only the producers of scalable topics have it. */
    default Transaction newTransaction() throws Exception {
        throw new UnsupportedOperationException();
    }

    /**
     * Sends a device's message with the client's blocking call, and returns when the broker has stored it. Only the
     * producers of scalable topics have it.
     *
     * @param transaction the transaction to send it in, or null
     */
    default void sendAndWait(long deviceId, long sequenceId, byte[] payload, Transaction transaction)
            throws Exception {
        throw new UnsupportedOperationException();
    }

    void close() throws Exception;
}
