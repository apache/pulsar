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
package org.apache.pulsar.client.impl.v5;

import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.v5.Message;

/**
 * Where the receive loops of a stream consumer deposit their messages. Unlike {@link MessageSink}, it separates the
 * enqueueing from its consequences: a stream consumer publishes a message's position, snapshots the position vector
 * and enqueues the message under a lock, so that the vector covers only messages enqueued before, while the futures
 * that an enqueued message completes must be completed outside that lock.
 */
interface StreamMessageSink<T> {

    /**
     * Enqueue the message, without completing or scheduling any future. Called with the consumer's delivery lock
     * held, so it must not block or run application code.
     *
     * @return whether the message was enqueued; {@code false} once the sink is closed
     */
    boolean enqueueToBuffer(Message<T> message);

    /**
     * Wake asynchronous receivers after a message was enqueued. Called without the consumer's delivery lock.
     *
     * @return the backpressure signal: completes when the sink is ready for the calling loop's next message
     */
    CompletableFuture<Void> afterEnqueue();
}
