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
package org.apache.pulsar.client.api.v5;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Common message metadata that can be set on any outgoing message.
 *
 * <p>This is the shared base for {@link MessageBuilder} (sync) and
 * {@link org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder AsyncMessageBuilder} (async).
 * The self-referential type parameter {@code BuilderT} enables fluent chaining
 * on both subtypes.
 *
 * @param <T>    the type of the message value
 * @param <BuilderT> the concrete builder type (for fluent returns)
 */
public interface MessageMetadata<T, BuilderT extends MessageMetadata<T, BuilderT>> {

    /**
     * Set the message value.
     *
     * @param value the message payload to be serialized using the producer's schema
     * @return this builder instance for chaining
     */
    BuilderT value(T value);

    /**
     * Set the message key. Messages with the same key are guaranteed to be delivered
     * in order to stream consumers. Queue consumers may use the key for routing.
     *
     * @param key the message key used for ordering and routing
     * @return this builder instance for chaining
     */
    BuilderT key(String key);

    /**
     * Associate this message with a transaction.
     *
     * @param txn the transaction to associate with this message
     * @return this builder instance for chaining
     */
    BuilderT transaction(Transaction txn);

    /**
     * Add a single property to the message.
     *
     * @param name the property key
     * @param value the property value
     * @return this builder instance for chaining
     */
    BuilderT property(String name, String value);

    /**
     * Add multiple properties to the message.
     *
     * @param properties a map of property key-value pairs to attach to the message
     * @return this builder instance for chaining
     */
    BuilderT properties(Map<String, String> properties);

    /**
     * Set the event time of the message.
     *
     * @param eventTime the application-defined event time for the message
     * @return this builder instance for chaining
     */
    BuilderT eventTime(Instant eventTime);

    /**
     * Set the sequence ID for producer deduplication.
     *
     * <p>Each new message needs a higher ID than all messages sent before it by the same producer, whatever
     * their keys. With deduplication enabled, a message is taken for a duplicate if its segment has already
     * stored a higher ID from this producer: it is dropped although its send succeeds. Calls that overlap in
     * time have no defined order, so threads that share a producer have to assign the IDs and call send one
     * at a time.
     *
     * <p>When a send fails, pending sends of other messages can fail with it, with the same exception, which
     * then says nothing about those messages. But a message with a higher ID can also have been stored, or
     * still be stored. A failed message that is then sent again with its ID can be dropped, although its send
     * succeeds, even if all failed messages are sent again in the order of their IDs. An application that
     * must not lose a message has to wait for the result of each send before the next one, or send the failed
     * messages again with a producer that has a new name, and accept that messages can be stored twice.
     * Cancelling the future of a send doesn't stop the message from being sent. Its result is then unknown, so
     * sending the message again has the same risk as after a failure.
     *
     * <p>On a scalable topic, a message without a key goes to the segment that the hash of its ID selects. So
     * messages with the same ID all go to one segment while the segments stay the same.
     *
     * <p>While segments are split or merged, a message can wait until earlier ones to other segments are done.
     * So code that runs when a send has succeeded or failed must not wait for another send: that can last until
     * a send times out, or forever without a send timeout.
     *
     * <p>Either set the ID of every message of a producer or of none. The IDs that are assigned
     * automatically do not take the ones set here into account.
     *
     * <p>Deduplication applies within a segment of a scalable topic. A message that is sent again with the
     * same ID after the topic's segments were split or merged, or after the producer was restarted, can be
     * stored a second time.
     *
     * @param sequenceId the sequence ID to assign to the message for deduplication purposes
     * @return this builder instance for chaining
     */
    BuilderT sequenceId(long sequenceId);

    /**
     * Request delayed delivery: the message becomes visible to consumers after the given delay.
     *
     * @param delay the duration to wait before the message becomes visible to consumers
     * @return this builder instance for chaining
     */
    BuilderT deliverAfter(Duration delay);

    /**
     * Request delayed delivery: the message becomes visible to consumers at the given time.
     *
     * @param timestamp the absolute time at which the message becomes visible to consumers
     * @return this builder instance for chaining
     */
    BuilderT deliverAt(Instant timestamp);

    /**
     * Restrict geo-replication to the specified clusters only.
     *
     * @param clusters the list of cluster names to which this message should be replicated
     * @return this builder instance for chaining
     */
    BuilderT replicationClusters(List<String> clusters);
}
