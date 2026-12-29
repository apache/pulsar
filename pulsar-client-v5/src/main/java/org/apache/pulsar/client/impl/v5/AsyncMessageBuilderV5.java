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

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder;
import org.apache.pulsar.common.api.EncryptionContext;

/**
 * V5 async message builder. Accumulates metadata and delegates send
 * to ScalableTopicProducer asynchronously.
 */
final class AsyncMessageBuilderV5<T> implements AsyncMessageBuilder<T> {

    private final ScalableTopicProducer<T> producer;
    private T value;
    private String key;
    private Map<String, String> properties;
    private Instant eventTime;
    private Long sequenceId;
    private Duration deliverAfter;
    private Instant deliverAt;
    private List<String> replicationClusters;
    private Transaction txn;

    AsyncMessageBuilderV5(ScalableTopicProducer<T> producer) {
        this.producer = producer;
    }

    @Override
    public CompletableFuture<MessageId> send() {
        // Return the producer's future as-is. Wrapping it in a derived stage would leave
        // flush() awaiting the upstream future while the caller holds the downstream one,
        // and dependents of a completing future fire in unspecified order — so flush()
        // could return before the caller's future is done.
        return producer.sendInternalAsync(
                key, value, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn);
    }

    /** Forward a still-encrypted DLQ entry without exposing its wire metadata on the public builder. */
    CompletableFuture<MessageId> sendEncrypted(EncryptionContext context) {
        return producer.sendInternalAsync(
                key, value, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn, context);
    }

    @Override
    public AsyncMessageBuilderV5<T> value(T value) {
        this.value = value;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> key(String key) {
        this.key = key;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> transaction(Transaction txn) {
        this.txn = txn;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> property(String name, String value) {
        if (properties == null) {
            properties = new HashMap<>();
        }
        properties.put(name, value);
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> properties(Map<String, String> properties) {
        if (this.properties == null) {
            this.properties = new HashMap<>();
        }
        this.properties.putAll(properties);
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> eventTime(Instant eventTime) {
        this.eventTime = eventTime;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> sequenceId(long sequenceId) {
        this.sequenceId = sequenceId;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> deliverAfter(Duration delay) {
        this.deliverAfter = delay;
        this.deliverAt = null;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> deliverAt(Instant timestamp) {
        this.deliverAt = timestamp;
        this.deliverAfter = null;
        return this;
    }

    @Override
    public AsyncMessageBuilderV5<T> replicationClusters(List<String> clusters) {
        this.replicationClusters = clusters;
        return this;
    }
}
