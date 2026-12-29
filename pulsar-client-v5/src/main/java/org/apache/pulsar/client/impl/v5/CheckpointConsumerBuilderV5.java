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

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.v5.Checkpoint;
import org.apache.pulsar.client.api.v5.CheckpointConsumer;
import org.apache.pulsar.client.api.v5.CheckpointConsumerBuilder;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;

/**
 * V5 CheckpointConsumerBuilder implementation.
 */
final class CheckpointConsumerBuilderV5<T> implements CheckpointConsumerBuilder<T> {

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private String topicName;
    private Checkpoint startPosition = CheckpointV5.LATEST;
    private String consumerName;
    private String consumerGroup;
    private ConsumerEncryptionPolicy encryptionPolicy;
    private final Map<String, String> properties = new TreeMap<>();

    CheckpointConsumerBuilderV5(PulsarClientV5 client, Schema<T> v5Schema) {
        this.client = client;
        this.v5Schema = v5Schema;
    }

    @Override
    public CheckpointConsumer<T> create() throws PulsarClientException {
        try {
            return createAsync().join();
        } catch (java.util.concurrent.CompletionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public CompletableFuture<CheckpointConsumer<T>> createAsync() {
        if (topicName == null || topicName.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new PulsarClientException.InvalidConfigurationException("Topic name is required"));
        }

        TopicName topic = V5Utils.parseScalableTopicInput(topicName);
        // Snapshot now: the builder may be reused or changed while the consumer is being created.
        Checkpoint startPosition = this.startPosition;
        String consumerName = this.consumerName;
        String consumerGroup = this.consumerGroup;
        ConsumerEncryptionPolicy encryptionPolicy = this.encryptionPolicy;
        Map<String, String> readerProperties = new TreeMap<>(properties);

        if (consumerGroup != null && !consumerGroup.isEmpty()) {
            // Managed: register with the broker's subscription coordinator under the
            // configured group. Each consumer in the group ends up with a disjoint set
            // of segments.
            String name = consumerName != null && !consumerName.isEmpty()
                    ? consumerName
                    : "v5-checkpoint-" + V5RandomIds.randomAlphanumeric(8);
            // Fetch the layout before registering: a segment that a split or merge creates after this
            // point holds only messages published after the consumer started, so it is read from its
            // first message however late the member attaches it.
            return ScalableCheckpointConsumer.resolveStartPositionAsync(client, topic, startPosition)
                    .thenCompose(resolvedStart -> {
                        ScalableConsumerClient session = new ScalableConsumerClient(
                                client.v4Client(), topic, consumerGroup, name,
                                ScalableConsumerType.CHECKPOINT);
                        return session.start()
                                .thenCompose(initialAssignment -> ScalableCheckpointConsumer.createManagedAsync(
                                        client, v5Schema, topic.toString(), session, initialAssignment,
                                        resolvedStart, name, encryptionPolicy, readerProperties))
                                .whenComplete((consumer, ex) -> {
                                    if (ex != null) {
                                        // See StreamConsumerBuilderV5: a failed subscribe must still send
                                        // its clean unsubscribe once the in-flight attempt settles.
                                        session.close();
                                    }
                                });
                    })
                    .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
        }

        // Unmanaged: read every active segment, no broker-side state.
        DagWatchClient dagWatch = new DagWatchClient(client.v4Client(), topic);
        return dagWatch.start()
                .thenCompose(initialLayout -> ScalableCheckpointConsumer.createUnmanagedAsync(
                        client, v5Schema, dagWatch, initialLayout, startPosition, consumerName,
                        encryptionPolicy, readerProperties))
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    @Override
    public CheckpointConsumerBuilderV5<T> topic(String topicName) {
        this.topicName = topicName;
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> startPosition(Checkpoint checkpoint) {
        this.startPosition = checkpoint;
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> consumerName(String name) {
        this.consumerName = name;
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> consumerGroup(String group) {
        this.consumerGroup = group;
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> encryptionPolicy(ConsumerEncryptionPolicy policy) {
        this.encryptionPolicy = policy;
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> property(String key, String value) {
        this.properties.put(key, value);
        return this;
    }

    @Override
    public CheckpointConsumerBuilderV5<T> properties(Map<String, String> properties) {
        this.properties.putAll(properties);
        return this;
    }
}
