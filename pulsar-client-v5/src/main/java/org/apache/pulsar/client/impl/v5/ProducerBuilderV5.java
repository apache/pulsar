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
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.ProducerBuilder;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.ChunkingPolicy;
import org.apache.pulsar.client.api.v5.config.CompressionPolicy;
import org.apache.pulsar.client.api.v5.config.ProducerAccessMode;
import org.apache.pulsar.client.api.v5.config.ProducerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.naming.TopicName;

/**
 * V5 ProducerBuilder implementation.
 * Accumulates configuration and creates a ScalableTopicProducer when create() is called.
 */
final class ProducerBuilderV5<T> implements ProducerBuilder<T> {

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final ProducerConfigurationData conf = new ProducerConfigurationData();
    private boolean batchingPolicySet;

    ProducerBuilderV5(PulsarClientV5 client, Schema<T> v5Schema) {
        this.client = client;
        this.v5Schema = v5Schema;
        // V5 default: a send blocks the caller when the client memory limit is reached (the v4
        // default is to fail the send). See ProducerBuilder#blockIfQueueFull.
        conf.setBlockIfQueueFull(true);
        // V5 default: Murmur3_32 for the keys of a not-yet-migrated partitioned topic (the v4
        // default is JavaStringHash). See ProducerBuilder#useJavaStringHashForLegacyTopics.
        conf.setHashingScheme(HashingScheme.Murmur3_32Hash);
    }

    @Override
    public Producer<T> create() throws PulsarClientException {
        try {
            return createAsync().join();
        } catch (java.util.concurrent.CompletionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public CompletableFuture<Producer<T>> createAsync() {
        // The producer reads its configuration for each new segment. With a copy, the builder can be changed and used
        // again meanwhile.
        ProducerConfigurationData producerConf = conf.clone();
        String topicStr = producerConf.getTopicName();
        if (topicStr == null || topicStr.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new PulsarClientException.InvalidConfigurationException("Topic name is required"));
        }
        if (producerConf.isChunkingEnabled() && producerConf.isBatchingEnabled()) {
            if (batchingPolicySet) {
                return CompletableFuture.failedFuture(new PulsarClientException.InvalidConfigurationException(
                        "Batching and chunking of messages can't be enabled together"));
            }
            producerConf.setBatchingEnabled(false);
        }

        TopicName topicName = V5Utils.parseScalableTopicInput(topicStr);

        // Create DAG watch client and start the session
        DagWatchClient dagWatch = new DagWatchClient(client.v4Client(), topicName);

        return dagWatch.start()
                .thenCompose(initialLayout -> {
                    ScalableTopicProducer<T> producer = new ScalableTopicProducer<>(
                            client, v5Schema, producerConf, dagWatch, initialLayout);
                    client.registerProducer(producer);
                    // For exclusive access modes, claim every active segment up front so
                    // a collision surfaces here instead of being deferred to first send.
                    return producer.eagerAttachInitialAsync()
                            .thenApply(__ -> (Producer<T>) producer)
                            .exceptionallyCompose(ex -> producer.closeAsync().handle((__, ___) -> {
                                throw ex instanceof java.util.concurrent.CompletionException ce
                                        ? ce : new java.util.concurrent.CompletionException(ex);
                            }));
                })
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    @Override
    public ProducerBuilderV5<T> topic(String topicName) {
        conf.setTopicName(topicName);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> producerName(String producerName) {
        conf.setProducerName(producerName);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> accessMode(ProducerAccessMode accessMode) {
        // V5 enum uses SCREAMING_SNAKE_CASE; v4 uses PascalCase, so a literal valueOf(name())
        // would throw IllegalArgumentException. Map explicitly.
        conf.setAccessMode(switch (accessMode) {
            case SHARED -> org.apache.pulsar.client.api.ProducerAccessMode.Shared;
            case EXCLUSIVE -> org.apache.pulsar.client.api.ProducerAccessMode.Exclusive;
            case EXCLUSIVE_WITH_FENCING ->
                    org.apache.pulsar.client.api.ProducerAccessMode.ExclusiveWithFencing;
            case WAIT_FOR_EXCLUSIVE ->
                    org.apache.pulsar.client.api.ProducerAccessMode.WaitForExclusive;
        });
        return this;
    }

    @Override
    public ProducerBuilderV5<T> sendTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "sendTimeout must not be null");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("sendTimeout must not be negative");
        }
        conf.setSendTimeoutMs(V5Utils.toMillisKeepingPositive(timeout));
        return this;
    }

    @Override
    public ProducerBuilderV5<T> blockIfQueueFull(boolean blockIfQueueFull) {
        conf.setBlockIfQueueFull(blockIfQueueFull);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> useJavaStringHashForLegacyTopics(boolean useJavaStringHash) {
        conf.setHashingScheme(useJavaStringHash ? HashingScheme.JavaStringHash : HashingScheme.Murmur3_32Hash);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> compressionPolicy(CompressionPolicy policy) {
        conf.setCompressionType(
                org.apache.pulsar.client.api.CompressionType.valueOf(policy.type().name()));
        return this;
    }

    @Override
    public ProducerBuilderV5<T> batchingPolicy(BatchingPolicy policy) {
        long maxBytes = policy.maxSize().bytes();
        if (maxBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("BatchingPolicy.maxSize must be <= " + Integer.MAX_VALUE
                    + " bytes, got " + maxBytes + " bytes");
        }
        conf.setBatchingEnabled(policy.enabled());
        conf.setBatchingMaxPublishDelayMicros(
                policy.maxPublishDelay().toNanos() / 1000, TimeUnit.MICROSECONDS);
        conf.setBatchingMaxMessages(policy.maxMessages());
        conf.setBatchingMaxBytes((int) maxBytes);
        batchingPolicySet = true;
        return this;
    }

    @Override
    public ProducerBuilderV5<T> chunkingPolicy(ChunkingPolicy policy) {
        conf.setChunkingEnabled(policy.enabled());
        if (policy.chunkSize() > 0) {
            conf.setChunkMaxMessageSize(policy.chunkSize());
        }
        return this;
    }

    @Override
    public ProducerBuilderV5<T> encryptionPolicy(ProducerEncryptionPolicy policy) {
        conf.setCryptoKeyReader(CryptoKeyReaderAdapter.forProducer(policy.publicKeyProvider()));
        conf.setEncryptionKeys(new HashSet<>(policy.keyNames()));
        conf.setCryptoFailureAction(switch (policy.failureAction()) {
            case FAIL -> org.apache.pulsar.client.api.ProducerCryptoFailureAction.FAIL;
            case SEND_UNENCRYPTED -> org.apache.pulsar.client.api.ProducerCryptoFailureAction.SEND;
        });
        return this;
    }

    @Override
    public ProducerBuilderV5<T> initialSequenceId(long initialSequenceId) {
        conf.setInitialSequenceId(initialSequenceId);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> property(String key, String value) {
        conf.getProperties().put(key, value);
        return this;
    }

    @Override
    public ProducerBuilderV5<T> properties(Map<String, String> properties) {
        conf.getProperties().putAll(properties);
        return this;
    }

    /** @return the underlying v4 configuration data; for tests in this package only. */
    ProducerConfigurationData getConfForTesting() {
        return conf;
    }
}
