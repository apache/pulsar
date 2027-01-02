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

import static com.google.common.base.Preconditions.checkArgument;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.config.ProcessingTimeoutPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MultiplierRedeliveryBackoff;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;

/**
 * V5 QueueConsumerBuilder implementation.
 */
final class QueueConsumerBuilderV5<T> implements QueueConsumerBuilder<T> {

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final ConsumerConfigurationData<T> conf = new ConsumerConfigurationData<>();
    // Exactly one of {topicName, namespaceName} must be set at subscribe() time —
    // single-topic vs multi-topic mode.
    private String topicName;
    private NamespaceName namespaceName;
    private Map<String, String> propertyFilters;
    /**
     * V5-layer DLQ policy. Held here rather than translated into {@code conf} so the
     * V5 {@link ScalableQueueConsumer} can own a single DLQ producer (instead of v4's
     * one-per-segment design, which would also reject {@code topic://} scalable DLQ
     * targets).
     */
    private DeadLetterPolicy dlqPolicy;

    QueueConsumerBuilderV5(PulsarClientV5 client, Schema<T> v5Schema) {
        this.client = client;
        this.v5Schema = v5Schema;
    }

    @Override
    public QueueConsumer<T> subscribe() throws PulsarClientException {
        try {
            return subscribeAsync().join();
        } catch (java.util.concurrent.CompletionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public CompletableFuture<QueueConsumer<T>> subscribeAsync() {
        boolean topicSet = topicName != null && !topicName.isEmpty();
        boolean namespaceSet = namespaceName != null;
        if (topicSet == namespaceSet) {
            return CompletableFuture.failedFuture(
                    new PulsarClientException.InvalidConfigurationException(
                            "Exactly one of .topic(name) or .namespace(...) must be set"));
        }
        if (conf.getSubscriptionName() == null || conf.getSubscriptionName().isEmpty()) {
            return CompletableFuture.failedFuture(
                    new PulsarClientException.InvalidConfigurationException("Subscription name is required"));
        }

        // The consumer reads its configuration for each new segment. With a copy, the builder can be changed and used
        // again meanwhile. It has no topic names: the consumer of each segment sets its own.
        ConsumerConfigurationData<T> consumerConf = conf.cloneForSubscribe(new LinkedHashSet<>());
        DeadLetterPolicy dlqPolicy = this.dlqPolicy;
        // An explicit dead-letter topic that cannot be produced to (unparseable name or
        // non-persistent domain) must fail here: otherwise the DLQ producer creation throws
        // inside the per-message receive loop, the message is never acked, and the same
        // message fails again forever with only a warning log.
        TopicName deadLetterTopic = null;
        if (dlqPolicy != null && dlqPolicy.deadLetterTopic() != null
                && !dlqPolicy.deadLetterTopic().isEmpty()) {
            try {
                deadLetterTopic = V5Utils.parseScalableTopicInput(dlqPolicy.deadLetterTopic());
            } catch (IllegalArgumentException | UnsupportedOperationException e) {
                return CompletableFuture.failedFuture(
                        new PulsarClientException.InvalidConfigurationException(
                                "deadLetterPolicy deadLetterTopic is not a usable topic name: "
                                        + dlqPolicy.deadLetterTopic() + " (" + e.getMessage() + ")"));
            }
        }

        if (namespaceSet) {
            // A namespace consumer watches every scalable topic in the namespace, including
            // the dead-letter topics it writes to: with no explicit deadLetterTopic the DLQ
            // defaults to <topic>-DLQ in this same namespace, so the consumer would attach
            // to its own DLQ and redeliver dead-lettered messages to the application (and
            // forward them on to <topic>-DLQ-DLQ). Fail fast until the multi-topic consumer
            // can exclude its own dead-letter topics; an explicit DLQ in another namespace
            // is fine.
            if (dlqPolicy != null && isDeadLetterTopicInWatchedNamespace(deadLetterTopic)) {
                return CompletableFuture.failedFuture(
                        new PulsarClientException.InvalidConfigurationException(
                                "deadLetterPolicy on a namespace queue consumer requires an explicit "
                                        + "deadLetterTopic outside the watched namespace "
                                        + namespaceName
                                        + "; otherwise the consumer would consume its own "
                                        + "dead-letter topics"));
            }
            return MultiTopicQueueConsumer.createAsync(
                            client, v5Schema, consumerConf, namespaceName, propertyFilters, dlqPolicy)
                    .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
        }
        TopicName topic = V5Utils.parseScalableTopicInput(topicName);
        DagWatchClient dagWatch = new DagWatchClient(client.v4Client(), topic);
        return dagWatch.start()
                .thenCompose(initialLayout -> ScalableQueueConsumer.createAsync(
                        client, v5Schema, consumerConf, dagWatch, initialLayout, dlqPolicy))
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    private boolean isDeadLetterTopicInWatchedNamespace(TopicName deadLetterTopic) {
        if (deadLetterTopic == null) {
            // Unset/empty defaults to <topic>-DLQ in the watched namespace. An explicit
            // name has already been parsed and validated in subscribeAsync().
            return true;
        }
        return deadLetterTopic.getNamespaceObject().equals(namespaceName);
    }

    @Override
    public QueueConsumerBuilderV5<T> topic(String topicName) {
        this.topicName = topicName;
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> namespace(String namespace) {
        return namespace(namespace, Map.of());
    }

    @Override
    public QueueConsumerBuilderV5<T> namespace(String namespace, Map<String, String> propertyFilters) {
        this.namespaceName = NamespaceName.get(namespace);
        this.propertyFilters = propertyFilters == null ? Map.of() : Map.copyOf(propertyFilters);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> subscriptionName(String subscriptionName) {
        conf.setSubscriptionName(subscriptionName);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> subscriptionProperties(Map<String, String> properties) {
        conf.setSubscriptionProperties(properties);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> subscriptionInitialPosition(SubscriptionInitialPosition position) {
        conf.setSubscriptionInitialPosition(switch (position) {
            case LATEST -> org.apache.pulsar.client.api.SubscriptionInitialPosition.Latest;
            case EARLIEST -> org.apache.pulsar.client.api.SubscriptionInitialPosition.Earliest;
        });
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> consumerName(String consumerName) {
        conf.setConsumerName(consumerName);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> receiverQueueSize(int receiverQueueSize) {
        conf.setReceiverQueueSize(receiverQueueSize);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> priorityLevel(int priorityLevel) {
        conf.setPriorityLevel(priorityLevel);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> processingTimeout(ProcessingTimeoutPolicy policy) {
        conf.setAckTimeoutMillis(V5Utils.toMillisKeepingPositive(policy.timeout()));
        BackoffPolicy backoff = policy.redeliveryBackoff();
        if (backoff != null) {
            conf.setAckTimeoutRedeliveryBackoff(toRedeliveryBackoff(backoff));
        } else {
            conf.setAckTimeoutRedeliveryBackoff(null);
        }
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> acknowledgmentGroupTime(Duration delay) {
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.MICROSECONDS.convert(delay));
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> maxAcknowledgmentGroupSize(int size) {
        conf.setMaxAcknowledgmentGroupSize(size);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> negativeAckRedeliveryBackoff(BackoffPolicy backoff) {
        conf.setNegativeAckRedeliveryBackoff(toRedeliveryBackoff(backoff));
        return this;
    }

    /**
     * Convert a V5 backoff policy to the v4 redelivery backoff. {@link MultiplierRedeliveryBackoff} only
     * accepts a multiplier above 1, so a fixed policy is converted to a constant delay instead.
     */
    private static RedeliveryBackoff toRedeliveryBackoff(BackoffPolicy backoff) {
        long initialDelayMs = V5Utils.toMillisKeepingPositive(backoff.initialInterval());
        long maxDelayMs = V5Utils.toMillisKeepingPositive(backoff.maxInterval());
        if (backoff.multiplier() == 1.0) {
            checkArgument(initialDelayMs >= 0, "initialInterval must be >= 0");
            checkArgument(maxDelayMs >= initialDelayMs, "maxInterval must be >= initialInterval");
            return redeliveryCount -> initialDelayMs;
        }
        return MultiplierRedeliveryBackoff.builder()
                .minDelayMs(initialDelayMs)
                .maxDelayMs(maxDelayMs)
                .multiplier(backoff.multiplier())
                .build();
    }

    @Override
    public QueueConsumerBuilderV5<T> deadLetterPolicy(DeadLetterPolicy policy) {
        // Don't translate into conf — V5 owns DLQ at the consumer layer (see field
        // javadoc). The v4 per-segment DLQ would (a) duplicate producers, and
        // (b) reject scalable DLQ topics.
        this.dlqPolicy = policy;
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> encryptionPolicy(ConsumerEncryptionPolicy policy) {
        if (policy.privateKeyProvider() != null) {
            conf.setCryptoKeyReader(CryptoKeyReaderAdapter.forConsumer(policy.privateKeyProvider()));
        }
        conf.setCryptoFailureAction(
                org.apache.pulsar.client.api.ConsumerCryptoFailureAction.valueOf(
                        policy.failureAction().name()));
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> property(String key, String value) {
        conf.getProperties().put(key, value);
        return this;
    }

    @Override
    public QueueConsumerBuilderV5<T> properties(Map<String, String> properties) {
        conf.getProperties().putAll(properties);
        return this;
    }

    /** @return the underlying v4 configuration data; for tests in this package only. */
    ConsumerConfigurationData<T> getConfForTesting() {
        return conf;
    }
}
