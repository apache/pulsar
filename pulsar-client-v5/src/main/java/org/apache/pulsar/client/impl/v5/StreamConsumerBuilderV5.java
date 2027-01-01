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
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;

/**
 * V5 StreamConsumerBuilder implementation.
 */
final class StreamConsumerBuilderV5<T> implements StreamConsumerBuilder<T> {

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final ConsumerConfigurationData<T> conf = new ConsumerConfigurationData<>();
    // Exactly one of {topicName, namespaceName} must be set at subscribe() time —
    // single-topic vs multi-topic mode.
    private String topicName;
    private org.apache.pulsar.common.naming.NamespaceName namespaceName;
    private Map<String, String> propertyFilters;

    StreamConsumerBuilderV5(PulsarClientV5 client, Schema<T> v5Schema) {
        this.client = client;
        this.v5Schema = v5Schema;
    }

    @Override
    public StreamConsumer<T> subscribe() throws PulsarClientException {
        try {
            return subscribeAsync().join();
        } catch (java.util.concurrent.CompletionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public CompletableFuture<StreamConsumer<T>> subscribeAsync() {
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
        // Default the consumer name to a stable random when the user didn't set one —
        // ScalableConsumerClient uses it as the registration key with the controller.
        if (conf.getConsumerName() == null || conf.getConsumerName().isEmpty()) {
            conf.setConsumerName("v5-stream-" + V5RandomIds.randomAlphanumeric(8));
        }

        // The consumer reads its configuration for each new segment. With a copy, the builder can be changed and used
        // again meanwhile. It has no topic names: the consumer of each segment sets its own.
        ConsumerConfigurationData<T> consumerConf = conf.cloneForSubscribe(new LinkedHashSet<>());

        if (namespaceSet) {
            return MultiTopicStreamConsumer.createAsync(
                            client, v5Schema, consumerConf, namespaceName, propertyFilters)
                    .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
        }

        TopicName topic = V5Utils.parseScalableTopicInput(topicName);
        ScalableConsumerClient session = new ScalableConsumerClient(
                client.v4Client(),
                topic,
                consumerConf.getSubscriptionName(),
                consumerConf.getConsumerName(),
                ScalableConsumerType.STREAM);

        return session.start()
                .thenCompose(initialAssignment -> ScalableStreamConsumer.createAsync(
                        client, v5Schema, consumerConf, session, topic.toString(), initialAssignment))
                .whenComplete((consumer, ex) -> {
                    if (ex != null) {
                        // An abandoned subscribe must not leave a controller registration
                        // behind: close() sends the clean unsubscribe once the in-flight
                        // attempt settles — covering a registration the broker completed
                        // after the client's subscribe timed out. Idempotent if the consumer
                        // path already closed the session.
                        session.close();
                    }
                })
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    @Override
    public StreamConsumerBuilderV5<T> topic(String topicName) {
        this.topicName = topicName;
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> namespace(String namespace) {
        return namespace(namespace, Map.of());
    }

    @Override
    public StreamConsumerBuilderV5<T> namespace(String namespace, Map<String, String> propertyFilters) {
        this.namespaceName = org.apache.pulsar.common.naming.NamespaceName.get(namespace);
        this.propertyFilters = propertyFilters == null ? Map.of() : Map.copyOf(propertyFilters);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> subscriptionName(String subscriptionName) {
        conf.setSubscriptionName(subscriptionName);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> subscriptionProperties(Map<String, String> properties) {
        conf.setSubscriptionProperties(properties);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> subscriptionInitialPosition(SubscriptionInitialPosition position) {
        conf.setSubscriptionInitialPosition(switch (position) {
            case LATEST -> org.apache.pulsar.client.api.SubscriptionInitialPosition.Latest;
            case EARLIEST -> org.apache.pulsar.client.api.SubscriptionInitialPosition.Earliest;
        });
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> consumerName(String consumerName) {
        conf.setConsumerName(consumerName);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> acknowledgmentGroupTime(Duration delay) {
        conf.setAcknowledgementsGroupTimeMicros(TimeUnit.MICROSECONDS.convert(delay));
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> readCompacted(boolean readCompacted) {
        conf.setReadCompacted(readCompacted);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> encryptionPolicy(ConsumerEncryptionPolicy policy) {
        conf.setCryptoKeyReader(policy.privateKeyProvider() != null
                ? CryptoKeyReaderAdapter.forConsumer(policy.privateKeyProvider())
                : null);
        conf.setCryptoFailureAction(
                org.apache.pulsar.client.api.ConsumerCryptoFailureAction.valueOf(
                        policy.failureAction().name()));
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> property(String key, String value) {
        conf.getProperties().put(key, value);
        return this;
    }

    @Override
    public StreamConsumerBuilderV5<T> properties(Map<String, String> properties) {
        conf.getProperties().putAll(properties);
        return this;
    }

    /** @return the underlying v4 configuration data; for tests in this package only. */
    ConsumerConfigurationData<T> getConfForTesting() {
        return conf;
    }
}
