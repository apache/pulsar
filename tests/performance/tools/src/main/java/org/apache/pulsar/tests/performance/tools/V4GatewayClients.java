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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;

/**
 * The gateways' v4 clients: a client per gateway, which all share one set of threads, or with
 * {@code gateways.clientCount} that many clients with threads of their own, which the gateways take in turn.
 */
final class V4GatewayClients implements GatewayClients {
    private final IotScenario scenario;
    private final List<PulsarClient> clients = new ArrayList<>();
    // Null when each client has its own threads
    private final PulsarClientSharedResources sharedResources;

    private V4GatewayClients(IotScenario scenario) {
        this.scenario = scenario;
        IotScenario.Producer settings = scenario.gateways().producer();
        sharedResources = scenario.gateways().clientCount() != null ? null
                : SharedClientResources.create(settings.ioThreads(), settings.listenerThreads());
    }

    static V4GatewayClients open(IotScenario scenario) throws Exception {
        V4GatewayClients opened = new V4GatewayClients(scenario);
        IotScenario.Producer settings = scenario.gateways().producer();
        Integer clientCount = scenario.gateways().clientCount();
        try {
            for (int i = 0; i < (clientCount != null ? clientCount : scenario.gatewayCount()); i++) {
                opened.clients.add((clientCount != null
                        ? SharedClientResources.clientBuilder(scenario, settings.ioThreads(),
                                settings.listenerThreads(), settings.memoryLimitMb())
                        : SharedClientResources.clientBuilder(scenario, opened.sharedResources)).build());
            }
            return opened;
        } catch (Exception e) {
            new Cleanup(e).close(opened).finish();
            throw e;
        }
    }

    @Override
    public CompletableFuture<GatewayProducer> createProducer(int gateway, int topic) {
        boolean stringKeys = scenario.stringKeys();
        return producerBuilder(gateway, topic).createAsync()
                .thenApply(producer -> new V4GatewayProducer(producer, stringKeys));
    }

    private ProducerBuilder<byte[]> producerBuilder(int gateway, int topic) {
        ProducerBuilder<byte[]> builder = clients.get(gateway % clients.size()).newProducer()
                .topic(scenario.topicName(topic))
                .producerName("iot-gateway-" + gateway + "-topic-" + topic)
                // Key_Shared delivers a batch to one consumer, so a batch keeps to one key, its device. With the
                // other subscription types, a batch may mix devices.
                .batcherBuilder(scenario.subscriptionType() == SubscriptionType.Key_Shared
                        ? BatcherBuilder.KEY_BASED : BatcherBuilder.DEFAULT)
                .enableBatching(scenario.gateways().producer().batchingEnabled())
                .blockIfQueueFull(true)
                .sendTimeout(0, TimeUnit.SECONDS);
        Integer batchingMaxPublishDelayMillis = scenario.gateways().producer().batchingMaxPublishDelayMillis();
        if (batchingMaxPublishDelayMillis != null) {
            builder.batchingMaxPublishDelay(batchingMaxPublishDelayMillis, TimeUnit.MILLISECONDS);
        }
        if (IotScenario.Producer.SEGMENT_RANGES.equals(scenario.gateways().producer().keyRouting())) {
            // The router hashes the keys; the scheme is for the client's own routing, which it replaces
            builder.hashingScheme(HashingScheme.Murmur3_32Hash)
                    .messageRoutingMode(MessageRoutingMode.CustomPartition)
                    .messageRouter(new SegmentRangeRouter());
        }
        Integer chunkMaxMessageSizeBytes = scenario.gateways().producer().chunkMaxMessageSizeBytes();
        if (chunkMaxMessageSizeBytes != null) {
            builder.enableChunking(true).chunkMaxMessageSize(chunkMaxMessageSizeBytes);
        }
        return builder;
    }

    @Override
    public void close() throws Exception {
        Cleanup cleanup = new Cleanup();
        clients.forEach(cleanup::close);
        cleanup.close(sharedResources).finish();
    }

    private record V4GatewayProducer(Producer<byte[]> producer, boolean stringKeys) implements GatewayProducer {
        @Override
        public CompletableFuture<?> send(long deviceId, long sequenceId, byte[] payload, LongSupplier deliverAt) {
            TypedMessageBuilder<byte[]> message = TelemetryMessage.key(producer.newMessage(), deviceId, stringKeys)
                    .sequenceId(sequenceId)
                    .value(payload);
            if (deliverAt != null) {
                long deliverAtEpochMs = deliverAt.getAsLong();
                message.deliverAt(deliverAtEpochMs)
                        .property(IotScenario.ScheduledDelivery.DELIVER_AT_PROPERTY,
                                Long.toString(deliverAtEpochMs));
            }
            return message.sendAsync();
        }

        @Override
        public void close() throws Exception {
            producer.close();
        }
    }
}
