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

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;

/**
 * The gateways' V5 clients, whose producers publish to scalable topics. A producer routes a device's messages by its
 * key to one segment. It has the settings of the v4 producer: the same name, no send timeout, blocking while the
 * client's memory limit is reached, and the same batching limits, which are the default of both clients.
 */
final class ScalableGatewayClients implements GatewayClients {
    private final IotScenario scenario;
    private final ScalableClients clients;

    private ScalableGatewayClients(IotScenario scenario, ScalableClients clients) {
        this.scenario = scenario;
        this.clients = clients;
    }

    static ScalableGatewayClients open(IotScenario scenario) throws Exception {
        IotScenario.Producer settings = scenario.gateways().producer();
        return new ScalableGatewayClients(scenario, ScalableClients.open(scenario, scenario.gateways().clientCount(),
                settings.ioThreads(), settings.listenerThreads(), settings.memoryLimitMb(), null));
    }

    @Override
    public CompletableFuture<GatewayProducer> createProducer(int gateway, int topic) {
        IotScenario.Producer settings = scenario.gateways().producer();
        BatchingPolicy.Builder batching = BatchingPolicy.builder().enabled(settings.batchingEnabled());
        if (settings.batchingMaxPublishDelayMillis() != null) {
            batching.maxPublishDelay(Duration.ofMillis(settings.batchingMaxPublishDelayMillis()));
        }
        return clients.client(gateway).newProducer(Schema.bytes())
                .topic(scenario.topicName(topic))
                .producerName("iot-gateway-" + gateway + "-topic-" + topic)
                .batchingPolicy(batching.build())
                .blockIfQueueFull(true)
                .sendTimeout(Duration.ZERO)
                .createAsync()
                .thenApply(producer -> new ScalableGatewayProducer(producer, producer.async()));
    }

    @Override
    public void close() throws Exception {
        clients.close();
    }

    private record ScalableGatewayProducer(Producer<byte[]> producer, AsyncProducer<byte[]> async)
            implements GatewayProducer {
        @Override
        public CompletableFuture<?> send(long deviceId, long sequenceId, byte[] payload, LongSupplier deliverAt) {
            // The scenario rejects scheduled delivery with scalable topics, so deliverAt is always null
            return async.newMessage()
                    .key(TelemetryMessage.stringKey(deviceId))
                    .sequenceId(sequenceId)
                    .value(payload)
                    .send();
        }

        @Override
        public void close() throws Exception {
            producer.close();
        }
    }
}
