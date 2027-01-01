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
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.pulsar.client.api.v5.MessageBuilder;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.v5.V5Interop;

/**
 * The gateways' V5 clients, whose producers publish to scalable topics. A producer routes a device's messages by its
 * key to one segment. It has the settings of the v4 producer: the same name, no send timeout, blocking while the
 * client's memory limit is reached, and the same batching limits, which are the default of both clients.
 *
 * <p>Each client's timer runs from the start. A client starts that thread, which wakes up every millisecond, with its
 * first timeout: a partitioned v4 producer sets one when it's created, and a V5 producer with the default send timeout
 * with its first message. Without a send timeout and without transactions, the V5 clients would have it only once a
 * producer has to connect again, and use less CPU than the v4 ones until then. A long send timeout isn't used for that,
 * since it would change the delays with which producers connect again.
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
        // In mode plain too, so that the clients are the same
        IotScenario.SendTransactions transactions = settings.transactions();
        Duration transactionTimeout = transactions != null ? Duration.ofSeconds(transactions.timeoutSeconds()) : null;
        int clientCount = scenario.gateways().clientCount();
        ScalableClients clients = ScalableClients.open(scenario, clientCount, settings.ioThreads(),
                settings.listenerThreads(), settings.memoryLimitMb(), transactionTimeout);
        try {
            for (int i = 0; i < clientCount; i++) {
                V5Interop.v4Client(clients.client(i)).orElseThrow().timer().newTimeout(timeout -> { }, 1,
                        TimeUnit.MILLISECONDS);
            }
            return new ScalableGatewayClients(scenario, clients);
        } catch (RuntimeException | Error e) {
            new Cleanup(e).close(clients).finish();
            throw e;
        }
    }

    @Override
    public CompletableFuture<GatewayProducer> createProducer(int gateway, int topic) {
        IotScenario.Producer settings = scenario.gateways().producer();
        BatchingPolicy.Builder batching = BatchingPolicy.builder().enabled(settings.batchingEnabled());
        if (settings.batchingMaxPublishDelayMillis() != null) {
            batching.maxPublishDelay(Duration.ofMillis(settings.batchingMaxPublishDelayMillis()));
        }
        PulsarClient client = clients.client(gateway);
        return client.newProducer(Schema.bytes())
                .topic(scenario.topicName(topic))
                .producerName("iot-gateway-" + gateway + "-topic-" + topic)
                .batchingPolicy(batching.build())
                .blockIfQueueFull(true)
                .sendTimeout(Duration.ZERO)
                .createAsync()
                .thenApply(producer -> new ScalableGatewayProducer(client, producer, producer.async()));
    }

    @Override
    public void close() throws Exception {
        clients.close();
    }

    record ScalableGatewayProducer(PulsarClient client, Producer<byte[]> producer,
                                           AsyncProducer<byte[]> async) implements GatewayProducer {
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
        public Transaction newTransaction() throws PulsarClientException {
            return client.newTransaction();
        }

        @Override
        public void sendAndWait(long deviceId, long sequenceId, byte[] payload, Transaction transaction)
                throws PulsarClientException {
            MessageBuilder<byte[]> message = producer.newMessage()
                    .key(TelemetryMessage.stringKey(deviceId))
                    .sequenceId(sequenceId)
                    .value(payload);
            if (transaction != null) {
                message.transaction(transaction);
            }
            message.send();
        }

        @Override
        public void close() throws Exception {
            producer.close();
        }
    }
}
