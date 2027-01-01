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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.v5.V5Interop;

/**
 * The applications' Pulsar clients. By default each pod has a v4 client of its own, which opens and closes with it, and
 * all of them share one set of threads. With {@code applications.clientCount}, that many clients with threads of their
 * own are open for the whole run, v4 clients or, for scalable topics, V5 clients, and the pods take them in turn, so
 * that a restarted pod closes only its consumers.
 */
final class PodClients implements AutoCloseable {
    private static final long CLOSE_TIMEOUT_SECONDS = 10;

    private final IotScenario scenario;
    // Null when the pods share a number of clients
    private PulsarClientSharedResources sharedResources;
    private final List<PulsarClient> sharedClients = new ArrayList<>();
    // Null without scalable topics
    private ScalableClients scalableClients;
    // The clients that went down as in a crash, which can't be closed anymore
    private final Set<Integer> crashed = ConcurrentHashMap.newKeySet();

    private PodClients(IotScenario scenario) {
        this.scenario = scenario;
    }

    static PodClients open(IotScenario scenario) throws Exception {
        PodClients opened = new PodClients(scenario);
        IotScenario.Client settings = scenario.applications().client();
        Integer clientCount = scenario.applications().clientCount();
        if (clientCount == null) {
            opened.sharedResources = SharedClientResources.create(settings.ioThreads(), settings.listenerThreads());
        } else if (scenario.scalable()) {
            IotScenario.AcknowledgmentBatch batch = scenario.applications().acknowledgmentBatch();
            opened.scalableClients = ScalableClients.open(scenario, clientCount, settings.ioThreads(),
                    settings.listenerThreads(), settings.memoryLimitMb(), batch != null && batch.transactionClient()
                            ? Duration.ofSeconds(batch.timeoutSeconds()) : null);
        } else {
            try {
                for (int i = 0; i < clientCount; i++) {
                    opened.sharedClients.add(SharedClientResources.clientBuilder(scenario, settings.ioThreads(),
                            settings.listenerThreads(), settings.memoryLimitMb()).build());
                }
            } catch (Exception e) {
                new Cleanup(e).close(opened).finish();
                throw e;
            }
        }
        return opened;
    }

    /** The v4 client of a pod: a new one, or the one that it shares. */
    PodClient client(int applicationIndex, int podIndex) throws PulsarClientException {
        if (sharedResources != null) {
            return new PodClient(SharedClientResources.clientBuilder(scenario, sharedResources).build(), true);
        }
        return new PodClient(sharedClients.get(podNumber(applicationIndex, podIndex) % sharedClients.size()), false);
    }

    /** The clients of the scalable topics. */
    org.apache.pulsar.client.api.v5.PulsarClient scalableClient(int applicationIndex, int podIndex) {
        return scalableClients.client(podNumber(applicationIndex, podIndex));
    }

    /**
     * Takes the pod's client down as a crash of its process does: its connections close, and the broker isn't told that
     * the consumers do. The pod has to have the client alone.
     */
    void crash(int applicationIndex, int podIndex) throws PulsarClientException {
        int number = podNumber(applicationIndex, podIndex);
        crashed.add(number);
        // Unlike close(), shutdown() doesn't close the consumers at the broker first
        if (scenario.scalable()) {
            scalableClients.client(number).shutdown();
        } else {
            sharedClients.get(number).shutdown();
        }
    }

    /** Returns the connections of the pod's client, and fails when it has none that it could lose. */
    List<ClientCnx> requireConnected(int applicationIndex, int podIndex) {
        List<ClientCnx> connections = connections(applicationIndex, podIndex);
        if (connections.isEmpty()) {
            throw new IllegalStateException("Pod " + podIndex + " of application " + applicationIndex
                    + " has no connection to lose");
        }
        return connections;
    }

    /**
     * Closes the connections of the pod's client, which it doesn't expect, so that it connects again by itself. Returns
     * when they are closed.
     */
    void disconnect(int applicationIndex, int podIndex) throws Exception {
        List<Future<Void>> closing = new ArrayList<>();
        requireConnected(applicationIndex, podIndex).forEach(connection -> closing.add(connection.ctx().close()));
        for (Future<Void> closed : closing) {
            closed.get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    // The established ones
    private List<ClientCnx> connections(int applicationIndex, int podIndex) {
        int number = podNumber(applicationIndex, podIndex);
        PulsarClientImpl client = scenario.scalable()
                ? V5Interop.v4Client(scalableClients.client(number)).orElseThrow()
                : (PulsarClientImpl) sharedClients.get(number);
        return client.getCnxPool().getConnections().stream()
                .filter(connection -> connection.isDone() && !connection.isCompletedExceptionally())
                .map(CompletableFuture::join).filter(connection -> connection.ctx().channel().isActive()).toList();
    }

    // Counted over the applications, so that consecutive pods have different clients
    private int podNumber(int applicationIndex, int podIndex) {
        return applicationIndex * scenario.podsPerApplication() + podIndex;
    }

    @Override
    public void close() throws Exception {
        Cleanup cleanup = new Cleanup();
        for (int number = 0; number < sharedClients.size(); number++) {
            if (!crashed.contains(number)) {
                cleanup.close(sharedClients.get(number));
            }
        }
        if (scalableClients != null) {
            scalableClients.exclude(crashed);
        }
        cleanup.close(scalableClients).close(sharedResources).finish();
    }

    /**
     * A pod's v4 client.
     *
     * @param owned whether the client is the pod's own, which closes with it
     */
    record PodClient(PulsarClient client, boolean owned) implements AutoCloseable {
        @Override
        public void close() throws PulsarClientException {
            if (owned) {
                client.close();
            }
        }

        CompletableFuture<Void> closeAsync() {
            return owned ? client.closeAsync() : CompletableFuture.completedFuture(null);
        }
    }
}
