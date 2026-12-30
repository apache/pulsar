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

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientBuilder;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.auth.AuthenticationFactory;
import org.apache.pulsar.client.api.v5.config.ConnectionPolicy;
import org.apache.pulsar.client.api.v5.config.MemorySize;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.tls.TlsPolicy;

/**
 * V5 clients, which scalable topics need. Each has event loop and callback threads of its own, unlike the v4 clients,
 * which can share theirs, so the gateways or the pods share a number of clients that the scenario sets, and take them
 * in turn.
 */
final class ScalableClients implements AutoCloseable {
    private final List<PulsarClient> clients = new ArrayList<>();
    private Set<Integer> excluded = Set.of();

    /**
     * Opens the clients.
     *
     * @param transactionTimeout when the broker aborts a transaction that is still open; null for clients without
     *                           transactions
     */
    static ScalableClients open(IotScenario scenario, int count, int ioThreads, int callbackThreads,
                                Integer memoryLimitMb, Duration transactionTimeout) throws Exception {
        ScalableClients opened = new ScalableClients();
        try {
            for (int i = 0; i < count; i++) {
                opened.clients.add(builder(scenario, ioThreads, callbackThreads, memoryLimitMb, transactionTimeout)
                        .build());
            }
            return opened;
        } catch (PulsarClientException | RuntimeException e) {
            new Cleanup(e).close(opened).finish();
            throw e;
        }
    }

    private static PulsarClientBuilder builder(IotScenario scenario, int ioThreads, int callbackThreads,
                                               Integer memoryLimitMb, Duration transactionTimeout) {
        PulsarClientBuilder builder = PulsarClient.builder()
                .serviceUrl(scenario.serviceUrl())
                .connectionPolicy(ConnectionPolicy.builder().ioThreads(ioThreads).callbackThreads(callbackThreads)
                        .build());
        if (memoryLimitMb != null) {
            builder.memoryLimit(MemorySize.ofMegabytes(memoryLimitMb));
        }
        if (transactionTimeout != null) {
            builder.transactionPolicy(TransactionPolicy.builder().timeout(transactionTimeout).build());
        }
        if (scenario.tlsTrustCertsFilePath() != null) {
            builder.tlsPolicy(TlsPolicy.builder().trustCertsFilePath(scenario.tlsTrustCertsFilePath()).build());
        }
        if (scenario.authTokenFilePath() != null) {
            Path tokenFile = Path.of(scenario.authTokenFilePath());
            builder.authentication(AuthenticationFactory.token(() -> SharedClientResources.readToken(tokenFile)));
        }
        return builder;
    }

    /** The client of the gateway or pod with the index. */
    PulsarClient client(int index) {
        return clients.get(index % clients.size());
    }

    /** Leaves out the clients with these indexes when the others close, since they have shut down already. */
    void exclude(Set<Integer> indexes) {
        excluded = Set.copyOf(indexes);
    }

    @Override
    public void close() throws Exception {
        Cleanup cleanup = new Cleanup();
        for (int index = 0; index < clients.size(); index++) {
            if (!excluded.contains(index)) {
                cleanup.close(clients.get(index));
            }
        }
        cleanup.finish();
    }
}
