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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.SizeUnit;

final class SharedClientResources {
    /**
     * The resources that a workload's clients share, sized by its I/O and listener threads.
     *
     * <p>The clients' memory isn't limited: a shared memory limit controller without a configured limit has none. The
     * gateways' maxOutstanding bounds the messages that they have in flight, and each producer keeps the client's
     * default limits of pending messages. A consumer uses the memory limit only when it auto-scales its receiver queue,
     * which the applications' pods don't.
     */
    static PulsarClientSharedResources create(int ioThreads, int listenerThreads) {
        return PulsarClientSharedResources.builder()
                .configureEventLoop(config -> config.numberOfThreads(ioThreads))
                .configureThreadPool(PulsarClientSharedResources.SharedResource.ListenerExecutor,
                        config -> config.numberOfThreads(listenerThreads))
                .configureThreadPool(PulsarClientSharedResources.SharedResource.InternalExecutor,
                        config -> config.numberOfThreads(ioThreads))
                .configureThreadPool(PulsarClientSharedResources.SharedResource.ScheduledExecutor,
                        config -> config.numberOfThreads(Math.min(2, ioThreads)))
                .configureThreadPool(PulsarClientSharedResources.SharedResource.LookupExecutor,
                        config -> config.numberOfThreads(Math.min(2, ioThreads)))
                .build();
    }

    /**
     * A builder of a client of the scenario's cluster that uses the shared resources, trusts the scenario's CA
     * certificate when it has one, and authenticates with its token when it has one.
     */
    static ClientBuilder clientBuilder(IotScenario scenario, PulsarClientSharedResources sharedResources) {
        return clientBuilder(scenario).sharedResources(sharedResources);
    }

    /**
     * A builder of a client with threads and a memory limit of its own, which several gateways or pods share. It is
     * configured as {@link ScalableClients} configures the V5 client, so that a scenario compares the two clients under
     * equal conditions: neither logs its stats, which the V5 client doesn't by default.
     */
    // The setting for no stats, which is deprecated for the client's metrics
    @SuppressWarnings("deprecation")
    static ClientBuilder clientBuilder(IotScenario scenario, int ioThreads, int listenerThreads,
                                       Integer memoryLimitMb) {
        ClientBuilder builder = clientBuilder(scenario)
                .ioThreads(ioThreads)
                .listenerThreads(listenerThreads)
                .statsInterval(0, TimeUnit.SECONDS);
        if (memoryLimitMb != null) {
            builder.memoryLimit(memoryLimitMb, SizeUnit.MEGA_BYTES);
        }
        return builder;
    }

    private static ClientBuilder clientBuilder(IotScenario scenario) {
        ClientBuilder builder = PulsarClient.builder()
                .serviceUrl(scenario.serviceUrl());
        if (scenario.tlsTrustCertsFilePath() != null) {
            builder.tlsTrustCertsFilePath(scenario.tlsTrustCertsFilePath());
        }
        if (scenario.authTokenFilePath() != null) {
            // Reads the token from the file whenever the client authenticates, as a client configured with a token
            // file does
            Path tokenFile = Path.of(scenario.authTokenFilePath());
            builder.authentication(AuthenticationFactory.token(() -> readToken(tokenFile)));
        }
        return builder;
    }

    static String readToken(Path tokenFile) {
        try {
            return Files.readString(tokenFile).trim();
        } catch (IOException e) {
            throw new UncheckedIOException("Couldn't read the token " + tokenFile, e);
        }
    }

    private SharedClientResources() {
    }
}
