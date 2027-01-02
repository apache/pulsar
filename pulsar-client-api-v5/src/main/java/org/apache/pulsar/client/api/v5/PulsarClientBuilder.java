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
package org.apache.pulsar.client.api.v5;

import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import org.apache.pulsar.client.api.v5.auth.Authentication;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.ConnectionPolicy;
import org.apache.pulsar.client.api.v5.config.MemorySize;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsPolicy;
import org.apache.pulsar.tls.TlsPurpose;

/**
 * Builder for configuring and creating a {@link PulsarClient}.
 */
public interface PulsarClientBuilder {

    /**
     * Build and return the configured client. A builder may be reused to build further clients; each one
     * takes its own copy of the configuration.
     *
     * @return the configured {@link PulsarClient} instance
     * @throws PulsarClientException if the client cannot be created (e.g., invalid configuration
     *         or connection failure)
     * @throws IllegalStateException if the {@link PulsarTlsFactory} set with {@link #tlsFactory} was already
     *         taken by an earlier {@code build()} — taking it is what initializes it, so it is spent whether
     *         or not that build went on to produce a client, and it cannot be handed over a second time.
     *         Deliberately unchecked: it reports a programming error in how the builder is used, not a
     *         failure to reach or configure a cluster, so it is not something a caller catching
     *         {@link PulsarClientException} should be made to handle
     */
    PulsarClient build() throws PulsarClientException;

    /**
     * Set the Pulsar service URL — the broker's binary-protocol endpoint.
     *
     * <p>Must use {@code pulsar://} or {@code pulsar+ssl://}. The admin/web
     * service URL ({@code http://...} / {@code https://...}) is NOT accepted.
     *
     * @param serviceUrl the Pulsar broker service URL to connect to,
     *                   e.g. {@code pulsar://localhost:6650}
     * @return this builder instance for chaining
     * @throws IllegalArgumentException if {@code serviceUrl} is null, blank, or
     *         does not use {@code pulsar://} / {@code pulsar+ssl://}
     */
    PulsarClientBuilder serviceUrl(String serviceUrl);

    /**
     * Set the authentication provider from an instance supplied programmatically.
     *
     * <p><b>Programmatic-path contract.</b> The instance is presumed already configured — the framework
     * does NOT call {@link Authentication#configure(java.util.Map)} on it (that step runs only for the
     * reflective {@link #authentication(String, String)} path). The built client <em>adopts</em> the
     * instance: it drives {@code initializeAsync(...)} before first use and {@link Authentication#close()}
     * when the client is closed, so callers must not close the instance themselves or share one instance
     * across clients with differing lifetimes.
     *
     * @param authentication the authentication provider to use for connecting to the broker; must already
     *                       be configured
     * @return this builder instance for chaining
     */
    PulsarClientBuilder authentication(Authentication authentication);

    /**
     * Set authentication by plugin class name and parameter string.
     *
     * @param authPluginClassName the fully qualified class name of the authentication plugin
     * @param authParamsString the authentication parameters as a serialized string
     * @return this builder instance for chaining
     * @throws PulsarClientException if the authentication plugin cannot be loaded or configured
     */
    PulsarClientBuilder authentication(String authPluginClassName, String authParamsString)
            throws PulsarClientException;

    /**
     * Timeout for client operations (e.g., creating producers/consumers).
     *
     * @param timeout the maximum duration to wait for an operation to complete, must be greater than 0
     * @return this builder instance for chaining
     */
    PulsarClientBuilder operationTimeout(Duration timeout);

    /**
     * Configure connection-level settings such as timeouts, pool size, threading,
     * keep-alive, and proxy configuration.
     *
     * <p>The client doubles the base reconnection delay on each retry up to the maximum interval.
     * It rounds a positive maximum below 1 ms up to 1 ms and applies the cap before jitter, even
     * on the first attempt. With a 100 ms initial interval and a 1 ns maximum, the base delay
     * stays at 1 ms on every attempt.
     *
     * <p>The client rejects a backoff whose multiplier is not 2 or whose jitter is not
     * {@link BackoffPolicy#DEFAULT_JITTER_PERCENT}.
     *
     * @param policy the connection policy
     * @return this builder instance for chaining
     * @see ConnectionPolicy#builder()
     */
    PulsarClientBuilder connectionPolicy(ConnectionPolicy policy);

    /**
     * Set the transaction policy.
     *
     * @param policy the transaction policy controlling transaction behavior and timeouts
     * @return this builder instance for chaining
     */
    PulsarClientBuilder transactionPolicy(TransactionPolicy policy);

    /**
     * Configure TLS for the client connection (PIP-478), using the neutral
     * {@link org.apache.pulsar.tls.TlsPolicy} value shared by the client builder and the
     * server components. The policy is bound to the default client purposes.
     *
     * @param policy the TLS policy to apply to broker connections
     * @return this builder instance for chaining
     * @see TlsPolicy#pem(String, String, String)
     * @see TlsPolicy#keyStore(String, String, String, String, String)
     * @see TlsPolicy#insecure()
     */
    PulsarClientBuilder tlsPolicy(TlsPolicy policy);

    /**
     * Configure TLS for a specific {@link TlsPurpose} (PIP-478). Most users call
     * {@link #tlsPolicy(TlsPolicy)}, which binds the policy to {@link TlsPurpose#CLIENT_DEFAULT}; this
     * overload additionally lets a user configure a distinct trust domain — for example
     * {@link TlsPurpose#CLIENT_OAUTH2} for the identity provider — with its own material.
     *
     * @param purpose the client TLS purpose the policy applies to
     * @param policy  the TLS policy to apply
     * @return this builder instance for chaining
     */
    PulsarClientBuilder tlsPolicy(TlsPurpose purpose, TlsPolicy policy);

    /**
     * Provide a custom {@link PulsarTlsFactory} implementation (PIP-478), for advanced deployments that
     * source TLS material from something other than files (a KMS, an HSM-backed key manager, a
     * per-destination workload identity). The supplied factory is <em>adopted</em>: the client
     * initializes it and closes it when the client closes.
     *
     * <p>Adoption is a hand-over rather than a share, so an instance passed here belongs to one build.
     * A builder otherwise builds as many clients as you like, but {@link #build()} rejects a second one
     * while this slot still holds a factory an earlier build already took — pass a fresh instance to build
     * again.
     *
     * <p>What matters for a retry is whether the build got as far as the factory, not whether it succeeded.
     * A build that failed <em>before</em> that — a missing {@link #serviceUrl(String)}, say — has not touched
     * the instance, and the same one can be used to build again. Once the client has taken it the instance is
     * spent, whether the build then succeeded or not: taking it is what initializes it, and the SPI calls
     * {@code initialize} exactly once. A build that took it and <em>then</em> failed closes it on the way
     * out, so that factory is released rather than left half-open — but it still cannot be offered to a
     * second client. (One that succeeded keeps it, and closes it with the client, as above.)
     *
     * <p>Everything configured through {@link #tlsPolicy(TlsPolicy)} is unaffected: a policy is a value, and
     * each client composes its own factory from it.
     *
     * @param factory the TLS factory to adopt
     * @return this builder instance for chaining
     * @throws IllegalArgumentException if {@code factory} is null
     */
    PulsarClientBuilder tlsFactory(PulsarTlsFactory factory);

    /**
     * Provide a custom {@link OpenTelemetry} instance for metrics and tracing.
     *
     * <p>If not set, the client creates its own internal instance that exports metrics
     * (via a Prometheus-compatible endpoint) with tracing disabled.
     *
     * <p>When a custom instance is provided, the client uses whatever {@code MeterProvider}
     * and {@code TracerProvider} it contains. This means:
     * <ul>
     *   <li>To keep metrics only (no tracing), configure the instance with a
     *       {@code MeterProvider} and leave the {@code TracerProvider} as no-op.</li>
     *   <li>To enable distributed tracing, configure the instance with both a
     *       {@code MeterProvider} and a {@code TracerProvider}.</li>
     *   <li>To disable all telemetry, pass {@link OpenTelemetry#noop()}.</li>
     * </ul>
     *
     * @param openTelemetry the OpenTelemetry instance to use
     * @return this builder instance for chaining
     */
    PulsarClientBuilder openTelemetry(OpenTelemetry openTelemetry);

    /**
     * Maximum amount of memory the client may hold in pending messages, across all of its producers
     * and consumers.
     *
     * <p>A message a producer has accepted is charged its payload size plus a fixed allowance for the
     * per-message bookkeeping, until the send completes, so the limit bounds how many messages can be
     * pending as well as how many bytes. It is the only bound on a producer's pending messages: see
     * {@link ProducerBuilder#blockIfQueueFull(boolean)} for what a send does when it is reached.
     *
     * @param size the memory limit for pending messages
     * @return this builder instance for chaining
     * @see MemorySize#ofMegabytes(long)
     * @see MemorySize#ofGigabytes(long)
     */
    PulsarClientBuilder memoryLimit(MemorySize size);

    /**
     * Maximum uncompressed size of a received message payload.
     *
     * <p>A compressed message whose uncompressed size is larger is not delivered to the application: the consumer
     * logs an error and skips it without acknowledging it, the same way as a message that cannot be decompressed.
     * The message stays in the subscription and is delivered again when the consumer reconnects or its
     * unacknowledged messages are redelivered, so it can be received by a consumer with a higher limit, or skipped
     * with the admin API. For a batch, the
     * limit applies to the uncompressed payload of the whole batch. A chunked message may be up to this size for
     * each of its chunks. A size of 0 disables the limit.
     *
     * <p>The limit is never lower than the broker's maxMessageSize, which the client receives when it connects: a
     * lower value is raised to it, so a message the broker accepts is not rejected because of this setting.
     *
     * <p>When this is not set, the limit is 256 MB or 50% of the JVM's max direct memory, whichever is lower.
     *
     * @param size the maximum uncompressed size of a message payload
     * @return this builder instance for chaining
     * @see MemorySize#ofMegabytes(long)
     */
    PulsarClientBuilder maxMessageUncompressedSize(MemorySize size);

    // --- Misc ---

    /**
     * Set the listener name for multi-listener brokers.
     *
     * @param name the listener name to use when connecting to brokers that advertise
     *        multiple listener endpoints
     * @return this builder instance for chaining
     */
    PulsarClientBuilder listenerName(String name);

    /**
     * A human-readable description of this client (for logging and debugging).
     *
     * @param description a descriptive label for this client instance
     * @return this builder instance for chaining
     */
    PulsarClientBuilder description(String description);
}
