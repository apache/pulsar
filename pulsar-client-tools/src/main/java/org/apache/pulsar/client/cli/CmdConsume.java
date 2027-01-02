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
package org.apache.pulsar.client.cli;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.RateLimiter;
import java.io.IOException;
import java.net.URI;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.cli.ClientApi;
import org.apache.pulsar.cli.ClientApiOptionGroups;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.PulsarClientBuilder;
import org.apache.pulsar.common.naming.TopicName;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.eclipse.jetty.websocket.client.ClientUpgradeRequest;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import picocli.CommandLine;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

/**
 * The {@code pulsar-client consume} command: the CLI options, the argument validation and the
 * WebSocket consuming path (which speaks HTTP and has no client generation of its own). Consuming
 * over the binary protocol is delegated to {@link ConsumeV5} or {@link ConsumeV4}, picked from the
 * topic domain or {@code --client-api}.
 */
@Command(name = "consume", description = {"Consume messages from a specified topic", "",
        AbstractCmd.CLIENT_API_DESCRIPTION},
        sortOptions = false, optionListHeading = "%nCommon options:%n")
public class CmdConsume extends AbstractCmdConsume {

    /**
     * Subscription-type flag, with the v4 names. The v4 client maps it straight onto
     * {@code org.apache.pulsar.client.api.SubscriptionType}; the V5 client consumes through a
     * {@code QueueConsumer} for all types, since it is the only consumer that works against both
     * regular and scalable topics, so Exclusive / Failover get work-queue (Shared-style) semantics
     * there and log a warning.
     */
    public enum SubscriptionType {
        Exclusive,
        Shared,
        Failover,
        Key_Shared
    }

    /**
     * Subscription-mode flag, with the v4 names. The V5 binary consumer is always durable, so
     * {@code NonDurable} logs a warning there; the v4 client honors it.
     */
    public enum SubscriptionMode {
        Durable,
        NonDurable
    }

    @Parameters(description = "TopicName", arity = "1")
    protected String topic;

    @Option(names = ClientApi.OPTION_NAME, description = ClientApi.OPTION_DESCRIPTION)
    protected ClientApi clientApi;

    @Option(names = { "-t", "--subscription-type" }, description = "Subscription type.")
    protected SubscriptionType subscriptionType = SubscriptionType.Exclusive;

    @Option(names = { "-m", "--subscription-mode" }, description = "Subscription mode.")
    protected SubscriptionMode subscriptionMode = SubscriptionMode.Durable;

    @Option(names = { "-s", "--subscription-name" }, required = true, description = "Subscription name.")
    protected String subscriptionName;

    @Option(names = { "-p", "--subscription-position" }, description = "Subscription position.")
    protected SubscriptionInitialPosition subscriptionInitialPosition = SubscriptionInitialPosition.Latest;

    @Option(names = { "-n",
            "--num-messages" }, description = "Number of messages to consume, 0 means to consume forever.")
    protected int numMessagesToConsume = 1;

    @Option(names = { "--hex" }, description = "Display binary messages in hex.")
    protected boolean displayHex = false;

    @Option(names = { "--hide-content" }, description = "Do not write the message to console.")
    protected boolean hideContent = false;

    @Option(names = { "-r", "--rate" }, description = "Rate (in msg/sec) at which to consume, "
            + "value 0 means to consume messages as fast as possible.")
    protected double consumeRate = 0;

    @Option(names = { "--regex" }, description = "Indicate the topic name is a regex pattern. With the V5 client "
            + "the pattern's tenant/namespace is subscribed to as a whole (namespace subscription).")
    protected boolean isRegex = false;

    @Option(names = {"-q", "--queue-size"}, description = "Consumer receiver queue size.")
    protected int receiverQueueSize = 0;

    @Option(names = { "-ekv",
            "--encryption-key-value" }, description = "The URI of private key to decrypt payload, for example "
                    + "file:///path/to/private.key or data:application/x-pem-file;base64,***** (data: URIs "
                    + "require the v4 client)")
    protected String encKeyValue;

    @Option(names = { "-ca", "--crypto-failure-action" }, description = "Crypto Failure Action")
    protected ConsumerCryptoFailureAction cryptoFailureAction = ConsumerCryptoFailureAction.FAIL;

    @Option(names = { "-st", "--schema-type"},
            description = "Set a schema type on the consumer, it can be 'bytes' or 'auto_consume'")
    protected String schemaType = "bytes";

    @Option(names = { "-mp", "--print-metadata" }, description = "Message metadata")
    protected boolean printMetadata = false;

    @Option(names = { "-etp", "--end-timestamp" }, description = "End timestamp for consuming messages")
    protected long endTimestamp = Long.MAX_VALUE;

    @ArgGroup(exclusive = false, validate = false, order = 1, heading = ClientApiOptionGroups.V4_HEADING)
    protected V4Options v4 = new V4Options();

    /** Options that only the v4 client supports. */
    public static class V4Options implements ClientApiOptionGroups.V4ClientOptions {
        @Option(names = "--read-compacted", description = "Read from the compacted topic. Requires a persistent topic "
                + "and an Exclusive or Failover subscription; binary protocol only.")
        protected boolean readCompacted = false;

        @Option(names = { "-stp", "--start-timestamp" }, description = "Start timestamp for consuming messages")
        protected long startTimestamp = 0L;

        @Option(names = { "-mc", "--max_chunked_msg" }, description = "Max pending chunk messages")
        protected int maxPendingChunkedMessage = 0;

        @Option(names = { "-ac",
                "--auto_ack_chunk_q_full" }, description = "Auto ack for oldest message on queue is full")
        protected boolean autoAckOldestChunkedMessageOnQueueFull = false;

        @Option(names = { "-pm", "--pool-messages" }, description = "Use the pooled message", arity = "1")
        protected boolean poolMessages = true;

        // The V5 consumers do not offer replicated subscriptions (#26679).
        @Option(names = {"-rs", "--replicated" }, description = "Whether the subscription status should be replicated")
        protected boolean replicateSubscriptionState = false;
    }

    private PulsarClientBuilder clientBuilder;
    private Supplier<ClientBuilder> v4ClientBuilder;

    @Spec
    protected CommandSpec commandSpec;

    public CmdConsume() {
        super();
    }

    /**
     * Set the V5 client configuration, and the settings shared by both clients.
     */
    public void updateConfig(PulsarClientBuilder clientBuilder, Authentication authentication, String serviceURL) {
        this.clientBuilder = clientBuilder;
        updateSharedConfig(authentication, serviceURL);
    }

    /**
     * Set the v4 client configuration. The builder is supplied lazily so that constructing it —
     * which validates the service URL and parses the whole {@code client.conf} — only happens when
     * the v4 client is actually used, not on every {@code pulsar-client} invocation.
     */
    public void updateV4Config(Supplier<ClientBuilder> clientBuilder) {
        this.v4ClientBuilder = clientBuilder;
    }

    /**
     * Run the consume command.
     *
     * @return 0 for success, &lt; 0 otherwise
     */
    public int run() throws IOException {
        if (this.subscriptionName == null || this.subscriptionName.isEmpty()) {
            throw new CommandLine.ParameterException(commandSpec.commandLine(), "Subscription name is not provided.");
        }
        if (this.numMessagesToConsume < 0) {
            throw new CommandLine.ParameterException(commandSpec.commandLine(),
                    "Number of messages should be zero or positive.");
        }
        if (this.endTimestamp < 0) {
            throw new CommandLine.ParameterException(commandSpec.commandLine(),
                    "end timestamp should be positive.");
        }
        ClientApi resolvedClientApi = resolveClientApi(commandSpec, clientApi, topic, serviceURL);
        if (v4.readCompacted) {
            String topicToValidate = isRegex ? topic : StringUtils.trim(topic);
            if (isWebSocketUrl(serviceURL) || !TopicName.get(topicToValidate).isPersistent()) {
                throw new CommandLine.ParameterException(commandSpec.commandLine(),
                        "--read-compacted requires a persistent topic over the binary protocol.");
            }
            if (subscriptionType != SubscriptionType.Exclusive && subscriptionType != SubscriptionType.Failover) {
                throw new CommandLine.ParameterException(commandSpec.commandLine(),
                        "--read-compacted requires an Exclusive or Failover subscription.");
            }
        }
        if (resolvedClientApi == ClientApi.V4) {
            validateTimestampRange();
        } else {
            validateV5EncryptionKeyUri(commandSpec, encKeyValue);
        }

        if (isWebSocketUrl(this.serviceURL)) {
            return consumeFromWebSocket(topic);
        }
        LOG.info("Using the {} for topic {}", resolvedClientApi.displayName(), topic);
        if (resolvedClientApi == ClientApi.V5) {
            return new ConsumeV5(this, clientBuilder).consume(topic);
        } else {
            return new ConsumeV4(this, v4ClientBuilder.get()).consume(topic);
        }
    }

    @VisibleForTesting
    void validateTimestampRange() {
        if (v4.startTimestamp < 0) {
            throw new CommandLine.ParameterException(commandSpec.commandLine(),
                    "start timestamp should be positive.");
        }
        if (this.endTimestamp < v4.startTimestamp) {
            throw new CommandLine.ParameterException(commandSpec.commandLine(),
                    "end timestamp should be greater than start timestamp.");
        }
    }

    @VisibleForTesting
    public String getWebSocketConsumeUri(String topic) {
        String serviceURLWithoutTrailingSlash = serviceURL.substring(0,
                serviceURL.endsWith("/") ? serviceURL.length() - 1 : serviceURL.length());

        TopicName topicName = TopicName.get(topic);
        String wsTopic = String.format("%s/%s/%s/%s", topicName.getDomain(), topicName.getTenant(),
                topicName.getNamespacePortion(), topicName.getLocalName());

        return String.format("%s/ws/v2/consumer/%s/%s?subscriptionType=%s&subscriptionMode=%s",
                serviceURLWithoutTrailingSlash, wsTopic, subscriptionName,
                subscriptionType.toString(), subscriptionMode.toString());
    }

    @SuppressWarnings("deprecation")
    private int consumeFromWebSocket(String topic) {
        int numMessagesConsumed = 0;
        int returnCode = 0;

        URI consumerUri = URI.create(getWebSocketConsumeUri(topic));

        HttpClient httpClient = new HttpClient();
        httpClient.setSslContextFactory(new SslContextFactory.Client(true));
        WebSocketClient consumeClient = new WebSocketClient(httpClient);
        consumeClient.setMaxTextMessageSize(64 * 1024);
        ClientUpgradeRequest consumeRequest = new ClientUpgradeRequest(consumerUri);
        try {
            try {
                if (authentication != null) {
                    authentication.start();
                    AuthenticationDataProvider authData = authentication.getAuthData(consumerUri.getHost());
                    if (authData.hasDataForHttp()) {
                        for (Map.Entry<String, String> kv : authData.getHttpHeaders()) {
                            consumeRequest.setHeader(kv.getKey(), kv.getValue());
                        }
                    }
                }
            } catch (Exception e) {
                if (!isInterruption(e)) {
                    LOG.error("Authentication plugin error: " + e.getMessage());
                }
                return -1;
            }
            CompletableFuture<Void> connected = new CompletableFuture<>();
            ConsumerSocket consumerSocket = new ConsumerSocket(connected);
            try {
                consumeClient.start();
            } catch (Exception e) {
                if (!isInterruption(e)) {
                    LOG.error("Failed to start websocket-client", e);
                }
                return -1;
            }

            try {
                LOG.info("Trying to create websocket session..{}", consumerUri);
                consumeClient.connect(consumerSocket, consumeRequest);
                connected.get();
            } catch (Exception e) {
                if (!isInterruption(e)) {
                    LOG.error("Failed to create web-socket session", e);
                }
                return -1;
            }

            try {
                RateLimiter limiter = (this.consumeRate > 0) ? RateLimiter.create(this.consumeRate) : null;
                while (this.numMessagesToConsume == 0 || numMessagesConsumed < this.numMessagesToConsume) {
                    if (consumerSocket.isClosed() && consumerSocket.incomingMessages.isEmpty()) {
                        break;
                    }
                    if (limiter != null) {
                        limiter.acquire();
                    }
                    String msg = consumerSocket.receive(5, TimeUnit.SECONDS);
                    if (msg == null) {
                        LOG.debug("No message to consume after waiting for 5 seconds.");
                    } else {
                        try {
                            String output = interpretByteArray(displayHex, Base64.getDecoder().decode(msg));
                            System.out.println(output); // print decode
                        } catch (Exception e) {
                            System.out.println(msg);
                        }
                        numMessagesConsumed += 1;
                    }
                }
                if (this.numMessagesToConsume > 0 && numMessagesConsumed < this.numMessagesToConsume) {
                    LOG.error("WebSocket session closed after consuming {} of {} messages",
                            numMessagesConsumed, this.numMessagesToConsume);
                    returnCode = -1;
                }
                consumerSocket.awaitClose(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                if (!isInterruption(e)) {
                    LOG.error("Error while consuming messages");
                    LOG.error(e.getMessage(), e);
                }
                returnCode = -1;
            } finally {
                LOG.info("{} messages successfully consumed", numMessagesConsumed);
            }
        } finally {
            stopWebSocketClients(consumeClient, httpClient, (msg, e) -> LOG.error(msg, e));
        }
        return returnCode;
    }
}
