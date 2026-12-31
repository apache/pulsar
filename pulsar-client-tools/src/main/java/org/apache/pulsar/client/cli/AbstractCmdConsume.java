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

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.CustomLog;
import org.apache.commons.io.HexDump;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketClose;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketMessage;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketOpen;
import org.eclipse.jetty.websocket.api.annotations.WebSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client-agnostic part shared by the consume and read commands of pulsar-client: the connection
 * details the WebSocket path needs, the byte rendering, and the WebSocket consumer socket itself.
 * The message rendering is client-specific and lives in {@link V5MessageSupport} /
 * {@link V4MessageSupport}.
 */
public abstract class AbstractCmdConsume extends AbstractCmd {

    protected static final Logger LOG = LoggerFactory.getLogger(PulsarClientTool.class);
    protected static final String MESSAGE_BOUNDARY = "----- got message -----";

    protected Authentication authentication;
    protected String serviceURL;

    public AbstractCmdConsume() {
        // Do nothing
    }

    /** Record the client-generation-independent configuration. */
    protected void updateSharedConfig(Authentication authentication, String serviceURL) {
        this.authentication = authentication;
        this.serviceURL = serviceURL;
    }

    protected static String interpretByteArray(boolean displayHex, byte[] msgData) throws IOException {
        if (!displayHex) {
            return new String(msgData);
        } else {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            HexDump.dump(msgData, 0, out, 0);
            return out.toString();
        }
    }

    static void printWebSocketMessage(JsonObject message, int count, boolean hideContent,
                                      boolean displayHex, boolean printMetadata) throws IOException {
        if (hideContent) {
            if (count % 1000 == 0) {
                System.out.println("Received " + count + " messages");
            }
            return;
        }

        StringBuilder output = new StringBuilder();
        output.append("publishTime:[").append(stringValue(message.get("publishTime"))).append("], ");
        output.append("eventTime:[").append(stringValue(message.get("eventTime"))).append("], ");
        output.append("key:[").append(stringValue(message.get("key"))).append("], ");
        JsonElement properties = message.get("properties");
        if (properties != null && properties.isJsonObject()) {
            output.append("properties:").append(properties.getAsJsonObject().entrySet().stream()
                    .map(entry -> entry.getKey() + "=" + stringValue(entry.getValue()))
                    .collect(Collectors.joining(", ", "[", "]"))).append(", ");
        }
        output.append("content:").append(interpretWebSocketPayload(message.get("payload"), displayHex));
        if (printMetadata) {
            output.append(", message-id:").append(message.get("messageId").getAsString());
            if (message.has("redeliveryCount")) {
                output.append(", redelivery-count:").append(message.get("redeliveryCount"));
            }
            if (message.has("encryptionContext")) {
                output.append(", encryption-context:").append(message.get("encryptionContext"));
            }
        }
        System.out.println(MESSAGE_BOUNDARY);
        System.out.println(output);
    }

    private static String stringValue(JsonElement value) {
        return value != null && value.isJsonPrimitive() ? value.getAsString() : null;
    }

    private static String interpretWebSocketPayload(JsonElement payload, boolean displayHex) throws IOException {
        if (payload == null || payload.isJsonNull()) {
            return "null";
        }
        if (!payload.isJsonPrimitive() || !payload.getAsJsonPrimitive().isString()) {
            return "<invalid Base64>";
        }
        String encoded = payload.getAsString();
        if (encoded.isEmpty()) {
            return "";
        }
        try {
            return interpretByteArray(displayHex, Base64.getDecoder().decode(encoded));
        } catch (IllegalArgumentException e) {
            return "<invalid Base64>";
        }
    }

    /** WebSocket client socket used by the {@code ws://} consume and read paths. */
    @WebSocket
    @CustomLog
    public static class ConsumerSocket {
        private static final String X_PULSAR_MESSAGE_ID = "messageId";
        private final CountDownLatch closeLatch;
        private Session session;
        private CompletableFuture<Void> connected;
        final BlockingQueue<String> incomingMessages;
        private final BlockingQueue<JsonObject> parsedMessages;

        public ConsumerSocket(CompletableFuture<Void> connected) {
            this(connected, null);
        }

        ConsumerSocket(CompletableFuture<Void> connected, BlockingQueue<JsonObject> parsedMessages) {
            this.closeLatch = new CountDownLatch(1);
            this.connected = connected;
            this.incomingMessages = new GrowableArrayBlockingQueue<>();
            this.parsedMessages = parsedMessages;
        }

        public boolean awaitClose(int duration, TimeUnit unit) throws InterruptedException {
            return this.closeLatch.await(duration, unit);
        }

        @OnWebSocketClose
        public void onClose(int statusCode, String reason) {
            log.info().attr("statusCode", statusCode).attr("reason", reason)
                    .log("Connection closed");
            this.session = null;
            this.closeLatch.countDown();
        }

        @OnWebSocketOpen
        public void onConnect(Session session) throws InterruptedException {
            log.info().attr("session", session).log("Got connect");
            this.session = session;
            this.connected.complete(null);
        }

        @OnWebSocketMessage
        public synchronized void onMessage(String msg) throws Exception {
            JsonObject message = new Gson().fromJson(msg, JsonObject.class);
            JsonObject ack = new JsonObject();
            String messageId = message.get(X_PULSAR_MESSAGE_ID).getAsString();
            ack.add("messageId", new JsonPrimitive(messageId));
            // Acking the proxy
            this.getSession().sendText(ack.toString(), Callback.NOOP);
            // Queue only one representation, preserving the original frame for callers of receive().
            if (parsedMessages != null) {
                parsedMessages.put(message);
            } else {
                incomingMessages.put(msg);
            }
        }

        public String receive(long timeout, TimeUnit unit) throws Exception {
            return incomingMessages.poll(timeout, unit);
        }

        public Session getSession() {
            return this.session;
        }

        public void close() {
            this.session.close();
        }

    }

}
