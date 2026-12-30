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
package org.apache.pulsar.proxy.socket.client;

import static java.util.Base64.getEncoder;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Recorder;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketClose;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketMessage;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketOpen;
import org.eclipse.jetty.websocket.api.annotations.WebSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@WebSocket
public class SimpleTestProducerSocket {
    // Latencies are recorded in microseconds; values above this ceiling are clamped rather than
    // rejected, since HdrHistogram throws on an out-of-range value. Package-private so that
    // PerformanceClient, which owns the shared Recorder, can size it consistently.
    static final long MAX_LATENCY_MICROS = TimeUnit.HOURS.toMicros(1);

    // Shared by every socket of one PerformanceClient run so that latencies aggregate.
    private final Recorder recorder;

    private final CountDownLatch closeLatch;
    private volatile Session session;
    private final ConcurrentHashMap<String, PendingPublish> pendingPublishes = new ConcurrentHashMap<>();
    private final Object pendingMonitor = new Object();
    private static final String CONTEXT = "context";
    private static final String ERROR_MSG = "errorMsg";
    private static final String RESULT = "result";
    private static final String OK = "ok";

    public SimpleTestProducerSocket(Recorder recorder) {
        this.recorder = recorder;
        this.closeLatch = new CountDownLatch(2);
    }

    public boolean awaitClose(int duration, TimeUnit unit) throws InterruptedException {
        return this.closeLatch.await(duration, unit);
    }

    @OnWebSocketClose
    public void onClose(int statusCode, String reason) {
        log.info("Connection closed: {} - {}", statusCode, reason);
        failPendingPublishes(new IOException("Connection closed before publish response"));
        this.session.close();
        this.closeLatch.countDown();
    }

    @OnWebSocketOpen
    public void onConnect(Session session) throws InterruptedException, IOException, JsonParseException {
        log.info("Got conneceted to the proxy");
        this.session = session;
    }

    @OnWebSocketMessage
    public void onMessage(String msg) throws JsonParseException {
        JsonObject json;
        try {
            json = new Gson().fromJson(msg, JsonObject.class);
        } catch (JsonParseException e) {
            log.warn("Failed to parse publish response", e);
            return;
        }
        if (json == null || !json.has(CONTEXT) || json.get(CONTEXT).isJsonNull()) {
            log.warn("Publish response has no context: {}", msg);
            return;
        }
        String context = json.get(CONTEXT).getAsString();
        long endTimeNs = System.nanoTime();
        synchronized (pendingMonitor) {
            PendingPublish pending = pendingPublishes.remove(context);
            if (pending == null) {
                log.debug("Ignoring publish response for unknown context {}", context);
                return;
            }
            if (json.has(RESULT) && !json.get(RESULT).isJsonNull() && OK.equals(json.get(RESULT).getAsString())) {
                long latencyNs = endTimeNs - pending.startTimeNs;
                recorder.recordValue(Math.min(NANOSECONDS.toMicros(latencyNs), MAX_LATENCY_MICROS));
                pending.response.complete(null);
            } else {
                String result = json.has(RESULT) && !json.get(RESULT).isJsonNull()
                        ? json.get(RESULT).getAsString() : null;
                String errorMsg = json.has(ERROR_MSG) && !json.get(ERROR_MSG).isJsonNull()
                        ? json.get(ERROR_MSG).getAsString() : null;
                pending.response.completeExceptionally(new IOException(
                        "Publish failed: result=" + result + ", errorMsg=" + errorMsg));
            }
            pendingMonitor.notifyAll();
        }
    }

    public Session getSession() {
        return this.session;
    }

    /**
     * Sends a publish frame and waits until it is written, discarding the asynchronous publish response.
     * Unlike earlier versions, a closed session now propagates an {@link IOException} instead of only being
     * logged.
     */
    public void sendMsg(String context, byte[] payloadData)
            throws IOException, JsonParseException, InterruptedException, ExecutionException {
        sendMsgAsync(context, payloadData);
    }

    CompletableFuture<Void> sendMsgAsync(String context, byte[] payloadData)
            throws IOException, JsonParseException, InterruptedException, ExecutionException {
        String message = getEncoder().encodeToString(payloadData);
        String timeStamp = "{\"payload\": \"" + message + "\",\"context\": \"" + context + "\"}";
        String sampleMsg = new Gson().fromJson(timeStamp, JsonObject.class).toString();
        if (this.session != null && this.session.isOpen()) {
            PendingPublish pending = new PendingPublish(System.nanoTime());
            synchronized (pendingMonitor) {
                pendingPublishes.put(context, pending);
            }
            CompletableFuture<Void> sendFuture = new CompletableFuture<>();
            Callback callback = Callback.from(() -> sendFuture.complete(null), sendFuture::completeExceptionally);
            try {
                this.session.sendText(sampleMsg, callback);
                sendFuture.get();
            } catch (InterruptedException | ExecutionException | RuntimeException e) {
                failPendingPublish(context, pending, e);
                throw e;
            }
            return pending.response;
        } else {
            log.error("Session is already closed");
            throw new IOException("Session is already closed");
        }
    }

    boolean awaitOutstandingResponses(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        synchronized (pendingMonitor) {
            while (!pendingPublishes.isEmpty()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                NANOSECONDS.timedWait(pendingMonitor, remaining);
            }
            return true;
        }
    }

    int getOutstandingResponseCount() {
        return pendingPublishes.size();
    }

    private void failPendingPublish(String context, PendingPublish pending, Throwable cause) {
        synchronized (pendingMonitor) {
            if (pendingPublishes.remove(context, pending)) {
                pending.response.completeExceptionally(cause);
                pendingMonitor.notifyAll();
            }
        }
    }

    private void failPendingPublishes(IOException cause) {
        synchronized (pendingMonitor) {
            if (pendingPublishes.isEmpty()) {
                return;
            }
            pendingPublishes.values().forEach(pending -> pending.response.completeExceptionally(cause));
            pendingPublishes.clear();
            pendingMonitor.notifyAll();
        }
    }

    private static final class PendingPublish {
        private final long startTimeNs;
        private final CompletableFuture<Void> response = new CompletableFuture<>();

        private PendingPublish(long startTimeNs) {
            this.startTimeNs = startTimeNs;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(SimpleTestProducerSocket.class);
}
