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
import lombok.CustomLog;
import org.HdrHistogram.Recorder;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketClose;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketMessage;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketOpen;
import org.eclipse.jetty.websocket.api.annotations.WebSocket;

@WebSocket
@CustomLog
public class SimpleTestProducerSocket {
    // Latencies are recorded in microseconds; values above this ceiling are clamped rather than
    // rejected, since HdrHistogram throws on an out-of-range value. Package-private so that
    // PerformanceClient, which owns the shared Recorder, can size it consistently.
    static final long MAX_LATENCY_MICROS = TimeUnit.HOURS.toMicros(1);

    // Shared by every socket of one PerformanceClient run so that latencies aggregate.
    private final Recorder recorder;
    // Keeps the latencies of the whole run for the final summary.
    private final Recorder cumulativeRecorder;

    private final CountDownLatch closeLatch;
    private volatile Session session;
    private ConcurrentHashMap<String, Long> startTimeMap = new ConcurrentHashMap<>();
    private static final String CONTEXT = "context";

    public SimpleTestProducerSocket(Recorder recorder, Recorder cumulativeRecorder) {
        this.recorder = recorder;
        this.cumulativeRecorder = cumulativeRecorder;
        this.closeLatch = new CountDownLatch(2);
    }

    public boolean awaitClose(int duration, TimeUnit unit) throws InterruptedException {
        return this.closeLatch.await(duration, unit);
    }

    @OnWebSocketClose
    public void onClose(int statusCode, String reason) {
        log.info().attr("closed", statusCode).attr("reason", reason).log("Connection closed");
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
        JsonObject json = new Gson().fromJson(msg, JsonObject.class);
        long endTimeNs = System.nanoTime();
        long startTime = endTimeNs;
        if (startTimeMap.get(json.get(CONTEXT).getAsString()) != null) {
            startTime = startTimeMap.get(json.get(CONTEXT).getAsString());
        }
        long latencyNs = endTimeNs - startTime;
        recordLatencyMicros(NANOSECONDS.toMicros(latencyNs));
    }

    void recordLatencyMicros(long latencyMicros) {
        long clampedLatencyMicros = Math.min(latencyMicros, MAX_LATENCY_MICROS);
        recorder.recordValue(clampedLatencyMicros);
        cumulativeRecorder.recordValue(clampedLatencyMicros);
    }

    public Session getSession() {
        return this.session;
    }

    public void sendMsg(String context, byte[] payloadData)
            throws IOException, JsonParseException, InterruptedException, ExecutionException {
        String message = getEncoder().encodeToString(payloadData);
        String timeStamp = "{\"payload\": \"" + message + "\",\"context\": \"" + context + "\"}";
        String sampleMsg = new Gson().fromJson(timeStamp, JsonObject.class).toString();
        if (this.session != null && this.session.isOpen()) {
            startTimeMap.put(context, System.nanoTime());
            CompletableFuture<Void> sendFuture = new CompletableFuture<>();
            Callback callback = Callback.from(() -> sendFuture.complete(null), sendFuture::completeExceptionally);
            this.session.sendText(sampleMsg, callback);
            sendFuture.get();
        } else {
            log.error("Session is already closed");
        }
    }

}
