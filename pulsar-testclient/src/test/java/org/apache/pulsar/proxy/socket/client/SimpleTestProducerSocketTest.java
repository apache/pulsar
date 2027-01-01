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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;
import org.apache.pulsar.testclient.PerfClientUtils;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.testng.annotations.Test;

public class SimpleTestProducerSocketTest {

    @Test
    public void tracksSuccessResponseAndRecordsLatency() throws Exception {
        Recorder recorder = newRecorder();
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(recorder);
        socket.onConnect(openSession());

        CompletableFuture<Void> response = socket.sendMsgAsync("0", new byte[]{1, 2});
        assertThat(socket.getOutstandingResponseCount()).isEqualTo(1);
        assertThat(response).isNotDone();

        socket.onMessage("{\"result\":\"ok\",\"messageId\":\"1\",\"context\":\"0\"}");

        assertThat(response).isCompleted();
        response.join();
        assertThat(socket.getOutstandingResponseCount()).isZero();
        assertThat(socket.awaitOutstandingResponses(1, TimeUnit.SECONDS)).isTrue();
        assertThat(recordedLatencyCount(recorder)).isEqualTo(1);
    }

    @Test
    public void completesExceptionallyOnProxyErrorResponse() throws Exception {
        Recorder recorder = newRecorder();
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(recorder);
        socket.onConnect(openSession());

        CompletableFuture<Void> response = socket.sendMsgAsync("1", new byte[]{1});

        socket.onMessage("{\"result\":\"send-error:8\",\"errorMsg\":\"broker failed\",\"context\":\"1\"}");

        assertThatThrownBy(response::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IOException.class)
                .hasMessageContaining("broker failed");
        assertThat(socket.getOutstandingResponseCount()).isZero();
        assertThat(socket.awaitOutstandingResponses(1, TimeUnit.SECONDS)).isTrue();
        assertThat(recordedLatencyCount(recorder)).isZero();
    }

    @Test
    public void timesOutAndFailsOutstandingResponsesOnClose() throws Exception {
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(newRecorder());
        socket.onConnect(openSession());

        CompletableFuture<Void> response = socket.sendMsgAsync("2", new byte[]{1});

        assertThat(socket.awaitOutstandingResponses(50, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(socket.getOutstandingResponseCount()).isEqualTo(1);

        socket.onClose(1001, "closing");

        assertThatThrownBy(response::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IOException.class);
        assertThat(socket.getOutstandingResponseCount()).isZero();
        assertThat(socket.awaitOutstandingResponses(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void throwsWhenSessionIsNotOpen() throws Exception {
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(newRecorder());
        assertThatThrownBy(() -> socket.sendMsgAsync("3", new byte[]{1}))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");

        Session session = mock(Session.class);
        when(session.isOpen()).thenReturn(false);
        socket.onConnect(session);

        assertThatThrownBy(() -> socket.sendMsgAsync("3", new byte[]{1}))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");
        verify(session, never()).sendText(anyString(), any(Callback.class));
    }

    @Test
    public void removesPendingPublishWhenFrameSendFails() throws Exception {
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(newRecorder());
        Session session = mock(Session.class);
        when(session.isOpen()).thenReturn(true);
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.fail(new IOException("write failed"));
            return null;
        }).when(session).sendText(anyString(), any(Callback.class));
        socket.onConnect(session);

        assertThatThrownBy(() -> socket.sendMsgAsync("4", new byte[]{1}))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IOException.class);
        assertThat(socket.getOutstandingResponseCount()).isZero();
    }

    @Test
    public void ignoresUnknownContextAndMalformedResponse() throws Exception {
        Recorder recorder = newRecorder();
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(recorder);
        socket.onConnect(openSession());

        socket.onMessage("{\"result\":\"ok\",\"context\":\"missing\"}");
        socket.onMessage("{}");
        socket.onMessage("not-json");

        assertThat(socket.getOutstandingResponseCount()).isZero();
        assertThat(recordedLatencyCount(recorder)).isZero();
    }

    private static Recorder newRecorder() {
        return new Recorder(SimpleTestProducerSocket.MAX_LATENCY_MICROS,
                PerfClientUtils.LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS);
    }

    private static Session openSession() {
        Session session = mock(Session.class);
        when(session.isOpen()).thenReturn(true);
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.succeed();
            return null;
        }).when(session).sendText(anyString(), any(Callback.class));
        return session;
    }

    private static long recordedLatencyCount(Recorder recorder) {
        Histogram histogram = recorder.getIntervalHistogram();
        return histogram.getTotalCount();
    }
}
