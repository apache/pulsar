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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.cli.AbstractCmdConsume.ConsumerSocket;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.client.ClientUpgradeRequest;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class WebSocketMessageOutputTest {
    private static final String MESSAGE = """
            {"messageId":"AQ==","payload":"SGVsbG8=","key":"k","properties":{"a":"b"},
             "publishTime":"2026-01-01T00:00:00Z","eventTime":"2025-12-31T23:59:00Z","redeliveryCount":2}
            """;

    @Test
    public void testRawReceiveAndAcknowledgment() throws Exception {
        Session session = mock(Session.class);
        ConsumerSocket socket = new ConsumerSocket(new CompletableFuture<>());
        socket.onConnect(session);
        socket.onMessage(MESSAGE);
        verify(session).sendText("{\"messageId\":\"AQ==\"}", Callback.NOOP);
        assertThat(socket.receive(0, TimeUnit.SECONDS)).isEqualTo(MESSAGE);
        assertThat(socket.receive(0, TimeUnit.SECONDS)).isNull();
    }

    @DataProvider
    public Object[][] commands() {
        return new Object[][] {
            {"ws://localhost:8080", List.of("consume", "-s", "sub")},
            {"wss://localhost:8443", List.of("read")}
        };
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testText(String url, List<String> command) {
        assertThat(run(url, command, List.of(MESSAGE)))
                .contains(AbstractCmdConsume.MESSAGE_BOUNDARY, "publishTime:[2026-01-01T00:00:00Z]",
                        "eventTime:[2025-12-31T23:59:00Z]", "key:[k]", "properties:[a=b]", "content:Hello")
                .doesNotContain("SGVsbG8=", "AQ==", "redelivery-count");
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testHex(String url, List<String> command) {
        assertThat(run(url, command, List.of(MESSAGE), "--hex"))
                .contains("48 65 6C 6C 6F").doesNotContain("SGVsbG8=", "AQ==");
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testMetadata(String url, List<String> command) {
        assertThat(run(url, command, List.of(MESSAGE), "--print-metadata"))
                .contains("content:Hello", "message-id:AQ==", "redelivery-count:2").doesNotContain("SGVsbG8=");
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testHideContent(String url, List<String> command) {
        assertThat(run(url, command, List.of(MESSAGE), "--hide-content", "--hex", "--print-metadata"))
                .doesNotContain(AbstractCmdConsume.MESSAGE_BOUNDARY, "Hello", "SGVsbG8=", "48 65", "AQ==", "key:[k]");
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testHiddenProgress(String url, List<String> command) {
        String output = run(url, command, Collections.nCopies(1000, MESSAGE), "--hide-content");
        assertThat(output.lines().filter(line -> line.startsWith("Received ")))
                .containsExactly("Received 1000 messages");
        assertThat(output).doesNotContain("SGVsbG8=", "Hello", "AQ==");
    }

    @Test(dataProvider = "commands", timeOut = 30000)
    public void testPayloadEdgeCases(String url, List<String> command) {
        List<String> frames = List.of(
                "{\"messageId\":\"Ag==\",\"payload\":\"\"}",
                "{\"messageId\":\"Aw==\"}",
                "{\"messageId\":\"BA==\",\"payload\":null}",
                "{\"messageId\":\"BQ==\",\"payload\":\"?\"}",
                "{\"messageId\":\"Bg==\",\"payload\":{}}",
                MESSAGE);
        assertThat(run(url, command, frames, "--hex", "--print-metadata"))
                .containsSubsequence("content:, message-id:Ag==", "content:null, message-id:Aw==",
                        "content:null, message-id:BA==", "content:<invalid Base64>, message-id:BQ==",
                        "content:<invalid Base64>, message-id:Bg==", "48 65 6C 6C 6F")
                .doesNotContain("\"payload\"");
    }

    private static String run(String url, List<String> command, List<String> frames, String... options) {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", url);
        PulsarClientTool tool = new PulsarClientTool(properties);
        List<String> args = new ArrayList<>(command);
        args.addAll(List.of(options));
        args.addAll(List.of("-n", Integer.toString(frames.size()), "persistent://public/default/test"));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream original = System.out;
        Session session = mock(Session.class);
        try (PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
             var ignored = mockConstruction(WebSocketClient.class, (client, context) -> {
                 when(client.connect(any(ConsumerSocket.class), any(ClientUpgradeRequest.class)))
                         .thenAnswer(invocation -> {
                             ConsumerSocket socket = invocation.getArgument(0);
                             socket.onConnect(session);
                             for (String frame : frames) {
                                 socket.onMessage(frame);
                             }
                             socket.onClose(1000, "done");
                             return CompletableFuture.completedFuture(session);
                         });
             })) {
            System.setOut(out);
            assertThat(tool.run(args.toArray(String[]::new))).isZero();
        } finally {
            System.setOut(original);
        }
        verify(session, times(frames.size())).sendText(any(), eq(Callback.NOOP));
        return output.toString(StandardCharsets.UTF_8);
    }
}
