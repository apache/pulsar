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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * {@code pulsar-client consume} and {@code read} over WebSocket must stop once the server closes the
 * session and every message it sent has been consumed.
 */
public class WebSocketConsumeReadCloseTest {

    @DataProvider
    public static Object[][] cases() {
        List<Object[]> cases = new ArrayList<>();
        for (String command : List.of("consume", "read")) {
            cases.add(new Object[]{command, 3, 10, -1, 3});
            cases.add(new Object[]{command, 10, 10, 0, 10});
            cases.add(new Object[]{command, 3, 0, 0, 3});
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "cases")
    public void testSessionCloseEndsCommand(String command, int sentMessages, int requestedMessages,
                                            int expectedExitCode, int expectedConsumedMessages)
            throws Exception {
        try (MinimalWebSocketServer server = new MinimalWebSocketServer(sentMessages)) {
            Properties properties = new Properties();
            properties.setProperty("serviceUrl", "ws://127.0.0.1:" + server.port() + "/");
            PulsarClientTool tool = new PulsarClientTool(properties);

            List<String> args = new ArrayList<>();
            args.add(command);
            if ("consume".equals(command)) {
                args.add("-s");
                args.add("sub");
            }
            args.add("-n");
            args.add(String.valueOf(requestedMessages));
            args.add("persistent://public/default/test");

            AtomicInteger exitCode = new AtomicInteger(Integer.MIN_VALUE);
            Thread commandThread = new Thread(() -> exitCode.set(tool.run(args.toArray(String[]::new))));
            PrintStream originalOut = System.out;
            ByteArrayOutputStream captured = new ByteArrayOutputStream();
            boolean timedOut;
            try (PrintStream capture = new PrintStream(captured, true, UTF_8)) {
                System.setOut(capture);
                commandThread.start();
                commandThread.join(TimeUnit.SECONDS.toMillis(10));
                timedOut = commandThread.isAlive();
                if (timedOut) {
                    commandThread.interrupt();
                    commandThread.join(TimeUnit.SECONDS.toMillis(5));
                }
            } finally {
                System.setOut(originalOut);
            }
            byte[] output = captured.toByteArray();

            assertThat(timedOut).as("command did not end after session close").isFalse();
            assertThat(exitCode.get()).isEqualTo(expectedExitCode);
            String stdout = new String(output, UTF_8);
            for (int i = 0; i < expectedConsumedMessages; i++) {
                assertThat(stdout).contains("\"messageId\":\"msg-" + i + "\"");
            }
            if (expectedConsumedMessages < sentMessages) {
                assertThat(stdout).doesNotContain("\"messageId\":\"msg-" + expectedConsumedMessages + "\"");
            }
        }
    }

    /** Minimal WebSocket server: sends a fixed number of text frames, then closes with status 1000. */
    private static final class MinimalWebSocketServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final Socket[] accepted = new Socket[1];
        private final Thread thread;

        MinimalWebSocketServer(int messages) throws Exception {
            serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            thread = new Thread(() -> serve(messages));
            thread.setDaemon(true);
            thread.start();
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private void serve(int messages) {
            try (Socket socket = serverSocket.accept()) {
                accepted[0] = socket;
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                String key = readUpgradeRequest(in);
                Base64.Encoder base64 = Base64.getEncoder();
                String accept = base64.encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(UTF_8)));
                out.write(("HTTP/1.1 101 Switching Protocols\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(UTF_8));
                out.flush();
                for (int i = 0; i < messages; i++) {
                    sendFrame(out, 0x1, ("{\"messageId\":\"msg-" + i + "\"}").getBytes(UTF_8));
                }
                sendFrame(out, 0x8, new byte[]{(byte) 0x03, (byte) 0xE8});
                // Wait for the client's close frame before dropping the connection.
                socket.setSoTimeout(2000);
                try {
                    while (in.read() != -1) {
                        // drain the client's acknowledgements and close frame
                    }
                } catch (SocketTimeoutException ignored) {
                    // client stopped reading after the close
                }
            } catch (Exception ignored) {
                // test server is closed at the end of each case
            }
        }

        private static String readUpgradeRequest(InputStream in) throws IOException {
            ByteArrayOutputStream header = new ByteArrayOutputStream();
            int matched = 0;
            while (matched < 4) {
                int b = in.read();
                if (b == -1) {
                    throw new IOException("connection closed during WebSocket upgrade");
                }
                header.write(b);
                matched = (b == (matched % 2 == 0 ? '\r' : '\n')) ? matched + 1 : 0;
            }
            String text = header.toString(UTF_8);
            for (String line : text.split("\r\n")) {
                if (line.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, "Sec-WebSocket-Key:".length())) {
                    return line.substring("Sec-WebSocket-Key:".length()).trim();
                }
            }
            throw new IOException("missing Sec-WebSocket-Key header");
        }

        private static void sendFrame(OutputStream out, int opcode, byte[] payload) throws IOException {
            out.write(0x80 | opcode);
            if (payload.length < 126) {
                out.write(payload.length);
            } else {
                out.write(126);
                out.write((payload.length >>> 8) & 0xFF);
                out.write(payload.length & 0xFF);
            }
            out.write(payload);
            out.flush();
        }

        @Override
        public void close() throws Exception {
            serverSocket.close();
            Socket socket = accepted[0];
            if (socket != null) {
                socket.close();
            }
            thread.join(TimeUnit.SECONDS.toMillis(5));
        }
    }
}
