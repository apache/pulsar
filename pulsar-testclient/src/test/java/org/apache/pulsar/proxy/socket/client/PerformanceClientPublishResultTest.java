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
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.testclient.PerfClientUtils;
import org.testng.annotations.Test;

public class PerformanceClientPublishResultTest {

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenProxyRejectsPublish() throws Exception {
        try (FakeProxyServer server = new FakeProxyServer(true, 0, true)) {
            PerformanceClient client = newClient(server, "-r", "10", "-time", "1");
            RunResult result = runCommand(client, server);

            assertThat(result.commandAlive).as("websocket-producer command finished").isFalse();
            assertThat(server.framesReceived.get()).isPositive();
            assertThat(result.exitCodes).containsExactly(1);
            assertThat(client.getMessagesFailed()).isPositive();
            assertThat(client.getTotalMessagesSent()).isZero();
        }
    }

    @Test(timeOut = 30000)
    public void waitsForDelayedPublishResponsesBeforeExit() throws Exception {
        try (FakeProxyServer server = new FakeProxyServer(false, 1500, true)) {
            PerformanceClient client = newClient(server, "-r", "10", "-time", "1");
            RunResult result = runCommand(client, server);

            assertThat(result.commandAlive).as("websocket-producer command finished").isFalse();
            assertThat(result.exitCodes).containsExactly(0);
            assertThat(result.framesAtExit).isPositive();
            assertThat(result.responsesAtExit).isEqualTo(result.framesAtExit);
            assertThat(client.getTotalMessagesSent()).isEqualTo(server.framesReceived.get());
            assertThat(client.getMessagesFailed()).isZero();
        }
    }

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenPublishResponseTimesOut() throws Exception {
        try (FakeProxyServer server = new FakeProxyServer(false, 0, false)) {
            PerformanceClient client = newClient(server, "-r", "10", "-time", "1");
            client.responseTimeoutMillis = 300;
            RunResult result = runCommand(client, server);

            assertThat(result.commandAlive).as("websocket-producer command finished").isFalse();
            assertThat(server.framesReceived.get()).isPositive();
            assertThat(result.exitCodes).containsExactly(1);
            assertThat(client.getMessagesFailed()).isPositive();
            assertThat(client.getTotalMessagesSent()).isZero();
        }
    }

    @Test(timeOut = 30000)
    public void messageLimitWaitsForResponsesAndExitsWithoutExtraSleep() throws Exception {
        try (FakeProxyServer server = new FakeProxyServer(false, 500, true)) {
            PerformanceClient client = newClient(server, "-m", "5", "-r", "100");
            RunResult result = runCommand(client, server);

            assertThat(result.commandAlive).as("websocket-producer command finished").isFalse();
            assertThat(result.exitCodes).containsExactly(0);
            assertThat(result.framesAtExit).isEqualTo(5);
            assertThat(result.responsesAtExit).isEqualTo(5);
            assertThat(client.getTotalMessagesSent()).isEqualTo(5);
            assertThat(result.elapsedMillis).isLessThan(12000);
        }
    }

    private static PerformanceClient newClient(FakeProxyServer server, String... modeArgs) {
        String[] args = new String[modeArgs.length + 3];
        args[0] = "-u";
        args[1] = "ws://127.0.0.1:" + server.port() + "/";
        System.arraycopy(modeArgs, 0, args, 2, modeArgs.length);
        args[args.length - 1] = "persistent://public/default/test";
        PerformanceClient client = new PerformanceClient();
        client.parse(args);
        return client;
    }

    private static RunResult runCommand(PerformanceClient client, FakeProxyServer server) throws Exception {
        List<Integer> exitCodes = new CopyOnWriteArrayList<>();
        AtomicInteger responsesAtExit = new AtomicInteger(-1);
        AtomicInteger framesAtExit = new AtomicInteger(-1);
        AtomicReference<Thread> commandThread = new AtomicReference<>();
        Thread command = new Thread(() -> {
            try {
                client.runPerformanceTest();
            } catch (InterruptedException expected) {
                // The exit procedure interrupts the reporting loop after recording the exit code.
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, "websocket-producer-publish-result-test");
        commandThread.set(command);
        long start = System.nanoTime();
        try {
            PerfClientUtils.setExitProcedure(code -> {
                exitCodes.add(code);
                responsesAtExit.set(server.responsesSent.get());
                framesAtExit.set(server.framesReceived.get());
                Thread running = commandThread.get();
                if (running != null) {
                    running.interrupt();
                }
            });
            command.start();
            command.join(20000);
        } finally {
            PerfClientUtils.setExitProcedure(System::exit);
            if (command.isAlive()) {
                command.interrupt();
            }
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        return new RunResult(exitCodes, command.isAlive(), elapsedMillis,
                responsesAtExit.get(), framesAtExit.get());
    }

    private static final class RunResult {
        private final List<Integer> exitCodes;
        private final boolean commandAlive;
        private final long elapsedMillis;
        private final int responsesAtExit;
        private final int framesAtExit;

        private RunResult(List<Integer> exitCodes, boolean commandAlive, long elapsedMillis,
                int responsesAtExit, int framesAtExit) {
            this.exitCodes = exitCodes;
            this.commandAlive = commandAlive;
            this.elapsedMillis = elapsedMillis;
            this.responsesAtExit = responsesAtExit;
            this.framesAtExit = framesAtExit;
        }
    }

    private static final class FakeProxyServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
            Thread thread = new Thread(r, "websocket-producer-fake-proxy");
            thread.setDaemon(true);
            return thread;
        });
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final AtomicInteger framesReceived = new AtomicInteger();
        private final AtomicInteger responsesSent = new AtomicInteger();
        private final boolean rejectPublishes;
        private final long responseDelayMillis;
        private final boolean sendResponses;

        FakeProxyServer(boolean rejectPublishes, long responseDelayMillis, boolean sendResponses)
                throws IOException {
            this.rejectPublishes = rejectPublishes;
            this.responseDelayMillis = responseDelayMillis;
            this.sendResponses = sendResponses;
            this.serverSocket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
            executor.submit(this::acceptLoop);
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private void acceptLoop() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket socket = serverSocket.accept();
                    sockets.add(socket);
                    executor.submit(() -> handle(socket));
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void handle(Socket socket) {
            try {
                String key = readHandshake(socket);
                if (key == null) {
                    return;
                }
                String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                                .getBytes(StandardCharsets.ISO_8859_1)));
                OutputStream output = socket.getOutputStream();
                synchronized (socket) {
                    output.write(("HTTP/1.1 101 Switching Protocols\r\n"
                            + "Upgrade: websocket\r\n"
                            + "Connection: Upgrade\r\n"
                            + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n")
                            .getBytes(StandardCharsets.ISO_8859_1));
                    output.flush();
                }
                DataInputStream input = new DataInputStream(socket.getInputStream());
                while (!socket.isClosed()) {
                    int first = input.read();
                    if (first < 0) {
                        return;
                    }
                    int second = input.readUnsignedByte();
                    long length = second & 0x7F;
                    if (length == 126) {
                        length = input.readUnsignedShort();
                    } else if (length == 127) {
                        length = input.readLong();
                    }
                    if (length < 0 || length > 1 << 20) {
                        return;
                    }
                    byte[] mask = null;
                    if ((second & 0x80) != 0) {
                        mask = new byte[4];
                        input.readFully(mask);
                    }
                    byte[] payload = new byte[(int) length];
                    input.readFully(payload);
                    if (mask != null) {
                        for (int i = 0; i < payload.length; i++) {
                            payload[i] ^= mask[i % 4];
                        }
                    }
                    int opcode = first & 0x0F;
                    if (opcode == 0x1) {
                        framesReceived.incrementAndGet();
                        if (!sendResponses) {
                            continue;
                        }
                        String context = contextOf(new String(payload, StandardCharsets.UTF_8));
                        String response = rejectPublishes
                                ? "{\"result\":\"send-error:8\",\"errorMsg\":\"broker failed\",\"context\":\""
                                        + context + "\"}"
                                : "{\"result\":\"ok\",\"messageId\":\"1\",\"context\":\"" + context + "\"}";
                        if (responseDelayMillis > 0) {
                            executor.submit(() -> {
                                try {
                                    Thread.sleep(responseDelayMillis);
                                    sendText(socket, output, response);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
                        } else {
                            sendText(socket, output, response);
                        }
                    } else if (opcode == 0x8) {
                        return;
                    }
                }
            } catch (Exception e) {
                // The test closes the server and sockets when it finishes.
            }
        }

        private void sendText(Socket socket, OutputStream output, String response) {
            try {
                byte[] payload = response.getBytes(StandardCharsets.UTF_8);
                ByteArrayOutputStream frame = new ByteArrayOutputStream();
                frame.write(0x81);
                if (payload.length < 126) {
                    frame.write(payload.length);
                } else if (payload.length <= 0xFFFF) {
                    frame.write(126);
                    frame.write(payload.length >> 8);
                    frame.write(payload.length);
                } else {
                    frame.write(127);
                    for (int i = 7; i >= 0; i--) {
                        frame.write((int) ((long) payload.length >> (8 * i)));
                    }
                }
                frame.write(payload);
                synchronized (socket) {
                    responsesSent.incrementAndGet();
                    try {
                        output.write(frame.toByteArray());
                        output.flush();
                    } catch (IOException e) {
                        responsesSent.decrementAndGet();
                        throw e;
                    }
                }
            } catch (IOException e) {
                // The connection closed while a delayed response was pending.
            }
        }

        private static String contextOf(String message) {
            JsonObject json = JsonParser.parseString(message).getAsJsonObject();
            return json.get("context").getAsString();
        }

        private static String readHandshake(Socket socket) throws IOException {
            InputStream input = socket.getInputStream();
            ByteArrayOutputStream header = new ByteArrayOutputStream();
            while (true) {
                int b = input.read();
                if (b < 0) {
                    return null;
                }
                header.write(b);
                byte[] bytes = header.toByteArray();
                int n = bytes.length;
                if (n >= 4 && bytes[n - 4] == '\r' && bytes[n - 3] == '\n'
                        && bytes[n - 2] == '\r' && bytes[n - 1] == '\n') {
                    break;
                }
            }
            for (String line : header.toString(StandardCharsets.ISO_8859_1).split("\r\n")) {
                if (line.toLowerCase(Locale.ROOT).startsWith("sec-websocket-key:")) {
                    return line.substring(line.indexOf(':') + 1).trim();
                }
            }
            return null;
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            executor.shutdownNow();
        }
    }
}
