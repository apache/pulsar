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
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.testclient.PerfClientUtils;
import org.apache.pulsar.testclient.PulsarPerfTestTool;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The {@code websocket-producer} command must exit with a nonzero code when it cannot authenticate,
 * start, connect or send, rather than ending as a successful empty run.
 */
public class PerformanceClientExitCodeTest {

    private Path confFile;
    private final List<Integer> exitCodes = new CopyOnWriteArrayList<>();
    private final AtomicReference<Thread> commandThread = new AtomicReference<>();
    private final AtomicReference<Throwable> commandError = new AtomicReference<>();

    @BeforeMethod
    public void setup() throws IOException {
        confFile = Files.createTempFile("pulsar-perf", ".conf");
        exitCodes.clear();
        commandThread.set(null);
        commandError.set(null);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws IOException {
        PerfClientUtils.setExitProcedure(System::exit);
        Files.deleteIfExists(confFile);
    }

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenConnectFails() throws Exception {
        int unusedPort = unusedPort();
        assertExitCode(1, "websocket-producer", "-u", "ws://127.0.0.1:" + unusedPort + "/",
                "persistent://public/default/t");
    }

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenStartupFails() throws Exception {
        assertExitCode(1, "websocket-producer", "-u", "ws:///", "persistent://public/default/t");
    }

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenAuthenticationFails() throws Exception {
        int unusedPort = unusedPort();
        assertExitCode(1, "websocket-producer", "-u", "ws://127.0.0.1:" + unusedPort + "/",
                "--auth-plugin", "no.such.Plugin", "--auth-params", "a:b", "persistent://public/default/t");
    }

    @Test(timeOut = 30000)
    public void exitsNonZeroWhenSendThreadFails() throws Exception {
        try (HandshakeServer server = new HandshakeServer()) {
            Thread command = new Thread(() -> {
                try {
                    PulsarPerfTestTool.main(new String[] {
                            confFile.toString(), "websocket-producer", "-u", "ws://127.0.0.1:" + server.port() + "/",
                            "-r", "0", "persistent://public/default/t"
                    });
                } catch (Throwable t) {
                    commandError.set(t);
                }
            }, "websocket-producer-exit-test");
            PerfClientUtils.setExitProcedure(code -> {
                exitCodes.add(code);
                Thread running = commandThread.get();
                if (running != null) {
                    running.interrupt();
                }
            });
            commandThread.set(command);
            command.start();
            command.join(25000);

            assertThat(command.isAlive()).as("websocket-producer command finished").isFalse();
            assertThat(commandError.get()).isNull();
            assertThat(exitCodes).isNotEmpty();
            assertThat(exitCodes).as("exit codes requested by websocket-producer").containsOnly(1);
        }
    }

    private void assertExitCode(int expected, String... commandArgs) throws Exception {
        Thread command = new Thread(() -> {
            try {
                List<String> args = new ArrayList<>();
                args.add(confFile.toString());
                args.addAll(Arrays.asList(commandArgs));
                PulsarPerfTestTool.main(args.toArray(new String[0]));
            } catch (Throwable t) {
                commandError.set(t);
            }
        }, "websocket-producer-exit-test");
        PerfClientUtils.setExitProcedure(code -> {
            exitCodes.add(code);
            Thread running = commandThread.get();
            if (running != null) {
                running.interrupt();
            }
        });
        commandThread.set(command);
        command.start();
        command.join(25000);

        assertThat(command.isAlive()).as("websocket-producer command finished").isFalse();
        assertThat(commandError.get()).isNull();
        assertThat(exitCodes).isNotEmpty();
        assertThat(exitCodes).as("exit codes requested by websocket-producer").containsOnly(expected);
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return socket.getLocalPort();
        }
    }

    /** Accepts one WebSocket handshake and keeps the connection open so the send loop can start. */
    private static final class HandshakeServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final CountDownLatch connected = new CountDownLatch(1);
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();

        HandshakeServer() throws IOException {
            serverSocket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
            executor.submit(this::serve);
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private void serve() {
            try (Socket socket = serverSocket.accept()) {
                sockets.add(socket);
                String key = readWebSocketKey(socket);
                if (key == null) {
                    return;
                }
                String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                                .getBytes(StandardCharsets.ISO_8859_1)));
                OutputStream out = socket.getOutputStream();
                out.write(("HTTP/1.1 101 Switching Protocols\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n")
                        .getBytes(StandardCharsets.ISO_8859_1));
                out.flush();
                connected.countDown();
                while (!socket.isClosed() && socket.getInputStream().read() != -1) {
                    // Keep the connection open until the test finishes.
                }
            } catch (Exception e) {
                // The socket is closed by the test when it finishes.
            }
        }

        private static String readWebSocketKey(Socket socket) throws IOException {
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            String line;
            while ((line = reader.readLine()) != null && !line.isEmpty()) {
                if (line.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, 18)) {
                    return line.substring(18).trim();
                }
            }
            return null;
        }

        @Override
        public void close() throws Exception {
            connected.await(5, TimeUnit.SECONDS);
            serverSocket.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            executor.shutdownNow();
        }
    }
}
