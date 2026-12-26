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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.HdrHistogram.Recorder;
import org.apache.pulsar.testclient.PerfClientUtils;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.testng.annotations.Test;

public class PerformanceClientClosedSessionTest {

    @Test(timeOut = 5000)
    public void sendMsgFailsWhenSessionIsNotOpen() throws Exception {
        Recorder recorder = new Recorder(SimpleTestProducerSocket.MAX_LATENCY_MICROS,
                PerfClientUtils.LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS);
        SimpleTestProducerSocket socket = new SimpleTestProducerSocket(recorder);

        assertThatThrownBy(() -> socket.sendMsg("0", new byte[]{1}))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");

        Session session = mock(Session.class);
        when(session.isOpen()).thenReturn(false);
        socket.onConnect(session);

        assertThatThrownBy(() -> socket.sendMsg("0", new byte[]{1}))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");
        verify(session, never()).sendText(anyString(), any(Callback.class));
    }

    @Test(timeOut = 30000)
    public void stopsCountingAndExitsNonZeroWhenSessionCloses() throws Exception {
        List<Integer> exitCodes = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> commandThread = new AtomicReference<>();
        try (ClosingServer server = new ClosingServer(3)) {
            PerformanceClient client = new PerformanceClient();
            client.parse(new String[] {
                    "-u", "ws://127.0.0.1:" + server.port() + "/",
                    "-r", "10", "-m", "6", "persistent://public/default/test"
            });
            Thread command = new Thread(() -> {
                try {
                    client.runPerformanceTest();
                } catch (InterruptedException expected) {
                    // The exit procedure interrupts the stats loop after recording the exit code.
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }, "websocket-producer-closed-session-test");
            PerfClientUtils.setExitProcedure(code -> {
                exitCodes.add(code);
                Thread running = commandThread.get();
                if (running != null) {
                    running.interrupt();
                }
                // Stop the send loop as System.exit would in a real command run.
                Thread.currentThread().interrupt();
            });
            commandThread.set(command);
            command.start();
            command.join(20000);

            assertThat(command.isAlive()).as("websocket-producer command finished").isFalse();
            assertThat(server.received()).isEqualTo(3);
            assertThat(client.getTotalMessagesSent()).isEqualTo(3);
            assertThat(exitCodes).containsExactly(1);
        } finally {
            PerfClientUtils.setExitProcedure(System::exit);
        }
    }

    /** Accepts one WebSocket connection, counts text messages and closes with status 1001. */
    private static final class ClosingServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread thread = new Thread(r, "websocket-producer-closed-session-server");
            thread.setDaemon(true);
            return thread;
        });
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final AtomicInteger received = new AtomicInteger();
        private final int messagesBeforeClose;

        ClosingServer(int messagesBeforeClose) throws IOException {
            this.messagesBeforeClose = messagesBeforeClose;
            this.serverSocket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
            executor.submit(this::serve);
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        int received() {
            return received.get();
        }

        private void serve() {
            try {
                while (!serverSocket.isClosed()) {
                    Socket socket = serverSocket.accept();
                    sockets.add(socket);
                    handle(socket);
                }
            } catch (Exception e) {
                // The server socket is closed by the test when it finishes.
            }
        }

        private void handle(Socket socket) throws Exception {
            String key = readHandshake(socket);
            if (key == null) {
                return;
            }
            String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                    .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                            .getBytes(StandardCharsets.ISO_8859_1)));
            OutputStream output = socket.getOutputStream();
            output.write(("HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n")
                    .getBytes(StandardCharsets.ISO_8859_1));
            output.flush();

            DataInputStream input = new DataInputStream(socket.getInputStream());
            while (true) {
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
                if ((second & 0x80) != 0) {
                    input.skipNBytes(4);
                }
                input.skipNBytes(length);

                int opcode = first & 0x0F;
                if (opcode == 0x1 && received.incrementAndGet() == messagesBeforeClose) {
                    output.write(new byte[]{(byte) 0x88, 0x02, 0x03, (byte) 0xE9});
                    output.flush();
                } else if (opcode == 0x8) {
                    return;
                }
            }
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
