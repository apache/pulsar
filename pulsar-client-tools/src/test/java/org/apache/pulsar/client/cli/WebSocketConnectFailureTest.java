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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The WebSocket commands must fail and exit with a nonzero code when the connection cannot be
 * established, rather than waiting forever for a session that will never open.
 */
public class WebSocketConnectFailureTest {

    private static final String TOPIC = "persistent://public/default/websocket-connect-failure";
    private static final long COMMAND_TIMEOUT_SECONDS = 5;

    @DataProvider(name = "webSocketCommands")
    public static Object[][] webSocketCommands() {
        return new Object[][]{
                {"produce", new String[]{"produce", "-m", "hello", TOPIC}},
                {"consume", new String[]{"consume", "-s", "sub", "-n", "1", TOPIC}},
                {"read", new String[]{"read", "-n", "1", TOPIC}},
        };
    }

    @Test(dataProvider = "webSocketCommands")
    public void testConnectionRefusedFailsCommand(String command, String[] args) throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closedPort = socket.getLocalPort();
        }
        assertCommandFails(command, "ws://127.0.0.1:" + closedPort + "/", args);
    }

    @Test(dataProvider = "webSocketCommands")
    public void testRejectedUpgradeFailsCommand(String command, String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread acceptor = new Thread(() -> serveUnauthorized(server), "rejecting-websocket-server");
            acceptor.setDaemon(true);
            acceptor.start();
            try {
                assertCommandFails(command, "ws://127.0.0.1:" + server.getLocalPort() + "/", args);
            } finally {
                server.close();
                acceptor.join(TimeUnit.SECONDS.toMillis(5));
            }
        }
    }

    private static void serveUnauthorized(ServerSocket server) {
        while (!server.isClosed()) {
            try (Socket socket = server.accept()) {
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                String line;
                while ((line = reader.readLine()) != null && !line.isEmpty()) {
                    // Read the request headers before answering the upgrade request.
                }
                OutputStream out = socket.getOutputStream();
                out.write(("HTTP/1.1 401 Unauthorized\r\n"
                        + "Content-Length: 0\r\n"
                        + "Connection: close\r\n"
                        + "\r\n").getBytes(StandardCharsets.US_ASCII));
                out.flush();
            } catch (IOException e) {
                // The server is closed after the test.
                return;
            }
        }
    }

    private static void assertCommandFails(String commandName, String serviceUrl, String[] args) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", serviceUrl);
        PulsarClientTool tool = new PulsarClientTool(properties);

        AtomicInteger exitCode = new AtomicInteger(Integer.MIN_VALUE);
        Thread command = new Thread(() -> exitCode.set(tool.run(args)), "pulsar-client-" + commandName);
        command.setDaemon(true);
        command.start();
        try {
            command.join(TimeUnit.SECONDS.toMillis(COMMAND_TIMEOUT_SECONDS));
            assertFalse(command.isAlive(), commandName + " command did not exit after the WebSocket connection failed");
            assertEquals(exitCode.get(), -1, commandName + " command exit code");
        } finally {
            if (command.isAlive()) {
                command.interrupt();
            }
            command.join(TimeUnit.SECONDS.toMillis(COMMAND_TIMEOUT_SECONDS));
        }
    }
}
