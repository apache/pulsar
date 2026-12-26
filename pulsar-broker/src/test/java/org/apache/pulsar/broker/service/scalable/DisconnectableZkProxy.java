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
package org.apache.pulsar.broker.service.scalable;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A TCP proxy in front of a ZooKeeper server. It disconnects the clients that connect through it, while the
 * server keeps running for the others: a client that reconnects in time keeps its session.
 */
class DisconnectableZkProxy implements AutoCloseable {

    private final ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final int serverPort;
    private boolean disconnected;

    DisconnectableZkProxy(String connectionString) throws IOException {
        serverPort = Integer.parseInt(connectionString.substring(connectionString.lastIndexOf(':') + 1));
        Thread.ofVirtual().name("zk-proxy-acceptor").start(this::acceptConnections);
    }

    String getConnectionString() {
        return serverSocket.getInetAddress().getHostAddress() + ":" + serverSocket.getLocalPort();
    }

    /** Close the connections, and every new one until {@link #reconnect()}. */
    synchronized void disconnect() {
        disconnected = true;
        sockets.forEach(DisconnectableZkProxy::closeQuietly);
    }

    synchronized void reconnect() {
        disconnected = false;
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
        disconnect();
    }

    private void acceptConnections() {
        while (true) {
            Socket client;
            try {
                client = serverSocket.accept();
            } catch (IOException e) {
                // Closed
                return;
            }
            try {
                connect(client);
            } catch (IOException e) {
                closeQuietly(client);
            }
        }
    }

    // Under the lock of disconnect(), so that no connection outlives it
    private synchronized void connect(Socket client) throws IOException {
        if (disconnected) {
            client.close();
            return;
        }
        Socket server = new Socket(InetAddress.getLoopbackAddress(), serverPort);
        client.setTcpNoDelay(true);
        server.setTcpNoDelay(true);
        sockets.add(client);
        sockets.add(server);
        Thread.ofVirtual().name("zk-proxy").start(() -> forward(client, server));
        Thread.ofVirtual().name("zk-proxy").start(() -> forward(server, client));
    }

    private void forward(Socket from, Socket to) {
        try (from; to) {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException e) {
            // Either side closed the connection: closing both passes it on
        } finally {
            sockets.remove(from);
            sockets.remove(to);
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // Ignored
        }
    }
}
