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
package org.apache.pulsar.client.api;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import java.util.concurrent.TimeUnit;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A broker with its default TLS configuration negotiates the hybrid post-quantum key exchange
 * {@code X25519MLKEM768} (TLS 1.3) on both TLS listeners: the binary protocol port and the HTTPS web service port.
 *
 * <p>The probe is a native TLS 1.3 client restricted to a single key-exchange group, so a completed handshake
 * proves the broker accepted that group, and a refused one proves the probe does restrict the group (the negative
 * control). The negotiated group cannot be read back through {@code SSLEngine}/{@code SSLSession}, which is why the
 * test asserts by enforcement.
 */
@Test(groups = "broker-api")
public class PostQuantumTlsTest extends TlsProducerConsumerBase {

    private static final String HYBRID = "X25519MLKEM768";
    private static final String CLASSICAL = "x25519";

    private EventLoopGroup eventLoop;

    @BeforeClass(alwaysRun = true)
    public void startEventLoop() {
        eventLoop = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    }

    @AfterClass(alwaysRun = true)
    public void stopEventLoop() {
        if (eventLoop != null) {
            eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        }
    }

    @Override
    protected void internalSetUpForBroker() {
        super.internalSetUpForBroker();
        // The probe is not a Pulsar client and carries no client certificate.
        conf.setTlsRequireTrustedClientCertOnConnect(false);
    }

    @Test
    public void binaryListenerAcceptsHybridOnlyClient() throws Exception {
        int port = pulsar.getBrokerListenPortTls().orElseThrow();
        assertTrue(handshakes(port, HYBRID), "the binary TLS listener should negotiate " + HYBRID);
    }

    @Test
    public void webServiceAcceptsHybridOnlyClient() throws Exception {
        int port = pulsar.getListenPortHTTPS().orElseThrow();
        assertTrue(handshakes(port, HYBRID), "the HTTPS listener should negotiate " + HYBRID);
    }

    @Test
    public void listenersStillServeClassicalOnlyClients() throws Exception {
        assertTrue(handshakes(pulsar.getBrokerListenPortTls().orElseThrow(), CLASSICAL));
        assertTrue(handshakes(pulsar.getListenPortHTTPS().orElseThrow(), CLASSICAL));
    }

    /** Control: a probe offering no group the broker supports is refused, so a pass above is meaningful. */
    @Test
    public void probeWithAnUnsupportedGroupIsRefused() throws Exception {
        assertFalse(handshakes(pulsar.getBrokerListenPortTls().orElseThrow(), "secp521r1_not_a_group"));
    }

    /** Whether a TLS 1.3 handshake offering only {@code group} completes against the local broker port. */
    private boolean handshakes(int port, String group) throws Exception {
        if (!OpenSsl.isAvailable()) {
            throw new SkipException("Native OpenSSL (netty-tcnative) is not available in this environment");
        }
        SslContext context;
        try {
            context = SslContextBuilder.forClient()
                    .sslProvider(SslProvider.OPENSSL)
                    .trustManager(InsecureTrustManagerFactory.INSTANCE)
                    .protocols("TLSv1.3")
                    .option(OpenSslContextOption.GROUPS, new String[] {group})
                    .build();
        } catch (Exception e) {
            // An unknown group name is rejected when the context is built.
            return false;
        }
        Channel channel = new Bootstrap()
                .group(eventLoop)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<Channel>() {
                    @Override
                    protected void initChannel(Channel ch) {
                        ch.pipeline().addLast(context.newHandler(ch.alloc(), "localhost", port));
                    }
                })
                .connect("localhost", port)
                .sync()
                .channel();
        try {
            return channel.pipeline().get(SslHandler.class).handshakeFuture()
                    .await(10, TimeUnit.SECONDS) && channel.pipeline().get(SslHandler.class)
                    .handshakeFuture().isSuccess();
        } finally {
            channel.close().sync();
        }
    }
}
