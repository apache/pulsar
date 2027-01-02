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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslProvider;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsEndpoint;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPurpose;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PulsarChannelInitializerTest {

    private static final int PORT = 6651;

    @DataProvider
    public Object[][] peerAddresses() throws Exception {
        byte[] loopback = {127, 0, 0, 1};
        return new Object[][]{
                // Resolved from an IP address: has no host name
                {new InetSocketAddress(InetAddress.getByAddress(loopback), PORT), "127.0.0.1"},
                // Resolved from a host name
                {new InetSocketAddress(InetAddress.getByAddress("broker.example.com", loopback), PORT),
                        "broker.example.com"},
                // Unresolved, as used with the SNI proxy protocol
                {InetSocketAddress.createUnresolved("broker.example.com", PORT), "broker.example.com"},
                {InetSocketAddress.createUnresolved("127.0.0.1", PORT), "127.0.0.1"},
        };
    }

    @Test(dataProvider = "peerAddresses")
    public void testInitTlsUsesHostStringAsPeerHost(InetSocketAddress peerAddress, String expectedHost)
            throws Exception {
        InetSocketAddress address = spy(peerAddress);
        SslContext sslContext = SslContextBuilder.forClient().sslProvider(SslProvider.JDK).build();
        TlsHandle<SslContext> handle = mock();
        when(handle.get()).thenReturn(sslContext);
        PulsarTlsFactory tlsFactory = mock();
        when(tlsFactory.createInstance(eq(TlsPurpose.CLIENT_DEFAULT), any(TlsEndpoint.class), eq(SslContext.class)))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(handle)));
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setUseTls(true);
        conf.setTlsFactory(tlsFactory);
        PulsarChannelInitializer initializer = new PulsarChannelInitializer(conf, () -> null, null);

        EmbeddedChannel channel = new EmbeddedChannel();
        try {
            CompletableFuture<Channel> future = initializer.initTls(channel, address);
            channel.runPendingTasks();
            assertThat(future).isCompletedWithValue(channel);

            SslHandler sslHandler = (SslHandler) channel.pipeline().get(PulsarChannelInitializer.TLS_HANDLER);
            assertThat(sslHandler.engine().getPeerHost()).isEqualTo(expectedHost);
            assertThat(sslHandler.engine().getPeerPort()).isEqualTo(PORT);
            verify(tlsFactory).createInstance(TlsPurpose.CLIENT_DEFAULT, new TlsEndpoint(expectedHost, PORT),
                    SslContext.class);
            // getHostName() does a reverse lookup when the address has no host name
            verify(address, never()).getHostName();
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
