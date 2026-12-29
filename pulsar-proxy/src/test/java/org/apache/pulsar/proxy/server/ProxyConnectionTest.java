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
package org.apache.pulsar.proxy.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.haproxy.HAProxyCommand;
import io.netty.handler.codec.haproxy.HAProxyMessage;
import io.netty.handler.codec.haproxy.HAProxyProtocolVersion;
import io.netty.handler.codec.haproxy.HAProxyProxiedProtocol;
import io.netty.handler.codec.haproxy.HAProxyTLV;
import io.netty.util.ReferenceCountUtil;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.testng.annotations.Test;

public class ProxyConnectionTest {

    @Test
    public void testMatchesHostAndPort() {
        assertTrue(ProxyConnection
                .matchesHostAndPort("pulsar://", "pulsar://1.2.3.4:6650", "1.2.3.4:6650"));
        assertTrue(ProxyConnection
                .matchesHostAndPort("pulsar+ssl://", "pulsar+ssl://1.2.3.4:6650", "1.2.3.4:6650"));
        assertFalse(ProxyConnection
                .matchesHostAndPort("pulsar://", "pulsar://1.2.3.4:12345", "5.6.7.8:1234"));
        assertFalse(ProxyConnection
                .matchesHostAndPort("pulsar://", "pulsar://1.2.3.4:12345", "1.2.3.4:1234"));
    }
    @Test
    public void testCreateClientConfiguration() {
        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setTlsEnabledWithBroker(true);
        String proxyUrlTls = "pulsar+ssl://proxy:6651";
        String proxyUrl = "pulsar://proxy:6650";

        ProxyService proxyService = mock(ProxyService.class);
        doReturn(proxyConfiguration).when(proxyService).getConfiguration();
        doReturn(proxyUrlTls).when(proxyService).getServiceUrlTls();
        doReturn(proxyUrl).when(proxyService).getServiceUrl();

        ProxyConnection proxyConnection = new ProxyConnection(proxyService, null);
        ClientConfigurationData clientConfiguration = proxyConnection.createClientConfiguration();
        assertEquals(clientConfiguration.getServiceUrl(), proxyUrlTls);

        proxyConfiguration.setTlsEnabledWithBroker(false);
        clientConfiguration = proxyConnection.createClientConfiguration();
        assertEquals(clientConfiguration.getServiceUrl(), proxyUrl);
    }

    @Test
    public void testBrokerClientOperationTimeout() {
        var config = new ProxyConfiguration();
        var service = mock(ProxyService.class);
        doReturn(config).when(service).getConfiguration();
        var connection = new ProxyConnection(service, null);
        assertThat(connection.createClientConfiguration().getOperationTimeoutMs()).isEqualTo(30000);
        for (long timeout : List.of(1L, 60000L)) {
            config.getProperties().setProperty("brokerClient_operationTimeoutMs", Long.toString(timeout));
            assertThat(connection.createClientConfiguration().getOperationTimeoutMs()).isEqualTo(timeout);
        }
        for (String timeout : List.of("0", "-1")) {
            config.getProperties().setProperty("brokerClient_operationTimeoutMs", timeout);
            assertThatThrownBy(connection::createClientConfiguration)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("brokerClient_operationTimeoutMs");
        }
    }

    @Test
    public void testBrokerClientOperationTimeoutRejectedAtStartup() throws Exception {
        for (boolean tls : List.of(false, true)) {
            var config = new ProxyConfiguration();
            config.setClusterName("test");
            config.setServicePort(Optional.empty());
            config.setTlsEnabledWithBroker(tls);
            config.getProperties().setProperty("brokerClient_operationTimeoutMs", "0");
            try (var service = new ProxyService(config, null, AuthenticationDisabled.INSTANCE)) {
                service.setGracefulShutdown(false);
                assertThatThrownBy(service::start)
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("brokerClient_operationTimeoutMs");
                assertThat(service.getBrokerClientSslContext()).isNull();
            }
        }
    }

    /**
     * PIP-478: the proxy's lookup leg must carry all three broker-client provider pins, not a subset.
     *
     * <p>The {@code ClientConfigurationData} field is the only route: the lookup client's policy is composed
     * by {@code ClientTlsFactorySupport.clientDefaultPolicy}, which reads it. The direct (broker-connection)
     * leg reads {@code brokerClientJcaProvider} through {@code ProxyTlsFactories.brokerClientPolicy} instead,
     * so a key dropped here makes one {@code proxy.conf} setting govern one of its two outbound legs and
     * silently skip the other — leaving the lookup leg parsing key material on the JVM search order while the
     * operator believes both are pinned.
     */
    @Test
    public void theLookupLegCarriesEveryBrokerClientProviderPin() {
        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setTlsEnabledWithBroker(true);
        proxyConfiguration.setBrokerClientSslProvider("JDK");
        proxyConfiguration.setBrokerClientJsseProvider("SunJSSE");
        proxyConfiguration.setBrokerClientJcaProvider("SUN");

        ProxyService proxyService = mock(ProxyService.class);
        doReturn(proxyConfiguration).when(proxyService).getConfiguration();
        doReturn("pulsar+ssl://proxy:6651").when(proxyService).getServiceUrlTls();

        ClientConfigurationData clientConfiguration =
                new ProxyConnection(proxyService, null).createClientConfiguration();

        assertThat(clientConfiguration.getSslProvider()).isEqualTo("JDK");
        assertThat(clientConfiguration.getJsseProvider()).isEqualTo("SunJSSE");
        assertThat(clientConfiguration.getJcaProvider())
                .as("the JCA pin must reach the lookup leg too: BCJSSE without BCFIPS underneath it is "
                        + "FIPS-shaped rather than FIPS-compliant")
                .isEqualTo("SUN");
    }

    /**
     * The {@code brokerClient_*} passthrough is applied before the first-class keys are mapped, so mapping an
     * unset first-class key unconditionally would null out a value the operator set through the passthrough.
     * That is a silent downgrade of a security control, and it is invisible to every test that sets the
     * first-class key — which is why it needs its own.
     */
    @Test
    public void theBrokerClientPassthroughSurvivesAnUnsetFirstClassKey() {
        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setTlsEnabledWithBroker(true);
        proxyConfiguration.getProperties().setProperty("brokerClient_jsseProvider", "SunJSSE");
        proxyConfiguration.getProperties().setProperty("brokerClient_jcaProvider", "SUN");

        ProxyService proxyService = mock(ProxyService.class);
        doReturn(proxyConfiguration).when(proxyService).getConfiguration();
        doReturn("pulsar+ssl://proxy:6651").when(proxyService).getServiceUrlTls();

        ClientConfigurationData clientConfiguration =
                new ProxyConnection(proxyService, null).createClientConfiguration();

        assertThat(clientConfiguration.getJsseProvider()).isEqualTo("SunJSSE");
        assertThat(clientConfiguration.getJcaProvider()).isEqualTo("SUN");
    }

    @Test
    public void droppedInboundMessageIsReleasedWhenConnectionIsClosing() throws Exception {
        ProxyService proxyService = mock(ProxyService.class);
        doReturn(new ProxyConfiguration()).when(proxyService).getConfiguration();
        ProxyConnection proxyConnection = new ProxyConnection(proxyService, null);
        ChannelHandlerContext context = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        doReturn(channel).when(context).channel();
        doReturn(false).when(channel).isOpen();

        proxyConnection.exceptionCaught(context, new IllegalStateException("test"));
        ByteBuf message = Unpooled.directBuffer(1).writeByte(1);
        try {
            proxyConnection.channelRead(context, message);
            assertThat(message.refCnt())
                    .as("a message dropped by the closing proxy connection must be released")
                    .isZero();
        } finally {
            ReferenceCountUtil.safeRelease(message);
        }
    }

    @Test
    public void droppedInboundMessageIsReleasedWhileConnectingToBroker() throws Exception {
        ProxyService proxyService = mock(ProxyService.class);
        doReturn(new ProxyConfiguration()).when(proxyService).getConfiguration();
        ProxyConnection proxyConnection = new ProxyConnection(proxyService, null);
        proxyConnection.setStateForTesting(ProxyConnection.State.ProxyConnectingToBroker);
        ChannelHandlerContext context = mock(ChannelHandlerContext.class);
        ByteBuf message = Unpooled.directBuffer(1).writeByte(1);
        try {
            proxyConnection.channelRead(context, message);
            assertThat(message.refCnt())
                    .as("a message dropped while connecting to a broker must be released")
                    .isZero();
        } finally {
            ReferenceCountUtil.safeRelease(message);
        }
    }

    @Test
    public void droppedInboundMessageIsReleasedWhenBrokerHandlerIsMissing() throws Exception {
        ProxyService proxyService = mock(ProxyService.class);
        doReturn(new ProxyConfiguration()).when(proxyService).getConfiguration();
        ProxyConnection proxyConnection = new ProxyConnection(proxyService, null);
        proxyConnection.setStateForTesting(ProxyConnection.State.ProxyConnectionToBroker);
        ChannelHandlerContext context = mock(ChannelHandlerContext.class);
        ByteBuf message = Unpooled.directBuffer(1).writeByte(1);
        try {
            proxyConnection.channelRead(context, message);
            assertThat(message.refCnt())
                    .as("a message dropped without a broker handler must be released")
                    .isZero();
        } finally {
            ReferenceCountUtil.safeRelease(message);
        }
    }

    @Test
    public void receivedHAProxyMessageIsReleasedAndRetainedMetadataRemainsAvailable() throws Exception {
        ProxyService proxyService = mock(ProxyService.class);
        doReturn(new ProxyConfiguration()).when(proxyService).getConfiguration();
        Set<ProxyConnection> clientConnections = Collections.newSetFromMap(new ConcurrentHashMap<>());
        doReturn(clientConnections).when(proxyService).getClientCnxs();
        ProxyConnection proxyConnection = new ProxyConnection(proxyService, null);
        ChannelHandlerContext context = mock(ChannelHandlerContext.class);
        ByteBuf tlvContent = Unpooled.directBuffer(3).writeBytes(new byte[] {'h', '2', 'c'});
        HAProxyTLV tlv = new HAProxyTLV(HAProxyTLV.Type.PP2_TYPE_ALPN, tlvContent);
        HAProxyMessage message = new HAProxyMessage(
                HAProxyProtocolVersion.V2,
                HAProxyCommand.PROXY,
                HAProxyProxiedProtocol.TCP4,
                "192.0.2.1",
                "192.0.2.2",
                1234,
                6650,
                Collections.singletonList(tlv));
        try {
            proxyConnection.channelRead(context, message);
            assertThat(message.refCnt())
                    .as("the HAProxy message must be released as soon as the proxy stores it")
                    .isZero();
            assertThat(tlvContent.refCnt())
                    .as("the HAProxy v2 TLV buffer must be released with the message")
                    .isZero();
            assertThat(proxyConnection.hasHAProxyMessage()).isTrue();
            HAProxyMessage retainedMessage = proxyConnection.getHAProxyMessage();
            assertThat(retainedMessage.sourceAddress()).isEqualTo("192.0.2.1");
            assertThat(retainedMessage.destinationAddress()).isEqualTo("192.0.2.2");
            assertThat(retainedMessage.sourcePort()).isEqualTo(1234);
            assertThat(retainedMessage.destinationPort()).isEqualTo(6650);
            assertThat(retainedMessage.proxiedProtocol()).isEqualTo(HAProxyProxiedProtocol.TCP4);
        } finally {
            ReferenceCountUtil.safeRelease(message);
        }
    }
}
