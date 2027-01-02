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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.pulsar.broker.web.AuthenticationFilter;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.policies.data.loadbalancer.LoadManagerReport;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.ee10.servlet.FilterHolder;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Server;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AdminProxyHandlerTest {
    private AdminProxyHandler adminProxyHandler;

    @BeforeClass
    public void setupMocks() throws Exception {
        // given
        HttpClient httpClient = mock(HttpClient.class);
        adminProxyHandler = new AdminProxyHandler(mock(ProxyConfiguration.class),
                mock(BrokerDiscoveryProvider.class), mock(Authentication.class)) {
            @Override
            protected HttpClient createHttpClient() throws ServletException {
                return httpClient;
            }
        };
        ServletConfig servletConfig = mock(ServletConfig.class);
        when(servletConfig.getServletName()).thenReturn("AdminProxyHandler");
        when(servletConfig.getServletContext()).thenReturn(mock(ServletContext.class));
        adminProxyHandler.init(servletConfig);
    }

    @Test
    public void testRequestTimeout() {
        ProxyConfiguration proxyConfiguration = spy(new ProxyConfiguration());
        proxyConfiguration.setHttpProxyTimeout(120 * 1000);

        adminProxyHandler = new AdminProxyHandler(proxyConfiguration,
                mock(BrokerDiscoveryProvider.class), mock(Authentication.class));

        HttpClient httpClient = mock(HttpClient.class);
        adminProxyHandler.customizeHttpClient(httpClient);

        assertEquals(adminProxyHandler.getTimeout(), 120 * 1000);
    }

    @Test
    public void replayableProxyContentProviderTest() throws Exception {
        HttpServletRequest request = mock(HttpServletRequest.class);
        doReturn(-1).when(request).getContentLength();

        try {
            AdminProxyHandler.ReplayableProxyContentProvider replayableProxyContentProvider =
                    adminProxyHandler.new ReplayableProxyContentProvider(
                            request, mock(HttpServletResponse.class), mock(Request.class), mock(InputStream.class),
                            1024);
            Field field = replayableProxyContentProvider.getClass().getDeclaredField("bodyBuffer");
            field.setAccessible(true);
            assertEquals(((ByteBuffer) field.get(replayableProxyContentProvider)).position(), 0);
        } catch (IllegalArgumentException e) {
            Assert.fail("IllegalArgumentException should not be thrown");
        }

    }

    @Test
    public void shouldLimitReplayBodyBufferSize() throws Exception {
        HttpServletRequest request = mock(HttpServletRequest.class);
        int maxRequestBodySize = 1024 * 1024;
        int requestBodySize = maxRequestBodySize + 1;
        doReturn(requestBodySize).when(request).getContentLength();
        byte[] inputBuffer = new byte[requestBodySize];

        AdminProxyHandler.ReplayableProxyContentProvider replayableProxyContentProvider =
                adminProxyHandler.new ReplayableProxyContentProvider(request, mock(HttpServletResponse.class),
                        mock(Request.class), new ByteArrayInputStream(inputBuffer),
                        maxRequestBodySize);

        // when
        // content is consumed
        int consumedBytes = 0;
        while (true) {
            Content.Chunk chunk = replayableProxyContentProvider.read();
            consumedBytes += chunk.getByteBuffer().remaining();
            if (chunk.isLast()) {
                break;
            }
        }

        // then
        assertEquals(consumedBytes, requestBodySize);
        Field field = replayableProxyContentProvider.getClass().getDeclaredField("bodyBufferMaxSizeReached");
        field.setAccessible(true);
        assertEquals(((boolean) field.get(replayableProxyContentProvider)), true);
    }

    @Test
    public void shouldReplayBodyBuffer() {
        // given
        HttpServletRequest request = mock(HttpServletRequest.class);
        int maxRequestBodySize = 1024 * 1024;
        byte[] inputBuffer = new byte[maxRequestBodySize - 1];
        for (int i = 0; i < inputBuffer.length; i++) {
            inputBuffer[i] = (byte) (i & 0xff);
        }
        doReturn(inputBuffer.length).when(request).getContentLength();

        AdminProxyHandler.ReplayableProxyContentProvider replayableProxyContentProvider =
                adminProxyHandler.new ReplayableProxyContentProvider(request, mock(HttpServletResponse.class),
                        mock(Request.class), new ByteArrayInputStream(inputBuffer),
                        maxRequestBodySize);

        ByteBuffer consumeBuffer = ByteBuffer.allocate(maxRequestBodySize);
        // content can be consumed multiple times
        for (int i = 0; i < 3; i++) {
            // when
            consumeBuffer.clear();
            while (true) {
                Content.Chunk chunk = replayableProxyContentProvider.read();
                consumeBuffer.put(chunk.getByteBuffer());
                if (chunk.isLast()) {
                    break;
                }
            }
            consumeBuffer.flip();
            byte[] consumedBytes = new byte[consumeBuffer.remaining()];
            consumeBuffer.get(consumedBytes);
            // then
            assertEquals(consumedBytes, inputBuffer, "i=" + i);
        }
    }

    @DataProvider
    public static Object[][] baseUrls() {
        return new Object[][]{{"http://localhost:8080"}, {"http://localhost:8080/"}};
    }

    @Test(dataProvider = "baseUrls")
    public void testRewriteTargetToConfiguredBroker(String brokerWebServiceUrl) {
        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setBrokerWebServiceURL(brokerWebServiceUrl);
        AdminProxyHandler handler = newInitializedHandler(proxyConfiguration, mock(BrokerDiscoveryProvider.class));

        assertEquals(handler.rewriteTarget(request("/admin/v2/brokers/test", null)),
                "http://localhost:8080/admin/v2/brokers/test");
        assertEquals(handler.rewriteTarget(request("/admin/v2/namespaces/public", "a=1&b=2")),
                "http://localhost:8080/admin/v2/namespaces/public?a=1&b=2");
        // the request path is forwarded as received
        assertEquals(handler.rewriteTarget(request("/admin/v2/brokers//test", null)),
                "http://localhost:8080/admin/v2/brokers//test");
    }

    @Test(dataProvider = "baseUrls")
    public void testRewriteTargetToConfiguredFunctionWorker(String functionWorkerWebServiceUrl) {
        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setBrokerWebServiceURL("http://localhost:8081");
        proxyConfiguration.setFunctionWorkerWebServiceURL(functionWorkerWebServiceUrl);
        AdminProxyHandler handler = newInitializedHandler(proxyConfiguration, mock(BrokerDiscoveryProvider.class));

        assertEquals(handler.rewriteTarget(request("/admin/v3/functions/public/default/f1", null)),
                "http://localhost:8080/admin/v3/functions/public/default/f1");
        assertEquals(handler.rewriteTarget(request("/admin/v2/brokers/test", null)),
                "http://localhost:8081/admin/v2/brokers/test");
    }

    @Test(dataProvider = "baseUrls")
    public void testRewriteTargetToDiscoveredBroker(String webServiceUrl) throws Exception {
        LoadManagerReport broker = mock(LoadManagerReport.class);
        when(broker.getWebServiceUrl()).thenReturn(webServiceUrl);
        BrokerDiscoveryProvider discoveryProvider = mock(BrokerDiscoveryProvider.class);
        when(discoveryProvider.nextBroker()).thenReturn(broker);
        AdminProxyHandler handler = newInitializedHandler(new ProxyConfiguration(), discoveryProvider);

        assertEquals(handler.rewriteTarget(request("/admin/v2/brokers/test", null)),
                "http://localhost:8080/admin/v2/brokers/test");
    }

    @DataProvider
    public static Object[][] originalPrincipalHeaders() {
        return new Object[][]{
                // authenticated role, X-Original-Principal values in the client request, values in the proxied request
                {"role1", List.of(), List.of("role1")},
                {"role1", List.of("role1"), List.of("role1")},
                {"role1", List.of("role2"), List.of("role1")},
                {"role1", List.of("Role1"), List.of("role1")},
                {"role1", List.of("role2, role1"), List.of("role1")},
                {"role1", List.of("role2", "role1"), List.of("role1")},
                {"role1,role3", List.of("role3,role1"), List.of("role1,role3")},
                {null, List.of(), List.of()},
                {null, List.of("role2"), List.of()},
                {null, List.of("role2", "role3"), List.of()},
        };
    }

    @Test(dataProvider = "originalPrincipalHeaders")
    public void testOriginalPrincipalHeaderIsSetFromAuthenticatedRole(String authenticatedRole,
                                                                      List<String> clientValues,
                                                                      List<String> proxiedValues) throws Exception {
        AtomicReference<List<String>> receivedValues = new AtomicReference<>();
        @Cleanup("stop")
        Server broker = new Server(new InetSocketAddress("localhost", 0));
        ServletContextHandler brokerContext = new ServletContextHandler("/");
        brokerContext.addServlet(new ServletHolder(new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest request, HttpServletResponse response) {
                receivedValues.set(Collections.list(request.getHeaders("X-Original-Principal")));
            }
        }), "/*");
        broker.setHandler(brokerContext);
        broker.start();

        ProxyConfiguration proxyConfiguration = new ProxyConfiguration();
        proxyConfiguration.setBrokerWebServiceURL("http://localhost:" + broker.getURI().getPort());
        @Cleanup("stop")
        Server proxy = new Server(new InetSocketAddress("localhost", 0));
        ServletContextHandler proxyContext = new ServletContextHandler("/");
        proxyContext.addFilter(new FilterHolder((request, response, chain) -> {
            request.setAttribute(AuthenticationFilter.AuthenticatedRoleAttributeName, authenticatedRole);
            chain.doFilter(request, response);
        }), "/*", EnumSet.of(DispatcherType.REQUEST));
        proxyContext.addServlet(new ServletHolder(new AdminProxyHandler(proxyConfiguration,
                mock(BrokerDiscoveryProvider.class), mock(Authentication.class))), "/*");
        proxy.setHandler(proxyContext);
        proxy.start();

        @Cleanup("stop")
        HttpClient client = new HttpClient();
        client.start();
        Request request = client.newRequest("http://localhost:" + proxy.getURI().getPort() + "/admin/v2/clusters");
        // header names are case-insensitive
        request.headers(headers -> clientValues.forEach(value -> headers.add("x-original-principal", value)));

        assertThat(request.send().getStatus()).isEqualTo(HttpServletResponse.SC_OK);
        assertThat(receivedValues.get()).isEqualTo(proxiedValues);
    }

    private static AdminProxyHandler newInitializedHandler(ProxyConfiguration proxyConfiguration,
                                                           BrokerDiscoveryProvider discoveryProvider) {
        HttpClient httpClient = mock(HttpClient.class);
        AdminProxyHandler handler = new AdminProxyHandler(proxyConfiguration, discoveryProvider,
                mock(Authentication.class)) {
            @Override
            protected HttpClient createHttpClient() {
                return httpClient;
            }
        };
        ServletConfig servletConfig = mock(ServletConfig.class);
        when(servletConfig.getServletName()).thenReturn("AdminProxyHandler");
        when(servletConfig.getServletContext()).thenReturn(mock(ServletContext.class));
        try {
            handler.init(servletConfig);
        } catch (ServletException e) {
            throw new IllegalStateException(e);
        }
        return handler;
    }

    private static HttpServletRequest request(String requestUri, String queryString) {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn(requestUri);
        when(request.getQueryString()).thenReturn(queryString);
        return request;
    }
}
