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
package org.apache.pulsar.websocket;

import static com.google.common.base.Preconditions.checkArgument;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.pulsar.broker.authentication.AuthenticationDataHttps;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationState;
import org.apache.pulsar.client.api.PulsarClientException.AuthenticationException;
import org.apache.pulsar.client.api.PulsarClientException.AuthorizationException;
import org.apache.pulsar.client.api.PulsarClientException.ConsumerBusyException;
import org.apache.pulsar.client.api.PulsarClientException.IncompatibleSchemaException;
import org.apache.pulsar.client.api.PulsarClientException.NotFoundException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerBlockedQuotaExceededError;
import org.apache.pulsar.client.api.PulsarClientException.ProducerBlockedQuotaExceededException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerBusyException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerFencedException;
import org.apache.pulsar.client.api.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.api.PulsarClientException.TooManyRequestsException;
import org.apache.pulsar.client.api.PulsarClientException.TopicDoesNotExistException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.websocket.data.ConsumerCommand;
import org.apache.pulsar.websocket.data.WebSocketError;
import org.eclipse.jetty.ee10.servlet.ServletContextRequest;
import org.eclipse.jetty.ee10.websocket.server.JettyServerUpgradeResponse;
import org.eclipse.jetty.server.HttpStream;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;

@CustomLog
public abstract class AbstractWebSocketHandler extends Session.Listener.AbstractAutoDemanding implements Closeable {

    protected final WebSocketService service;
    protected final HttpServletRequest request;

    protected TopicName topic;
    protected final Map<String, String> queryParams;
    private static final String PULSAR_AUTH_METHOD_NAME = "X-Pulsar-Auth-Method-Name";
    protected final ObjectReader consumerCommandReader =
            ObjectMapperFactory.getMapper().reader().forType(ConsumerCommand.class);

    private ScheduledFuture<?> pingFuture;
    @Getter
    protected boolean allowConnect = false;

    public AbstractWebSocketHandler(WebSocketService service,
                                    HttpServletRequest request,
                                    JettyServerUpgradeResponse response) {
        this.service = service;
        this.request = new WebSocketHttpServletRequestWrapper(request);

        this.queryParams = new TreeMap<>();
        request.getParameterMap().forEach((key, values) -> {
            queryParams.put(key, values[0]);
        });
        extractTopicName(request);
    }

    @SuppressWarnings("deprecation")
    protected boolean checkAuth(JettyServerUpgradeResponse response) {
        String authRole = "<none>";
        String authMethodName = request.getHeader(PULSAR_AUTH_METHOD_NAME);
        AuthenticationState authenticationState = null;
        if (service.isAuthenticationEnabled()) {
            try {
                if (authMethodName != null
                        && service.getAuthenticationService().getAuthenticationProvider(authMethodName) != null) {
                    authenticationState = service.getAuthenticationService()
                            .getAuthenticationProvider(authMethodName).newHttpAuthState(request);
                }
                if (authenticationState != null) {
                    authRole = service.getAuthenticationService()
                            .authenticateHttpRequest(request, authenticationState.getAuthDataSource());
                } else {
                    authRole = service.getAuthenticationService().authenticateHttpRequest(request);
                }
                log.info()
                        .attr("remoteAddr", request.getRemoteAddr())
                        .attr("remotePort", request.getRemotePort())
                        .attr("client", authRole)
                        .attr("topic", topic)
                        .log("Authenticated WebSocket client on topic");

            } catch (javax.naming.AuthenticationException e) {
                log.warn()
                        .attr("remoteAddr", request.getRemoteAddr())
                        .attr("remotePort", request.getRemotePort())
                        .attr("client", authRole)
                        .attr("topic", topic)
                        .attr("message", e.getMessage())
                        .log("Failed to authenticated WebSocket client on topic");
                try {
                    response.sendError(HttpServletResponse.SC_UNAUTHORIZED, "Failed to authenticate");
                } catch (IOException e1) {
                    log.warn()
                            .attr("remoteAddr", request.getRemoteAddr())
                            .attr("remotePort", request.getRemotePort())
                            .exceptionMessage(e1)
                            .exception(e1)
                            .log("Failed to send error");
                }
                return false;
            }
        }

        if (service.isAuthorizationEnabled()) {
            AuthenticationDataSource authenticationData;
            if (authenticationState != null) {
                authenticationData = authenticationState.getAuthDataSource();
            } else {
                authenticationData = new AuthenticationDataHttps(request);
            }
            try {
                if (!isAuthorized(authRole, authenticationData)) {
                    log.warn()
                            .attr("remoteAddr", request.getRemoteAddr())
                            .attr("remotePort", request.getRemotePort())
                            .attr("client", authRole)
                            .attr("topic", topic)
                            .log("WebSocket Client is not authorized on topic");
                    response.sendError(HttpServletResponse.SC_FORBIDDEN, "Not authorized");
                    return false;
                }
            } catch (Exception e) {
                log.warn()
                        .attr("remoteAddr", request.getRemoteAddr())
                        .attr("remotePort", request.getRemotePort())
                        .attr("client", authRole)
                        .attr("topic", topic)
                        .attr("message", e.getMessage())
                        .log("Got an exception when authorizing WebSocket client on topic on");
                try {
                    response.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, "Server error");
                } catch (IOException e1) {
                    log.warn()
                            .attr("remoteAddr", request.getRemoteAddr())
                            .attr("remotePort", request.getRemotePort())
                            .exceptionMessage(e1)
                            .exception(e1)
                            .log("Failed to send error");
                }
                return false;
            }
        }
        return true;
    }

    protected static int getErrorCode(Exception e) {
        if (e instanceof IllegalArgumentException) {
            return HttpServletResponse.SC_BAD_REQUEST;
        } else if (e instanceof AuthenticationException) {
            return HttpServletResponse.SC_UNAUTHORIZED;
        } else if (e instanceof AuthorizationException) {
            return HttpServletResponse.SC_FORBIDDEN;
        } else if (e instanceof NotFoundException || e instanceof TopicDoesNotExistException) {
            return HttpServletResponse.SC_NOT_FOUND;
        } else if (e instanceof ProducerBusyException || e instanceof ConsumerBusyException
                || e instanceof ProducerFencedException || e instanceof IncompatibleSchemaException) {
            return HttpServletResponse.SC_CONFLICT;
        } else if (e instanceof TooManyRequestsException) {
            return 429; // Too Many Requests
        } else if (e instanceof ProducerBlockedQuotaExceededError || e instanceof ProducerBlockedQuotaExceededException
                || e instanceof TopicTerminatedException) {
            return HttpServletResponse.SC_SERVICE_UNAVAILABLE;
        } else if (e instanceof TimeoutException) {
            return HttpServletResponse.SC_GATEWAY_TIMEOUT;
        } else {
            return HttpServletResponse.SC_INTERNAL_SERVER_ERROR;
        }
    }

    protected static String getErrorMessage(Exception e) {
        if (e instanceof IllegalArgumentException) {
            return "Invalid query params: " + e.getMessage();
        } else {
            return "Failed to create producer/consumer: " + e.getMessage();
        }
    }

    private void closePingFuture() {
        if (pingFuture != null && !pingFuture.isDone()) {
            pingFuture.cancel(true);
        }
    }

    /**
     * Closes this handler if its upgrade request ends without a WebSocket session. To be called when the handler has
     * been created.
     *
     * <p>The handler connects its producer, consumer or reader while the upgrade is still being negotiated, and the
     * session callbacks that close it are not called when no session is opened. Jetty opens the session while it
     * completes the stream of the request, so there won't be one if it isn't there after that.
     */
    void closeIfUpgradeFails() {
        ServletContextRequest.getServletContextRequest(request).addHttpStreamWrapper(stream ->
                // Request.addCompletionListener can't be used, since it calls the listener before the session is opened
                new HttpStream.Wrapper(stream) {
                    @Override
                    public void succeeded() {
                        try {
                            super.succeeded();
                        } finally {
                            closeIfNoSession();
                        }
                    }

                    @Override
                    public void failed(Throwable x) {
                        try {
                            super.failed(x);
                        } finally {
                            closeIfNoSession();
                        }
                    }
                });
    }

    private void closeIfNoSession() {
        if (getSession() != null) {
            return;
        }
        log.debug().attr("topic", topic).log("Closing handler for topic, no WebSocket session was opened");
        try {
            close();
        } catch (Exception e) {
            log.warn()
                    .attr("topic", topic)
                    .exception(e)
                    .log("Failed to close handler for topic");
        }
    }

    @Override
    public void onWebSocketOpen(Session session) {
        if (!allowConnect) {
            throw new IllegalStateException("allowConnect is false. "
                    + "JettyWebSocketCreator should have returned null to prevent connecting.");
        }
        super.onWebSocketOpen(session);
        int webSocketPingDurationSeconds = service.getConfig().getWebSocketPingDurationSeconds();
        if (webSocketPingDurationSeconds > 0) {
            pingFuture = service.getExecutor().scheduleAtFixedRate(() -> {
                session.sendPing(ByteBuffer.wrap("PING".getBytes(StandardCharsets.UTF_8)),
                        Callback.from(() -> { }, e -> {
                            log.warn()
                                    .attr("remoteAddress", getSession().getRemoteSocketAddress())
                                    .exception(e)
                                    .log("WebSocket send ping");
                        }));
            }, webSocketPingDurationSeconds, webSocketPingDurationSeconds, TimeUnit.SECONDS);
        }
        log.info()
                .attr("remoteAddress", session.getRemoteSocketAddress())
                .attr("topic", topic)
                .log("New WebSocket session on topic");
    }

    @Override
    public void onWebSocketError(Throwable cause) {
        super.onWebSocketError(cause);
        log.info()
                .attr("remoteAddress", getSession().getRemoteSocketAddress())
                .attr("topic", topic)
                .attr("message", cause.getMessage())
                .log("WebSocket error on topic");
        try {
            closePingFuture();
            close();
        } catch (IOException e) {
            log.error()
                    .attr("topic", topic)
                    .exceptionMessage(e)
                    .log("Failed in closing WebSocket session for topic with error");
        }
    }

    // Jetty 12.1 deprecated this for removal in favour of onWebSocketClose(int, String, Callback). Moving to it
    // changes this public class's API: a subclass still overriding the 2-arg form would then be rejected by Jetty
    // at endpoint registration, so the migration needs to be called out in its own change.
    @Override
    @SuppressWarnings("removal")
    public void onWebSocketClose(int statusCode, String reason) {
        log.info()
                .attr("remoteAddress", getSession().getRemoteSocketAddress())
                .attr("topic", topic)
                .attr("status", statusCode)
                .attr("reason", reason)
                .log("Closed WebSocket session on topic . status: - reason");
        try {
            closePingFuture();
            close();
        } catch (IOException e) {
            log.warn()
                    .attr("remoteAddress", getSession().getRemoteSocketAddress())
                    .attr("topic", topic)
                    .exception(e)
                    .log("Failed to close handler for topic");
        }
    }

    public void close(WebSocketError error) {
        log.warn()
                .attr("remoteAddress", getSession().getRemoteSocketAddress())
                .attr("topic", topic)
                .attr("code", error.getCode())
                .attr("reason", error.getDescription())
                .log("Closing WebSocket session for topic - code: , reason");
        getSession().close(error.getCode(), error.getDescription(), Callback.NOOP);
    }

    public void close(WebSocketError error, String message) {
        log.warn()
                .attr("remoteAddress", getSession().getRemoteSocketAddress())
                .attr("topic", topic)
                .attr("code", error.getCode())
                .attr("reason", error.getDescription() + ": " + message)
                .log("Closing WebSocket session for topic - code: , reason");
        getSession().close(error.getCode(), error.getDescription() + ": " + message, Callback.NOOP);
    }

    protected String checkAuthentication() {
        return null;
    }

    protected void extractTopicName(HttpServletRequest request) {
        String uri = request.getRequestURI();
        List<String> parts = Splitter.on("/").splitToList(uri);

        // Format must be like :
        // /ws/v2/producer/persistent/my-property/my-ns/my-topic
        // or
        // /ws/v2/consumer/persistent/my-property/my-ns/my-topic/my-subscription
        // or
        // /ws/v2/reader/persistent/my-property/my-ns/my-topic

        checkArgument(parts.size() >= 8, "Invalid topic name format");
        checkArgument(parts.get(1).equals("ws"));
        checkArgument(parts.get(2).equals("v2"));

        checkArgument(parts.get(4).equals("persistent")
                || parts.get(4).equals("non-persistent"));

        final String domain = parts.get(4);
        final NamespaceName namespace = NamespaceName.get(parts.get(5), parts.get(6));

        final String name = Codec.decode(parts.get(7));

        topic = TopicName.get(domain, namespace, name);
    }

    @VisibleForTesting
    public ScheduledFuture<?> getPingFuture() {
        return pingFuture;
    }


    protected abstract Boolean isAuthorized(String authRole,
                                            AuthenticationDataSource authenticationData) throws Exception;

    protected ObjectWriter objectWriter() {
        return ObjectMapperFactory.getMapper().writer();
    }
}
