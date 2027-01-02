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

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.client.impl.MultiTopicsReaderImpl;
import org.apache.pulsar.client.impl.ReaderImpl;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.eclipse.jetty.ee10.websocket.server.JettyServerUpgradeResponse;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.Test;

public class ReaderHandlerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidMessageIdBase64ReturnsBadRequest() throws IOException {
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        // Ensure the chain doesn't NPE after startMessageId() if parsing unexpectedly succeeds.
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);

        Map<String, String[]> params = new HashMap<>();
        params.put("messageId", new String[] { "invalidMessageId" });

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        when(request.getParameterMap()).thenReturn(params);

        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        new ReaderHandler(wss, request, servletUpgradeResponse);

        verify(servletUpgradeResponse, times(1))
                .sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidMessageIdBytesReturnsBadRequest() throws IOException {
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        // Ensure the chain doesn't NPE after startMessageId() if parsing unexpectedly succeeds.
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);

        // "AQID" is valid Base64, but it doesn't decode into a valid Pulsar MessageId structure.
        Map<String, String[]> params = new HashMap<>();
        params.put("messageId", new String[] { "AQID" });

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        when(request.getParameterMap()).thenReturn(params);

        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        new ReaderHandler(wss, request, servletUpgradeResponse);

        verify(servletUpgradeResponse, times(1))
                .sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidMessageIdRuntimeParseFailureReturnsBadRequest() throws IOException {
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        // Ensure the chain doesn't NPE after startMessageId() if parsing unexpectedly succeeds.
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);

        MessageIdData invalidBatchMessageId = new MessageIdData()
                .setLedgerId(1)
                .setEntryId(2)
                .setBatchIndex(0)
                .setBatchSize(-1);
        Map<String, String[]> params = new HashMap<>();
        params.put("messageId", new String[] {
                Base64.getEncoder().encodeToString(invalidBatchMessageId.toByteArray()) });

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        when(request.getParameterMap()).thenReturn(params);

        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        new ReaderHandler(wss, request, servletUpgradeResponse);

        verify(servletUpgradeResponse, times(1))
                .sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidReceiverQueueSizeReturnsBadRequest() throws IOException {
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        // Ensure the chain doesn't NPE if parsing unexpectedly succeeds.
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.receiverQueueSize(anyInt())).thenReturn(mockedReaderBuilder);

        Map<String, String[]> params = new HashMap<>();
        params.put("receiverQueueSize", new String[] { "abc" });

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        when(request.getParameterMap()).thenReturn(params);

        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        new ReaderHandler(wss, request, servletUpgradeResponse);

        verify(servletUpgradeResponse, times(1))
                .sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCreateReaderImp() throws IOException {
        final String subName = "readerImpSubscription";
        // mock data
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.receiverQueueSize(anyInt())).thenReturn(mockedReaderBuilder);
        ReaderImpl<byte[]> mockedReader = mock(ReaderImpl.class);
        when(mockedReaderBuilder.create()).thenReturn(mockedReader);
        ConsumerImpl<byte[]> consumerImp = mock(ConsumerImpl.class);
        when(consumerImp.getSubscription()).thenReturn(subName);
        when(mockedReader.getConsumer()).thenReturn(consumerImp);
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        // create reader handler
        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        ReaderHandler readerHandler = new ReaderHandler(wss, request, servletUpgradeResponse);
        // verify success
        Assert.assertEquals(readerHandler.getSubscription(), subName);
        // Verify consumer is returned
        readerHandler.getConsumer();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCreateMultipleTopicReaderImp() throws IOException {
        final String subName = "multipleTopicReaderImpSubscription";
        // mock data
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.receiverQueueSize(anyInt())).thenReturn(mockedReaderBuilder);
        MultiTopicsReaderImpl<byte[]> mockedReader = mock(MultiTopicsReaderImpl.class);
        when(mockedReaderBuilder.create()).thenReturn(mockedReader);
        MultiTopicsConsumerImpl<byte[]> consumerImp = mock(MultiTopicsConsumerImpl.class);
        when(consumerImp.getSubscription()).thenReturn(subName);
        when(mockedReader.getMultiTopicsConsumer()).thenReturn(consumerImp);
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        // create reader handler
        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        ReaderHandler readerHandler = new ReaderHandler(wss, request, servletUpgradeResponse);
        // verify success
        Assert.assertEquals(readerHandler.getSubscription(), subName);
        // Verify consumer is successfully returned
        readerHandler.getConsumer();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCreateIllegalReaderImp() throws IOException {
        // mock data
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.receiverQueueSize(anyInt())).thenReturn(mockedReaderBuilder);
        IllegalReader illegalReader = new IllegalReader();
        when(mockedReaderBuilder.create()).thenReturn(illegalReader);
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        // create reader handler
        JettyServerUpgradeResponse servletUpgradeResponse = spy(JettyServerUpgradeResponse.class);
        new ReaderHandler(wss, request, servletUpgradeResponse);
        // verify get error
        verify(servletUpgradeResponse, times(1)).sendError(anyInt(), anyString());
    }


    @Test
    @SuppressWarnings("unchecked")
    public void testNullValueMessageIsDeliveredAndReadContinues() throws Exception {
        WebSocketService wss = mock(WebSocketService.class);
        PulsarClient mockedClient = mock(PulsarClient.class);
        when(wss.getPulsarClient()).thenReturn(mockedClient);
        when(wss.getConfig()).thenReturn(new ServiceConfiguration());
        when(wss.isAuthenticationEnabled()).thenReturn(false);
        when(wss.isAuthorizationEnabled()).thenReturn(false);
        when(wss.addReader(any())).thenReturn(true);
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(wss.getExecutor()).thenReturn(executor);

        ReaderBuilder<byte[]> mockedReaderBuilder = mock(ReaderBuilder.class);
        when(mockedClient.newReader()).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.topic(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.startMessageId(any())).thenReturn(mockedReaderBuilder);
        when(mockedReaderBuilder.receiverQueueSize(anyInt())).thenReturn(mockedReaderBuilder);
        ReaderImpl<byte[]> mockedReader = mock(ReaderImpl.class);
        when(mockedReaderBuilder.create()).thenReturn(mockedReader);
        ConsumerImpl<byte[]> consumer = mock(ConsumerImpl.class);
        when(consumer.getSubscription()).thenReturn("sub");
        when(mockedReader.getConsumer()).thenReturn(consumer);
        when(mockedReader.getTopic()).thenReturn("persistent://my-property/my-ns/my-topic");

        Message<byte[]> tombstone = mockMessage(1, null);
        Message<byte[]> emptyPayload = mockMessage(2, new byte[0]);
        Message<byte[]> normal = mockMessage(3, "ok".getBytes(StandardCharsets.UTF_8));
        when(mockedReader.readNextAsync()).thenReturn(
                CompletableFuture.completedFuture(tombstone),
                CompletableFuture.completedFuture(emptyPayload),
                CompletableFuture.completedFuture(normal),
                new CompletableFuture<>());

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/ws/v2/reader/persistent/my-property/my-ns/my-topic");
        when(request.getParameterMap()).thenReturn(new HashMap<>());
        JettyServerUpgradeResponse servletUpgradeResponse = mock(JettyServerUpgradeResponse.class);
        ReaderHandler readerHandler = new ReaderHandler(wss, request, servletUpgradeResponse);

        Session session = mock(Session.class);
        doAnswer(invocation -> {
            invocation.<Callback>getArgument(1).succeed();
            return null;
        }).when(session).sendText(anyString(), any(Callback.class));
        readerHandler.onWebSocketOpen(session);

        ArgumentCaptor<String> sent = ArgumentCaptor.forClass(String.class);
        verify(session, times(3)).sendText(sent.capture(), any(Callback.class));
        verify(mockedReader, times(4)).readNextAsync();

        JsonNode tombstoneJson = ObjectMapperFactory.getMapper().getObjectMapper()
                .readTree(sent.getAllValues().get(0));
        Assert.assertFalse(tombstoneJson.has("payload"));
        Assert.assertTrue(tombstoneJson.get("nullValue").asBoolean());

        JsonNode emptyJson = ObjectMapperFactory.getMapper().getObjectMapper()
                .readTree(sent.getAllValues().get(1));
        Assert.assertEquals(emptyJson.get("payload").asText(), "");
        Assert.assertFalse(emptyJson.has("nullValue"));

        JsonNode normalJson = ObjectMapperFactory.getMapper().getObjectMapper()
                .readTree(sent.getAllValues().get(2));
        Assert.assertEquals(normalJson.get("payload").asText(),
                Base64.getEncoder().encodeToString("ok".getBytes(StandardCharsets.UTF_8)));
        Assert.assertFalse(normalJson.has("nullValue"));

        Assert.assertEquals(readerHandler.getAndResetNumMsgsDelivered(), 3L);
        Assert.assertEquals(readerHandler.getAndResetNumBytesDelivered(), 2L);
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> mockMessage(long entryId, byte[] data) {
        Message<byte[]> msg = mock(Message.class);
        when(msg.getMessageId()).thenReturn(new MessageIdImpl(1, entryId, -1));
        when(msg.getData()).thenReturn(data);
        when(msg.size()).thenReturn(data == null ? 0 : data.length);
        return msg;
    }

    static class IllegalReader implements Reader<byte[]> {

        @Override
        public String getTopic() {
            return null;
        }

        @Override
        public Message<byte[]> readNext() throws PulsarClientException {
            return null;
        }

        @Override
        public Message<byte[]> readNext(int timeout, TimeUnit unit) throws PulsarClientException {
            return null;
        }

        @Override
        public CompletableFuture<Message<byte[]>> readNextAsync() {
            return null;
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return null;
        }

        @Override
        public boolean hasReachedEndOfTopic() {
            return false;
        }

        @Override
        public boolean hasMessageAvailable() {
            return false;
        }

        @Override
        public CompletableFuture<Boolean> hasMessageAvailableAsync() {
            return null;
        }

        @Override
        public boolean isConnected() {
            return false;
        }

        @Override
        public void seek(MessageId messageId) throws PulsarClientException {

        }

        @Override
        public void seek(long timestamp) throws PulsarClientException {

        }

        @Override
        public void seek(Function<String, Object> function) throws PulsarClientException {

        }

        @Override
        public CompletableFuture<Void> seekAsync(Function<String, Object> function) {
            return null;
        }

        @Override
        public CompletableFuture<Void> seekAsync(MessageId messageId) {
            return null;
        }

        @Override
        public CompletableFuture<Void> seekAsync(long timestamp) {
            return null;
        }

        @Override
        public void close() throws IOException {

        }

        @Override
        public List<TopicMessageId> getLastMessageIds() throws PulsarClientException {
            return null;
        }

        @Override
        public CompletableFuture<List<TopicMessageId>> getLastMessageIdsAsync() {
            return null;
        }
    }
}
