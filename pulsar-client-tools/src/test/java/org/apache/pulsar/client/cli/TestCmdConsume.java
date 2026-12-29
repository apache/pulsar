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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.ConsumerBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class TestCmdConsume {

    CmdConsume cmdConsume;

    @BeforeMethod
    public void setUp() {
        cmdConsume = new CmdConsume();
        cmdConsume.updateConfig(null, null, "ws://localhost:8080/");
        cmdConsume.subscriptionName = "my-sub";
    }

    @Test
    public void testGetWebSocketConsumeUri() {
        String topicNameV2 = "persistent://public/default/issue-11067";
        assertEquals(cmdConsume.getWebSocketConsumeUri(topicNameV2),
                "ws://localhost:8080/ws/v2/consumer/persistent/public/default/issue-11067/my-sub"
                        + "?subscriptionType=Exclusive&subscriptionMode=Durable&pullMode=true");
    }

    @Test
    public void testConsumerSocketAcknowledgesOnlyWhenAskedAndRequestsPermits() throws Exception {
        CompletableFuture<Void> connected = new CompletableFuture<>();
        AbstractCmdConsume.ConsumerSocket socket = new AbstractCmdConsume.ConsumerSocket(connected);
        Session session = mock(Session.class);
        socket.onConnect(session);
        assertThat(connected).isDone();

        String message = "{\"messageId\":\"message-id\",\"payload\":\"aGVsbG8=\"}";
        socket.onMessage(message);
        verify(session, never()).sendText(anyString(), any(Callback.class));
        assertEquals(socket.receive(1, TimeUnit.SECONDS), message);

        socket.acknowledge(message);
        ArgumentCaptor<String> sent = ArgumentCaptor.forClass(String.class);
        verify(session).sendText(sent.capture(), any(Callback.class));
        JsonObject ack = new Gson().fromJson(sent.getValue(), JsonObject.class);
        assertEquals(ack.get("messageId").getAsString(), "message-id");

        socket.requestPermits(1);
        verify(session, times(2)).sendText(sent.capture(), any(Callback.class));
        JsonObject permit = new Gson().fromJson(sent.getValue(), JsonObject.class);
        assertEquals(permit.get("type").getAsString(), "permit");
        assertEquals(permit.get("permitMessages").getAsInt(), 1);

        // A closed session must not turn a late acknowledge or permit into a failure.
        socket.onClose(1000, "closed");
        socket.acknowledge(message);
        socket.requestPermits(1);
        verify(session, times(2)).sendText(anyString(), any(Callback.class));
    }

    @DataProvider(name = "mixedCaseEnumArgs")
    public Object[][] mixedCaseEnumArgs() {
        // The V5 client enums are uppercase; the CLI must still accept the mixed-case v4 spellings
        // on the (sub)commands. picocli does not propagate case-insensitive parsing to subcommands,
        // so this guards the explicit per-command wiring in PulsarClientTool.
        return new Object[][] {
            {"-p", "Earliest"}, {"-p", "earliest"}, {"-p", "EARLIEST"}, {"-p", "Latest"},
            {"-t", "Exclusive"}, {"-t", "Shared"}, {"-t", "Failover"},
            {"-m", "NonDurable"}, {"-ca", "DISCARD"},
        };
    }

    @Test(dataProvider = "mixedCaseEnumArgs")
    public void testCaseInsensitiveEnumFlags(String flag, String value) {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", "pulsar://localhost:6650");
        PulsarClientTool tool = new PulsarClientTool(properties);
        // Must not throw a picocli ParameterException for the mixed-case enum value.
        tool.getCommander().parseArgs("consume", "-s", "sub", flag, value,
                "persistent://public/default/t");
    }

    @DataProvider(name = "readCompactedSubscriptions")
    public Object[][] readCompactedSubscriptions() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean readCompacted : new boolean[]{true, false}) {
            for (String subscriptionType : List.of("Exclusive", "Failover")) {
                cases.add(new Object[]{readCompacted, subscriptionType, "persistent://public/default/t", false});
                cases.add(new Object[]{readCompacted, subscriptionType, " persistent://public/default/t ", false});
                cases.add(new Object[]{readCompacted, subscriptionType, "persistent://public/default/t.* ", true});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "readCompactedSubscriptions")
    @SuppressWarnings("unchecked")
    public void testReadCompactedConsumer(boolean readCompacted, String subscriptionType,
                                         String topic, boolean regex) throws Exception {
        ClientBuilder clientBuilder = mock(ClientBuilder.class);
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        ConsumerBuilderImpl<ByteBuffer> builder = new ConsumerBuilderImpl<>(client, Schema.BYTEBUFFER);
        Consumer<ByteBuffer> consumer = mock(Consumer.class);
        Message<ByteBuffer> message = mock(Message.class);
        when(clientBuilder.build()).thenReturn(client);
        when(client.newConsumer(Schema.BYTEBUFFER)).thenReturn(builder);
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        ArgumentCaptor<ConsumerConfigurationData<ByteBuffer>> subscribed =
                ArgumentCaptor.forClass(ConsumerConfigurationData.class);
        when(client.subscribeAsync(subscribed.capture(), eq(Schema.BYTEBUFFER), isNull()))
                .thenReturn(CompletableFuture.completedFuture(consumer));
        when(consumer.receive(5, TimeUnit.SECONDS)).thenReturn(message);

        CmdConsume command = new CmdConsume();
        List<String> args = new ArrayList<>(List.of("-s", "sub", "-t", subscriptionType,
                "--hide-content", topic));
        if (regex) {
            args.add("--regex");
        }
        if (readCompacted) {
            args.add("--read-compacted");
        }
        new CommandLine(command).parseArgs(args.toArray(String[]::new));
        command.updateConfig(null, null, "pulsar://localhost:6650");
        command.updateV4Config(() -> clientBuilder);

        assertThat(command.run()).isZero();
        assertThat(subscribed.getAllValues()).hasSize(1);
        ConsumerConfigurationData<ByteBuffer> conf = subscribed.getValue();
        assertThat(conf.isReadCompacted()).isEqualTo(readCompacted);
        assertThat(conf.getSubscriptionName()).isEqualTo("sub");
        assertThat(conf.getSubscriptionType()).isEqualTo(SubscriptionType.valueOf(subscriptionType));
        if (regex) {
            assertThat(conf.getTopicsPattern().pattern()).isEqualTo(topic);
            assertThat(conf.getTopicNames()).isEmpty();
        } else {
            assertThat(conf.getTopicNames()).containsExactly("persistent://public/default/t");
            assertThat(conf.getTopicsPattern()).isNull();
        }
        verify(consumer).acknowledge(message);
        verify(message).release();
    }

    @DataProvider(name = "unsupportedCompactedConsumers")
    public Object[][] unsupportedCompactedConsumers() {
        return new Object[][] {
            {"pulsar://localhost:6650", "persistent://public/default/t", "Shared", "Exclusive or Failover"},
            {"pulsar://localhost:6650", "persistent://public/default/t", "Key_Shared", "Exclusive or Failover"},
            {"pulsar://localhost:6650", "non-persistent://public/default/t", "Exclusive", "persistent topic"},
            {"ws://localhost:8080", "persistent://public/default/t", "Exclusive", "binary protocol"},
            {"wss://localhost:8443", "persistent://public/default/t", "Exclusive", "binary protocol"},
        };
    }

    @Test(dataProvider = "unsupportedCompactedConsumers")
    public void testRejectsUnsupportedCompactedConsumer(String serviceUrl, String topic,
                                                       String subscriptionType, String error) {
        CmdConsume command = new CmdConsume();
        new CommandLine(command).parseArgs("-s", "sub", "-t", subscriptionType, "--read-compacted", topic);
        command.updateConfig(null, null, serviceUrl);

        assertThatThrownBy(command::run)
                .isInstanceOf(CommandLine.ParameterException.class)
                .hasMessageContaining("--read-compacted")
                .hasMessageContaining(error);
    }
}
