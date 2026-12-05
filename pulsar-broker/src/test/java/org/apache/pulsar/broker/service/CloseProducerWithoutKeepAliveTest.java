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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.buffer.Unpooled;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * After the broker sends CommandCloseProducer, it must ignore the messages of that producer that are already in
 * flight, also when keepAliveIntervalSeconds is 0.
 */
@Test(groups = "broker")
public class CloseProducerWithoutKeepAliveTest extends BrokerTestBase {

    // The test passes with 30, which is the default
    private static final int KEEP_ALIVE_INTERVAL_SECONDS = 0;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setKeepAliveIntervalSeconds(KEEP_ALIVE_INTERVAL_SECONDS);
        baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test
    public void testUnloadKeepsConnectionForInFlightMessage() throws Exception {
        String unloadedTopic = "persistent://" + newTopicName();
        String otherTopic = "persistent://" + newTopicName();

        // The backoff keeps the producer of the unloaded topic disconnected while the test sends the message
        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrl())
                .startingBackoffInterval(5, TimeUnit.SECONDS)
                .build();
        ProducerImpl<String> unloaded = (ProducerImpl<String>) client.newProducer(Schema.STRING)
                .topic(unloadedTopic)
                .enableBatching(false)
                .create();
        ProducerImpl<String> other = (ProducerImpl<String>) client.newProducer(Schema.STRING)
                .topic(otherTopic)
                .enableBatching(false)
                .create();
        unloaded.send("before-unload");
        ClientCnx cnx = unloaded.getClientCnx();
        assertThat(other.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
        AbstractTopic brokerTopic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(unloadedTopic)
                .orElseThrow();
        long producerId = brokerTopic.getProducers().get(unloaded.getProducerName()).getProducerId();

        // The broker sends CommandCloseProducer to the producer of the unloaded topic
        admin.topics().unload(unloadedTopic);

        // Stands in for a message that the producer sent before it received CommandCloseProducer
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName(unloaded.getProducerName())
                .setSequenceId(1)
                .setPublishTime(System.currentTimeMillis());
        ByteBufPair inFlightSend = Commands.newSend(producerId, 1, 1, ChecksumType.None, metadata,
                Unpooled.wrappedBuffer("in-flight".getBytes(StandardCharsets.UTF_8)));
        cnx.ctx().writeAndFlush(inFlightSend).get(10, TimeUnit.SECONDS);

        // The broker handles the messages of a connection in order, so it has handled the message above when it
        // answers the message below
        other.send("after-unload");
        assertThat(cnx.ctx().channel().isActive()).as("connection of the client is active").isTrue();
        assertThat(other.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
    }
}
