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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.testng.annotations.Test;

public class BuildersTest {

    @Test
    public void clientBuilderTest() {
        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder().ioThreads(10)
                .maxNumberOfRejectedRequestPerConnection(200).serviceUrl("pulsar://service:6650");

        assertFalse(clientBuilder.conf.isUseTls());
        assertEquals(clientBuilder.conf.getServiceUrl(), "pulsar://service:6650");

        ClientBuilderImpl b2 = (ClientBuilderImpl) clientBuilder.clone();
        assertNotSame(b2, clientBuilder);

        b2.serviceUrl("pulsar://other-broker:6650");

        assertEquals(clientBuilder.conf.getServiceUrl(), "pulsar://service:6650");
        assertEquals(b2.conf.getServiceUrl(), "pulsar://other-broker:6650");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void enableTlsTest() {
        ClientBuilderImpl builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("pulsar://service:6650");
        assertFalse(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "pulsar://service:6650");

        builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("http://service:6650");
        assertFalse(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "http://service:6650");

        builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("pulsar+ssl://service:6650");
        assertTrue(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "pulsar+ssl://service:6650");

        builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("https://service:6650");
        assertTrue(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "https://service:6650");

        builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("pulsar://service:6650").enableTls(true);
        assertTrue(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "pulsar://service:6650");

        builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl("pulsar+ssl://service:6650").enableTls(false);
        assertTrue(builder.conf.isUseTls());
        assertEquals(builder.conf.getServiceUrl(), "pulsar+ssl://service:6650");
    }

    @Test
    public void readerBuilderLoadConfTest() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl("pulsar://localhost:6650").build();
        String topicName = "test_src";
        MessageId messageId = new MessageIdImpl(1, 2, 3);
        Map<String, Object> config = new HashMap<>();
        config.put("topicNames", Set.of(topicName));
        config.put("receiverQueueSize", 2000);
        ReaderBuilderImpl<byte[]> builder = (ReaderBuilderImpl<byte[]>) client.newReader()
            .startMessageId(messageId)
            .loadConf(config);

        Class<?> clazz = builder.getClass();
        Field conf = clazz.getDeclaredField("conf");
        conf.setAccessible(true);
        Object obj = conf.get(builder);
        assertTrue(obj instanceof ReaderConfigurationData);
        assertEquals(((ReaderConfigurationData) obj).getTopicName(), topicName);
        assertEquals(((ReaderConfigurationData) obj).getStartMessageId(), messageId);
    }

    @Test(expectedExceptions = {PulsarClientException.class}, expectedExceptionsMessageRegExp =
            ".* must be specified but they cannot be specified at the same time.*")
    public void shouldNotSetTwoOptAtTheSameTime() throws Exception {
        PulsarClient client = PulsarClient.builder().serviceUrl("pulsar://localhost:6650").build();
        try (Reader<?> reader = client.newReader().topic("abc").startMessageId(MessageId.latest)
                .startMessageFromRollbackDuration(10, TimeUnit.HOURS).create()) {
            // no-op
        } finally {
            client.close();
        }
    }

    @Test(expectedExceptions = {PulsarClientException.class}, expectedExceptionsMessageRegExp =
            ".* must be specified but they cannot be specified at the same time.*")
    public void shouldSetOneStartOpt() throws Exception {
        PulsarClient client = PulsarClient.builder().serviceUrl("pulsar://localhost:6650").build();
        try (Reader<?> reader = client.newReader().topic("abc").create()) {
            // no-op
        } finally {
            client.close();
        }
    }

    @Test
    public void testLoadConfRejectsAutoUpdatePartitionsIntervalBelowOneSecond() {
        ProducerBuilderImpl<byte[]> producerBuilder = new ProducerBuilderImpl<>(null, Schema.BYTES);
        ConsumerBuilderImpl<byte[]> consumerBuilder = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        ReaderBuilderImpl<byte[]> readerBuilder = new ReaderBuilderImpl<>(null, Schema.BYTES);

        for (int interval : new int[]{0, -1}) {
            Map<String, Object> config = Map.of("autoUpdatePartitionsIntervalSeconds", interval);
            assertThatThrownBy(() -> producerBuilder.loadConf(config), "producer, interval %s", interval)
                    .rootCause().isInstanceOf(IllegalArgumentException.class).hasMessageContaining("interval");
            assertThatThrownBy(() -> consumerBuilder.loadConf(config), "consumer, interval %s", interval)
                    .rootCause().isInstanceOf(IllegalArgumentException.class).hasMessageContaining("interval");
            assertThatThrownBy(() -> readerBuilder.loadConf(config), "reader, interval %s", interval)
                    .rootCause().isInstanceOf(IllegalArgumentException.class).hasMessageContaining("interval");
        }

        Map<String, Object> config = Map.of("autoUpdatePartitionsIntervalSeconds", 1);
        producerBuilder.loadConf(config);
        consumerBuilder.loadConf(config);
        readerBuilder.loadConf(config);
        assertThat(producerBuilder.getConf().getAutoUpdatePartitionsIntervalSeconds()).isEqualTo(1);
        assertThat(consumerBuilder.getConf().getAutoUpdatePartitionsIntervalSeconds()).isEqualTo(1);
        assertThat(readerBuilder.getConf().getAutoUpdatePartitionsIntervalSeconds()).isEqualTo(1);
    }

    @Test
    public void testAutoUpdatePartitionsIntervalIsCheckedInSeconds() {
        ProducerBuilderImpl<byte[]> producerBuilder = new ProducerBuilderImpl<>(null, Schema.BYTES);
        ConsumerBuilderImpl<byte[]> consumerBuilder = new ConsumerBuilderImpl<>(null, Schema.BYTES);

        // 999 ms would be stored as 0 seconds
        assertThatThrownBy(() -> producerBuilder.autoUpdatePartitionsInterval(999, TimeUnit.MILLISECONDS))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> consumerBuilder.autoUpdatePartitionsInterval(999, TimeUnit.MILLISECONDS))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
