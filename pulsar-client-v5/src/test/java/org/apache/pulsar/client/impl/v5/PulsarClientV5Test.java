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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PulsarClientV5Test {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/client-close");

    private PulsarClientImpl v4;
    private PulsarClientV5 client;

    @BeforeMethod
    public void setup() {
        v4 = mock(PulsarClientImpl.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(v4.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        client = new PulsarClientV5(v4, "test", null);
    }

    @Test
    public void closesTheConsumersBeforeTheV4Client() throws Exception {
        CompletableFuture<Void> first = new CompletableFuture<>();
        CompletableFuture<Void> second = new CompletableFuture<>();
        client.registerConsumer(() -> first);
        client.registerConsumer(() -> second);

        CompletableFuture<Void> closed = client.closeAsync();
        first.completeExceptionally(new IllegalStateException("a failed close doesn't keep the client open"));
        verify(v4, never()).closeAsync();
        assertThat(closed).isNotDone();

        second.complete(null);
        closed.get(5, TimeUnit.SECONDS);
        verify(v4).closeAsync();
    }

    @Test
    public void closesTheV4ClientWhenAConsumerDoesNotFinishClosing() throws Exception {
        client.closeTimeout = Duration.ofMillis(100);
        client.registerConsumer(CompletableFuture::new);

        client.closeAsync().get(5, TimeUnit.SECONDS);
        verify(v4).closeAsync();
    }

    @Test
    public void closesAConsumerRegisteredWhileTheClientIsClosing() {
        client.registerConsumer(CompletableFuture::new);
        client.closeAsync();
        verify(v4, never()).closeAsync();

        PulsarClientV5.TrackedConsumer late = mock(PulsarClientV5.TrackedConsumer.class);
        client.registerConsumer(late);
        verify(late).closeAsync();
    }

    @DataProvider(name = "consumerTypes")
    public Object[][] consumerTypes() {
        return new Object[][]{{"queue"}, {"stream"}, {"checkpoint"}};
    }

    @Test(dataProvider = "consumerTypes")
    public void tracksAConsumerUntilItIsClosed(String consumerType) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("sub");
        AutoCloseable consumer = (switch (consumerType) {
            case "queue" -> {
                DagWatchClient dagWatch = mock(DagWatchClient.class);
                when(dagWatch.topicName()).thenReturn(TOPIC);
                yield ScalableQueueConsumer.createAsync(client, Schema.bytes(), conf, dagWatch,
                        ClientSegmentLayout.fromProto(new ScalableTopicDAG().setEpoch(0), TOPIC), null);
            }
            case "stream" -> ScalableStreamConsumer.createAsync(client, Schema.bytes(), conf,
                    mock(ScalableConsumerClient.class), TOPIC.toString(), List.of());
            case "checkpoint" -> ScalableCheckpointConsumer.createManagedAsync(client, Schema.bytes(),
                    TOPIC.toString(), mock(ScalableConsumerClient.class), List.of(), CheckpointV5.EARLIEST,
                    "consumer", null, Map.of());
            default -> throw new IllegalArgumentException(consumerType);
        }).get(5, TimeUnit.SECONDS);
        assertThat(client.consumers).hasSize(1);

        consumer.close();
        assertThat(client.consumers).isEmpty();
    }
}
