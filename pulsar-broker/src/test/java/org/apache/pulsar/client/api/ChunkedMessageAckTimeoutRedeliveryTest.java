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

import static org.assertj.core.api.Assertions.assertThat;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class ChunkedMessageAckTimeoutRedeliveryTest extends ProducerConsumerBase {

    // branch-4.0 has no SharedPulsarBaseTest: run on the mocked broker of ProducerConsumerBase instead.
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /**
     * A partitioned topic gives a {@code MultiTopicsConsumerImpl}, which owns the ack-timeout tracker and tracks
     * {@code TopicMessageIdImpl} wrappers; the chunk sequences are registered by the inner {@code ConsumerImpl}
     * that assembles the message. When the wrapper of a chunked message times out, the redelivery request must
     * cover the whole chunk sequence, so that the broker redelivers every chunk and the client can reassemble
     * the message. Asking only for the id of the wrapper (the last chunk) would leave the message undeliverable:
     * see issue #28150.
     */
    @Test(timeOut = 60_000)
    public void testAckTimeoutRedeliversChunkedMessageOfPartitionedTopicSharedConsumer() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);

        byte[] payload = new byte[300];
        Arrays.fill(payload, (byte) 'x');

        try (Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .enableChunking(true)
                .chunkMaxMessageSize(100)
                .create();
             Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscriptionType(SubscriptionType.Shared)
                     .ackTimeout(1, TimeUnit.SECONDS)
                     .subscribe()) {

            producer.send(payload);

            Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(received).as("the chunked message is delivered").isNotNull();
            assertThat(received.getValue()).isEqualTo(payload);

            // The application does not acknowledge the message: the ack timeout must redeliver it in full
            Message<byte[]> redelivered = consumer.receive(15, TimeUnit.SECONDS);
            assertThat(redelivered).as("the chunked message is redelivered after the ack timeout").isNotNull();
            assertThat(redelivered.getValue()).isEqualTo(payload);
        }
    }
}
