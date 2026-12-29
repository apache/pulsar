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
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ProducerOnlyScalableTopicControllerTest extends BrokerTestBase {
    private final BlockingQueue<Runnable> checks = new LinkedBlockingQueue<>();

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        baseSetup();
    }

    @Override
    protected void beforePulsarStart(PulsarService pulsar) throws Exception {
        super.beforePulsarStart(pulsar);
        // Capture the one-shot task and allow all other broker tasks to run on their normal executor.
        var timer = mock(ScheduledExecutorService.class, delegatesTo(pulsar.getExecutor()));
        doAnswer(call -> {
            checks.add(call.getArgument(0));
            return mock(ScheduledFuture.class);
        }).when(timer).schedule(any(Runnable.class), eq(5L), eq(TimeUnit.MINUTES));
        doReturn(timer).when(pulsar).getExecutor();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test
    public void testProducerOnlySegmentStartsController() throws Exception {
        String name = "topic://" + newTopicName();
        admin.scalableTopics().createScalableTopic(name, 1);
        try (var client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
             var producer = client.newProducer(Schema.bytes()).topic(name).create()) {
            producer.newMessage().value(new byte[]{1}).send();
            producer.newMessage().value(new byte[]{2}).send();
            var resources = pulsar.getPulsarResources().getScalableTopicResources();
            String lock = resources.controllerLockPath(TopicName.get(name));
            assertThat(resources.getStore().get(lock).get()).isEmpty();
            Runnable check = checks.poll(10, TimeUnit.SECONDS);
            assertThat(check).as("one five-minute owner check for the loaded segment").isNotNull();
            check.run();
            Awaitility.await().atMost(Duration.ofSeconds(10))
                    .until(() -> resources.getStore().get(lock).get().isPresent());
            assertThat(checks).isEmpty();
        }
    }
}
