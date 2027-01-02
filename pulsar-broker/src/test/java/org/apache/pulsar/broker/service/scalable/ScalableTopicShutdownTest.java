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
package org.apache.pulsar.broker.service.scalable;

import static org.apache.pulsar.broker.service.scalable.TransportCnxMocks.openCnx;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class ScalableTopicShutdownTest {

    @Test
    public void testBrokerCloseCancelsConsumerGraceTimer() throws Exception {
        try (var context = PulsarTestContext.builder().configCustomizer(config -> {
            config.setScalableTopicsEnabled(true);
            config.setScalableTopicAutoScaleEnabled(false);
            // Make the grace timer easy to distinguish from other tasks on the shared executor.
            config.setScalableTopicConsumerSessionGracePeriodSeconds(86400);
        }).build()) {
            var pulsar = context.getPulsarService();
            var service = pulsar.getBrokerService().getScalableTopicService();
            var resources = pulsar.getPulsarResources().getScalableTopicResources();
            var topic = TopicName.get("topic://tenant/ns/shutdown");
            resources.createScalableTopicAsync(topic, ScalableTopicController.createInitialMetadata(1, 4, Map.of()))
                    .get(10, TimeUnit.SECONDS);
            var cnx = openCnx();
            service.registerConsumer(topic, "sub", "one", 1, ScalableConsumerType.CHECKPOINT, cnx)
                    .get(10, TimeUnit.SECONDS);

            var executor = (ScheduledThreadPoolExecutor) pulsar.getExecutor();
            var before = Set.copyOf(executor.getQueue());
            service.onConsumerDisconnect(topic, "sub", "one", cnx);
            var timers = executor.getQueue().stream()
                    .filter(task -> !before.contains(task) && task instanceof ScheduledFuture<?> timer
                            && timer.getDelay(TimeUnit.HOURS) > 12)
                    .toList();
            assertThat(timers).hasSize(1);

            // Cancelling after shutdown can leave the timer in the queue until its deadline.
            var closing = pulsar.closeAsync();
            assertThat(executor.isShutdown()).isTrue();
            assertThat(executor.getQueue()).as("pending grace timer at executor shutdown")
                    .doesNotContain(timers.getFirst());
            closing.get(10, TimeUnit.SECONDS);
        }
    }
}
