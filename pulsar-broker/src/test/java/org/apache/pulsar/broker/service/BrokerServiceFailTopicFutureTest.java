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
import static org.mockito.Mockito.doReturn;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BrokerServiceFailTopicFutureTest {
    private PulsarTestContext context;

    @BeforeMethod
    public void setup() throws Exception {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setBrokerShutdownTimeoutMs(0L);
        config.setTopicLevelPoliciesEnabled(false);
        config.setSystemTopicEnabled(false);
        context = PulsarTestContext.builderForNonStartableContext().config(config).spyByDefault().build();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (context != null) {
            context.getBrokerService().getTopics().clear();
            context.close();
        }
    }

    @Test
    public void testFailTopicFutureCompletesFutureWhenExecutorIsShutDown() throws Exception {
        PulsarService pulsar = context.getPulsarService();
        BrokerService broker = context.getBrokerService();
        ScheduledExecutorService shutDown = Executors.newSingleThreadScheduledExecutor();
        shutDown.shutdown();
        doReturn(shutDown).when(pulsar).getExecutor();

        String topic = "persistent://public/default/fail-after-executor-shutdown";
        CompletableFuture<Optional<Topic>> topicFuture = new CompletableFuture<>();
        broker.getTopics().put(topic, topicFuture);

        RuntimeException loadFailure = new RuntimeException("load failed");
        broker.failTopicFuture(topic, topicFuture, loadFailure);

        assertThat(topicFuture).as("the topic future must be completed even though the executor is shut down")
                .failsWithin(Duration.ZERO).withThrowableOfType(ExecutionException.class).withCause(loadFailure);
        assertThat(broker.getTopics()).as("the failed topic future must be removed").doesNotContainKey(topic);
    }
}
