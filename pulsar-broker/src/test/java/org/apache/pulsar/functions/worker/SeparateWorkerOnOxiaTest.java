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
package org.apache.pulsar.functions.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.ByteArrayInputStream;
import java.util.Map;
import org.apache.pulsar.broker.service.SharedMultiBrokerPulsarBaseTest;
import org.apache.pulsar.broker.service.SharedMultiBrokerPulsarCluster;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.runtime.thread.ThreadRuntimeFactory;
import org.apache.pulsar.functions.runtime.thread.ThreadRuntimeFactoryConfig;
import org.apache.pulsar.functions.worker.scheduler.RoundRobinScheduler;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/** A functions worker that runs separately from the brokers, which use Oxia as the metadata store. */
@Test(groups = "functions-worker")
public class SeparateWorkerOnOxiaTest extends SharedMultiBrokerPulsarBaseTest {

    @Test(timeOut = 120000)
    public void testStart() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        PulsarFunctionTestTemporaryDirectory tempDirectory =
                PulsarFunctionTestTemporaryDirectory.create(getClass().getSimpleName());
        tempDirectory.useTemporaryDirectoriesForWorkerConfig(workerConfig);
        workerConfig.setPulsarServiceUrl(brokers.get(0).getBrokerServiceUrl());
        workerConfig.setPulsarWebServiceUrl(brokers.get(0).getWebServiceAddress());
        workerConfig.setPulsarFunctionsCluster(SharedMultiBrokerPulsarCluster.CLUSTER_NAME);
        workerConfig.setPulsarFunctionsNamespace(getNamespace());
        workerConfig.setClusterCoordinationTopicName("coordinate");
        workerConfig.setFunctionAssignmentTopicName("assignment");
        workerConfig.setFunctionMetadataTopicName("metadata");
        workerConfig.setSchedulerClassName(RoundRobinScheduler.class.getName());
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(ObjectMapperFactory.getMapper().getObjectMapper()
                .convertValue(new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setWorkerHostname("localhost");
        workerConfig.setWorkerPort(0);
        workerConfig.setWorkerId("separate-worker");
        workerConfig.setFailureCheckFreqMs(100);
        workerConfig.setInstanceLivenessCheckFreqMs(100);
        workerConfig.setTopicCompactionFrequencySec(1);
        workerConfig.setNumFunctionPackageReplicas(1);

        PulsarWorkerService workerService = new PulsarWorkerService();
        try {
            workerService.initAsStandalone(workerConfig);
            workerService.start(null, null, ErrorNotifier.getDefaultImpl());

            assertThat(workerService.isInitialized()).isTrue();
            Awaitility.await().untilAsserted(() -> assertThat(workerService.getLeaderService().isLeader()).isTrue());
            assertThatThrownBy(() -> workerService.getFunctions().uploadFunction(
                    new ByteArrayInputStream(new byte[]{1}), "path", null))
                    .isInstanceOf(RestException.class)
                    .hasMessageContaining("This functions worker can't store packages in BookKeeper");
        } finally {
            workerService.stop();
            tempDirectory.delete();
        }
    }
}
