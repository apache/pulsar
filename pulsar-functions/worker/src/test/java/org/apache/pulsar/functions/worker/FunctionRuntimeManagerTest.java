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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.pulsar.client.admin.Functions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Sinks;
import org.apache.pulsar.client.admin.Sources;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.functions.WorkerInfo;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsDataImpl;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsImpl;
import org.apache.pulsar.common.policies.data.FunctionStatsImpl;
import org.apache.pulsar.common.policies.data.WorkerFunctionInstanceStats;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.instance.AuthenticationConfig;
import org.apache.pulsar.functions.instance.InstanceConfig;
import org.apache.pulsar.functions.proto.Assignment;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionMetaData;
import org.apache.pulsar.functions.proto.FunctionState;
import org.apache.pulsar.functions.proto.Instance;
import org.apache.pulsar.functions.proto.MetricsData;
import org.apache.pulsar.functions.runtime.RuntimeFactory;
import org.apache.pulsar.functions.runtime.RuntimeSpawner;
import org.apache.pulsar.functions.runtime.kubernetes.KubernetesRuntime;
import org.apache.pulsar.functions.runtime.kubernetes.KubernetesRuntimeFactory;
import org.apache.pulsar.functions.runtime.kubernetes.KubernetesRuntimeFactoryConfig;
import org.apache.pulsar.functions.runtime.process.ProcessRuntimeFactory;
import org.apache.pulsar.functions.runtime.thread.ThreadRuntimeFactory;
import org.apache.pulsar.functions.runtime.thread.ThreadRuntimeFactoryConfig;
import org.apache.pulsar.functions.secretsproviderconfigurator.SecretsProviderConfigurator;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.worker.rest.api.WorkerImpl;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.annotations.Test;

@CustomLog
public class FunctionRuntimeManagerTest {
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";

    private static FunctionMetaData createFunctionMetaData(String tenant, String namespace, String name) {
        FunctionMetaData fmd = new FunctionMetaData();
        fmd.setFunctionDetails().setTenant(tenant).setNamespace(namespace).setName(name);
        return fmd;
    }

    private static Assignment createAssignment(String workerId, FunctionMetaData function, int instanceId) {
        Assignment assignment = new Assignment();
        assignment.setWorkerId(workerId);
        assignment.setInstance().setFunctionMetaData().copyFrom(function);
        assignment.getInstance().setInstanceId(instanceId);
        return assignment;
    }

    private static Instance createInstance(FunctionMetaData function, int instanceId) {
        Instance instance = new Instance();
        instance.setFunctionMetaData().copyFrom(function);
        instance.setInstanceId(instanceId);
        return instance;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testProcessAssignmentUpdateAddFunctions() throws Exception {

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");
        workerConfig.setFunctionAssignmentTopicName("assignments");

        PulsarClient pulsarClient = mock(PulsarClient.class);
        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());
        doReturn(mock(Reader.class)).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();
        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            // test new assignment add functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = spy(new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class)));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            FunctionMetaData function2 = createFunctionMetaData("test-tenant", "test-namespace", "func-2");

            Assignment assignment1 = createAssignment("worker-1", function1, 0);
            Assignment assignment2 = createAssignment("worker-2", function2, 0);

            List<Assignment> assignments = new LinkedList<>();
            assignments.add(assignment1);
            assignments.add(assignment2);

            functionRuntimeManager.processAssignment(assignment1);
            functionRuntimeManager.processAssignment(assignment2);

            verify(functionRuntimeManager, times(2)).setAssignment(any(Assignment.class));
            verify(functionRuntimeManager, times(0)).deleteAssignment(any(Assignment.class));
            assertEquals(functionRuntimeManager.workerIdToAssignments.size(), 2);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-1:0"), assignment1);
            assertEquals(functionRuntimeManager.workerIdToAssignments.get("worker-2")
                    .get("test-tenant/test-namespace/func-2:0"), assignment2);
            verify(functionActioner, times(1)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner).startFunction(argThat(
                    functionRuntimeInfo -> Arrays.equals(
                            functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().toByteArray(),
                            function1.toByteArray())));
            verify(functionActioner, times(0)).stopFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 1);
            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getFunctionInstance().toByteArray(),
                    createInstance(function1, 0).toByteArray());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testProcessAssignmentUpdateDeleteFunctions() throws Exception {

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        PulsarClient pulsarClient = mock(PulsarClient.class);
        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());
        doReturn(mock(Reader.class)).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();

        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);


            // test new assignment delete functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = spy(new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class)));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            FunctionMetaData function2 = createFunctionMetaData("test-tenant", "test-namespace", "func-2");

            // Delete this assignment
            Assignment assignment1 = createAssignment("worker-1", function1, 0);
            Assignment assignment2 = createAssignment("worker-2", function2, 0);

            // add existing assignments
            functionRuntimeManager.setAssignment(assignment1);
            functionRuntimeManager.setAssignment(assignment2);
            reset(functionRuntimeManager);

            functionRuntimeManager.functionRuntimeInfos.put(
                    "test-tenant/test-namespace/func-1:0",
                    new FunctionRuntimeInfo().setFunctionInstance(createInstance(function1, 0)));

            functionRuntimeManager.processAssignment(assignment1);
            functionRuntimeManager.processAssignment(assignment2);

            functionRuntimeManager
                    .deleteAssignment(FunctionCommon.getFullyQualifiedInstanceId(assignment1.getInstance()));
            verify(functionRuntimeManager, times(0)).setAssignment(any(Assignment.class));
            verify(functionRuntimeManager, times(1)).deleteAssignment(any(String.class));

            assertEquals(functionRuntimeManager.workerIdToAssignments.size(), 1);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-2").get("test-tenant/test-namespace/func-2:0"), assignment2);

            verify(functionActioner, times(0)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(1)).terminateFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner).terminateFunction(argThat(
                    functionRuntimeInfo -> Arrays.equals(
                            functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().toByteArray(),
                            function1.toByteArray())));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 0);
        }
    }

    // The termination of a deleted function deletes its subscriptions. An instance on another worker can recreate them
    // until that worker stops it, such as an instance that still restarts after an update, so every worker that ran
    // instances of the function terminates it once its own instances are stopped and it has read the deletes of all of
    // them, in whichever order the leader deletes them.
    @Test
    public void testDeleteFunctionWithInstancesOnSeveralWorkers() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(mock(PulsarClient.class)).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();
        FunctionMetaDataManager functionMetaDataManager = mock(FunctionMetaDataManager.class);

        try (MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito.mockStatic(RuntimeFactory.class)) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    functionMetaDataManager,
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            // func-1 has instances 0 and 1 on this worker and instance 2 on worker-2
            FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            List<Assignment> assignments1 = List.of(createAssignment("worker-1", function1, 0),
                    createAssignment("worker-1", function1, 1), createAssignment("worker-2", function1, 2));
            // func-2 has instance 0 on this worker and instance 1 on worker-2
            FunctionMetaData function2 = createFunctionMetaData("test-tenant", "test-namespace", "func-2");
            List<Assignment> assignments2 = List.of(createAssignment("worker-1", function2, 0),
                    createAssignment("worker-2", function2, 1));
            for (List<Assignment> assignments : List.of(assignments1, assignments2)) {
                for (Assignment assignment : assignments) {
                    functionRuntimeManager.setAssignment(assignment);
                    if (assignment.getWorkerId().equals("worker-1")) {
                        functionRuntimeManager.functionRuntimeInfos.put(
                                FunctionCommon.getFullyQualifiedInstanceId(assignment.getInstance()),
                                new FunctionRuntimeInfo().setFunctionInstance(assignment.getInstance()));
                    }
                }
            }

            // the instances on this worker are deleted first: it stops them, and terminates func-1 once it reads the
            // delete of its last instance
            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignments1.get(0).getInstance()));
            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignments1.get(1).getInstance()));
            verify(functionActioner, times(2)).stopFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, never()).terminateFunction(any(FunctionRuntimeInfo.class));

            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignments1.get(2).getInstance()));
            verify(functionActioner, times(2)).stopFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner).terminateFunction(argThat(functionRuntimeInfo ->
                    isInstance(functionRuntimeInfo, "func-1", 1)));
            assertTrue(functionRuntimeManager.stoppedDeletedFunctions.isEmpty());

            // the instance on the other worker is deleted first: this worker terminates func-2 when it deletes its own
            // instance, as before
            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignments2.get(1).getInstance()));
            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignments2.get(0).getInstance()));
            verify(functionActioner, times(2)).stopFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner).terminateFunction(argThat(functionRuntimeInfo ->
                    isInstance(functionRuntimeInfo, "func-2", 0)));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 0);
            assertTrue(functionRuntimeManager.workerIdToAssignments.isEmpty());
        }
    }

    // A function that is created again before this worker reads the delete of the last instance of its previous
    // incarnation keeps its subscriptions
    @Test
    public void testDeletedFunctionCreatedAgainIsNotTerminated() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(mock(PulsarClient.class)).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();
        FunctionMetaDataManager functionMetaDataManager = mock(FunctionMetaDataManager.class);

        try (MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito.mockStatic(RuntimeFactory.class)) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    functionMetaDataManager,
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            Assignment local = createAssignment("worker-1", function, 0);
            Assignment remote = createAssignment("worker-2", function, 1);
            functionRuntimeManager.setAssignment(local);
            functionRuntimeManager.setAssignment(remote);
            functionRuntimeManager.functionRuntimeInfos.put(
                    FunctionCommon.getFullyQualifiedInstanceId(local.getInstance()),
                    new FunctionRuntimeInfo().setFunctionInstance(local.getInstance()));

            functionRuntimeManager.deleteAssignment(FunctionCommon.getFullyQualifiedInstanceId(local.getInstance()));
            verify(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));

            when(functionMetaDataManager.containsFunction("test-tenant", "test-namespace", "func-1")).thenReturn(true);
            functionRuntimeManager.deleteAssignment(FunctionCommon.getFullyQualifiedInstanceId(remote.getInstance()));
            verify(functionActioner, never()).terminateFunction(any(FunctionRuntimeInfo.class));
            assertTrue(functionRuntimeManager.stoppedDeletedFunctions.isEmpty());
        }
    }

    // The leader terminates a function when it deletes the instance of another worker, whose instance still uses the
    // subscription until that worker reads the delete: the subscription delete retries meanwhile, which must not hold
    // up the processing of the assignments
    @Test
    public void testSubscriptionCleanupDoesNotBlockAssignmentProcessing() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        String inputTopic = "persistent://test-tenant/test-namespace/input";
        String subscription = "test-subscription";
        CountDownLatch subscriptionInUse = new CountDownLatch(1);
        PulsarAdmin brokerAdmin = mock(PulsarAdmin.class);
        Topics topics = mock(Topics.class);
        doReturn(topics).when(brokerAdmin).topics();
        doAnswer(invocation -> {
            subscriptionInUse.await();
            return null;
        }).when(topics).deleteSubscription(inputTopic, subscription);

        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(mock(PulsarClient.class)).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();
        doReturn(brokerAdmin).when(workerService).getBrokerAdmin();

        try (MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito.mockStatic(RuntimeFactory.class)) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            // func-1 has instance 0 on this worker and instance 1 on worker-2
            FunctionMetaData function = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            function.getFunctionDetails().setSource().setCleanupSubscription(true)
                    .setSubscriptionName(subscription).putInputSpecs(inputTopic);
            Assignment myAssignment = createAssignment("worker-1", function, 0);
            Assignment otherAssignment = createAssignment("worker-2", function, 1);
            functionRuntimeManager.setAssignment(myAssignment);
            functionRuntimeManager.setAssignment(otherAssignment);
            functionRuntimeManager.functionRuntimeInfos.put(
                    FunctionCommon.getFullyQualifiedInstanceId(myAssignment.getInstance()),
                    new FunctionRuntimeInfo().setFunctionInstance(myAssignment.getInstance()));

            try {
                functionRuntimeManager.deleteAssignment(
                        FunctionCommon.getFullyQualifiedInstanceId(myAssignment.getInstance()));
                // the delete of worker-2's instance terminates the function while worker-2 still uses its
                // subscription
                // A regression would block the delete, so it doesn't run on the common pool
                @Cleanup("shutdownNow")
                ExecutorService deleteExecutor = Executors.newSingleThreadExecutor();
                CompletableFuture.runAsync(() -> functionRuntimeManager.deleteAssignment(
                        FunctionCommon.getFullyQualifiedInstanceId(otherAssignment.getInstance())), deleteExecutor)
                        .get(10, TimeUnit.SECONDS);
                verify(functionActioner).terminateFunction(argThat(functionRuntimeInfo ->
                        isInstance(functionRuntimeInfo, "func-1", 0)));
                assertTrue(functionRuntimeManager.getCurrentAssignments().isEmpty());
                // the subscription delete runs meanwhile
                Awaitility.await().untilAsserted(() -> verify(topics).deleteSubscription(inputTopic, subscription));
            } finally {
                subscriptionInUse.countDown();
            }
        }
    }

    // The subscription deletes of a terminated function retry for a long time, so closing the worker interrupts them:
    // they must neither retry nor go on with the function's other subscriptions, which would leak the cleanup thread
    // past the worker and its admin client
    @Test
    public void testCloseStopsSubscriptionCleanup() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        String inputTopic1 = "persistent://test-tenant/test-namespace/input-1";
        String inputTopic2 = "persistent://test-tenant/test-namespace/input-2";
        String subscription = "test-subscription";
        Map<String, AtomicInteger> deleteAttempts = new ConcurrentHashMap<>();
        PulsarAdmin brokerAdmin = mock(PulsarAdmin.class);
        Topics topics = mock(Topics.class);
        doReturn(topics).when(brokerAdmin).topics();
        // the subscription stays in use, so every delete fails and is retried
        doAnswer(invocation -> {
            deleteAttempts.computeIfAbsent(invocation.getArgument(0), topic -> new AtomicInteger())
                    .incrementAndGet();
            throw new PulsarAdminException("Subscription has active consumers");
        }).when(topics).deleteSubscription(anyString(), eq(subscription));
        doThrow(new PulsarAdminException("stats unavailable")).when(topics).getStats(anyString());

        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(mock(PulsarClient.class)).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();
        doReturn(brokerAdmin).when(workerService).getBrokerAdmin();

        try (MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito.mockStatic(RuntimeFactory.class)) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            function.getFunctionDetails().setSource().setCleanupSubscription(true)
                    .setSubscriptionName(subscription);
            function.getFunctionDetails().getSource().putInputSpecs(inputTopic1);
            function.getFunctionDetails().getSource().putInputSpecs(inputTopic2);
            Assignment assignment = createAssignment("worker-1", function, 0);
            functionRuntimeManager.setAssignment(assignment);
            functionRuntimeManager.functionRuntimeInfos.put(
                    FunctionCommon.getFullyQualifiedInstanceId(assignment.getInstance()),
                    new FunctionRuntimeInfo().setFunctionInstance(assignment.getInstance()));

            functionRuntimeManager.deleteAssignment(
                    FunctionCommon.getFullyQualifiedInstanceId(assignment.getInstance()));
            // the cleanup waits to retry the delete of the first subscription
            Awaitility.await().until(() -> !deleteAttempts.isEmpty());

            functionRuntimeManager.close();

            Map<String, Integer> attemptsAtClose = new HashMap<>();
            deleteAttempts.forEach((topic, attempts) -> attemptsAtClose.put(topic, attempts.get()));
            assertThat(attemptsAtClose).hasSize(1);
            // a retry would come within a second
            Awaitility.await().during(Duration.ofMillis(2500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(deleteAttempts).containsOnlyKeys(attemptsAtClose.keySet());
                deleteAttempts.forEach((topic, attempts) ->
                        assertThat(attempts.get()).isEqualTo(attemptsAtClose.get(topic)));
            });
        }
    }

    private static boolean isInstance(FunctionRuntimeInfo functionRuntimeInfo, String functionName, int instanceId) {
        Instance instance = functionRuntimeInfo.getFunctionInstance();
        return instance.getFunctionMetaData().getFunctionDetails().getName().equals(functionName)
                && instance.getInstanceId() == instanceId;
    }

    private void mockRuntimeFactory(MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic) {
        runtimeFactoryMockedStatic
                .when(() -> RuntimeFactory.getFuntionRuntimeFactory(eq(ThreadRuntimeFactory.class.getName())))
                .thenAnswer((Answer<ThreadRuntimeFactory>) invocation -> new ThreadRuntimeFactory());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testProcessAssignmentUpdateModifyFunctions() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        PulsarClient pulsarClient = mock(PulsarClient.class);
        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());
        doReturn(mock(Reader.class)).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();

        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);
            // test new assignment update functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
            FunctionMetaData function2 = createFunctionMetaData("test-tenant", "test-namespace", "func-2");

            Assignment assignment1 = createAssignment("worker-1", function1, 0);
            Assignment assignment2 = createAssignment("worker-2", function2, 0);

            // add existing assignments
            functionRuntimeManager.setAssignment(assignment1);
            functionRuntimeManager.setAssignment(assignment2);
            reset(functionActioner);

            Assignment assignment3 = createAssignment("worker-1", function2, 0);

            functionRuntimeManager.functionRuntimeInfos.put(
                    "test-tenant/test-namespace/func-1:0",
                    new FunctionRuntimeInfo().setFunctionInstance(createInstance(function1, 0)));
            functionRuntimeManager.functionRuntimeInfos.put(
                    "test-tenant/test-namespace/func-2:0",
                    new FunctionRuntimeInfo().setFunctionInstance(createInstance(function2, 0)));

            functionRuntimeManager.processAssignment(assignment1);
            functionRuntimeManager.processAssignment(assignment3);

            verify(functionActioner, times(1)).stopFunction(any(FunctionRuntimeInfo.class));
            // make sure terminate is not called since this is a update operation
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));

            verify(functionActioner).stopFunction(argThat(
                    functionRuntimeInfo -> Arrays.equals(
                            functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().toByteArray(),
                            function2.toByteArray())));

            verify(functionActioner, times(1)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner).startFunction(argThat(
                    functionRuntimeInfo -> Arrays.equals(
                            functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().toByteArray(),
                            function2.toByteArray())));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 2);
            assertEquals(functionRuntimeManager.workerIdToAssignments.size(), 1);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-1:0"), assignment1);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-2:0"), assignment3);

            reset(functionActioner);

            // add a stop
            FunctionMetaData function2Stopped = new FunctionMetaData().copyFrom(function2);
            function2Stopped.putInstanceStates(0, FunctionState.STOPPED);

            Assignment assignment4 = createAssignment("worker-1", function2Stopped, 0);

            functionRuntimeManager.processAssignment(assignment4);

            verify(functionActioner, times(1)).stopFunction(any(FunctionRuntimeInfo.class));
            // make sure terminate is not called since this is a update operation
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));

            verify(functionActioner).stopFunction(argThat(functionRuntimeInfo ->
                    Arrays.equals(functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().toByteArray(),
                            function2.toByteArray())));

            verify(functionActioner, times(0)).startFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 2);
            assertEquals(functionRuntimeManager.workerIdToAssignments.size(), 1);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-1:0"), assignment1);
            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-2:0"), assignment4);
        }

    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReassignment() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");

        PulsarClient pulsarClient = mock(PulsarClient.class);
        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());
        doReturn(mock(Reader.class)).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();

        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            // test new assignment update functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");

            Assignment assignment1 = createAssignment("worker-1", function1, 0);

            /** Test transfer from me to other worker **/

            // add existing assignments
            functionRuntimeManager.setAssignment(assignment1);

            // new assignment with different worker
            Assignment assignment2 = createAssignment("worker-2", function1, 0);

            FunctionRuntimeInfo functionRuntimeInfo = new FunctionRuntimeInfo()
                    .setFunctionInstance(createInstance(function1, 0));
            functionRuntimeManager.functionRuntimeInfos.put(
                    "test-tenant/test-namespace/func-1:0", functionRuntimeInfo);

            functionRuntimeManager.processAssignment(assignment2);

            verify(functionActioner, times(0)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(1)).stopFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-2").get("test-tenant/test-namespace/func-1:0"), assignment2);
            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 0);
            assertNull(functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0"));

            /** Test transfer from other worker to me **/
            reset(functionActioner);
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            Assignment assignment3 = createAssignment("worker-1", function1, 0);

            functionRuntimeManager.processAssignment(assignment3);

            verify(functionActioner, times(1)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).stopFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-1:0"), assignment3);
            assertNull(functionRuntimeManager.workerIdToAssignments
                    .get("worker-2"));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 1);
            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getFunctionInstance().toByteArray(),
                    functionRuntimeInfo.getFunctionInstance().toByteArray());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRuntimeManagerInitialize() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");
        workerConfig.setFunctionAssignmentTopicName("assignments");

        FunctionMetaData function1 = createFunctionMetaData("test-tenant", "test-namespace", "func-1");
        FunctionMetaData function2 = createFunctionMetaData("test-tenant", "test-namespace", "func-2");

        Assignment assignment1 = createAssignment("worker-1", function1, 0);
        Assignment assignment2 = createAssignment("worker-1", function2, 0);
        Assignment assignment3 = createAssignment("worker-1", function2, 0);

        List<Message<byte[]>> messageList = new LinkedList<>();
        MessageMetadata metadata = new MessageMetadata();

        MessageId messageId1 = new MessageIdImpl(0, 1, -1);
        Message message1 = spy(new MessageImpl("foo", messageId1.toString(),
                new HashMap<>(), Unpooled.copiedBuffer(assignment1.toByteArray()), null, metadata));
        doReturn(FunctionCommon.getFullyQualifiedInstanceId(assignment1.getInstance())).when(message1).getKey();

        MessageId messageId2 = new MessageIdImpl(0, 2, -1);
        Message message2 = spy(new MessageImpl("foo", messageId2.toString(),
                new HashMap<>(), Unpooled.copiedBuffer(assignment2.toByteArray()), null, metadata));
        doReturn(FunctionCommon.getFullyQualifiedInstanceId(assignment2.getInstance())).when(message2).getKey();

        // delete function2
        MessageId messageId3 = new MessageIdImpl(0, 3, -1);
        Message message3 = spy(new MessageImpl("foo", messageId3.toString(),
                new HashMap<>(), Unpooled.copiedBuffer("".getBytes()), null, metadata));
        doReturn(FunctionCommon.getFullyQualifiedInstanceId(assignment3.getInstance())).when(message3).getKey();

        messageList.add(message1);
        messageList.add(message2);
        messageList.add(message3);

        PulsarClient pulsarClient = mock(PulsarClient.class);

        Reader<byte[]> reader = mock(Reader.class);

        Iterator<Message<byte[]>> it = messageList.iterator();

        when(reader.readNext()).thenAnswer(new Answer<Message<byte[]>>() {
            @Override
            public Message<byte[]> answer(InvocationOnMock invocationOnMock) throws Throwable {
                return it.next();
            }
        });

        when(reader.readNextAsync()).thenAnswer(new Answer<CompletableFuture<Message<byte[]>>>() {
            @Override
            public CompletableFuture<Message<byte[]>> answer(InvocationOnMock invocationOnMock) throws Throwable {
                return new CompletableFuture<>();
            }
        });

        when(reader.hasMessageAvailable()).thenAnswer(new Answer<Boolean>() {
            @Override
            public Boolean answer(InvocationOnMock invocationOnMock) throws Throwable {
                return it.hasNext();
            }
        });

        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).readerName(anyString());
        doReturn(readerBuilder).when(readerBuilder).subscriptionRolePrefix(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());

        doReturn(reader).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();

        ErrorNotifier errorNotifier = mock(ErrorNotifier.class);

        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            mockRuntimeFactory(runtimeFactoryMockedStatic);

            // test new assignment add functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    errorNotifier);
            FunctionActioner functionActioner = spy(functionRuntimeManager.getFunctionActioner());
            doNothing().when(functionActioner).startFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).stopFunction(any(FunctionRuntimeInfo.class));
            doNothing().when(functionActioner).terminateFunction(any(FunctionRuntimeInfo.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            assertEquals(functionRuntimeManager.initialize(), messageId3);

            assertEquals(functionRuntimeManager.workerIdToAssignments.size(), 1);
            verify(functionActioner, times(1)).startFunction(any(FunctionRuntimeInfo.class));

            // verify stop function is called zero times because we don't want to unnecessarily restart any functions
            // during initialization
            verify(functionActioner, times(0)).stopFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));

            verify(functionActioner).startFunction(
                    argThat(functionRuntimeInfo -> Arrays.equals(
                            functionRuntimeInfo.getFunctionInstance().toByteArray(),
                            assignment1.getInstance().toByteArray())));

            assertEquals(functionRuntimeManager.functionRuntimeInfos.size(), 1);
            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getFunctionInstance().toByteArray(),
                    createInstance(function1, 0).toByteArray());

            // verify no errors occurred
            verify(errorNotifier, times(0)).triggerError(any());
        }
    }

    @Test
    public void testUnavailableProcessInstanceStats() throws Exception {
        WorkerConfig config = new WorkerConfig().setWorkerId("worker-1")
                .setFunctionRuntimeFactoryClassName(ProcessRuntimeFactory.class.getName())
                .setFunctionRuntimeFactoryConfigs(Map.of("javaInstanceJarLocation", "instance.jar",
                        "pythonInstanceLocation", "instance.py"));
        PulsarWorkerService worker = mock(PulsarWorkerService.class);
        when(worker.isInitialized()).thenReturn(true);
        when(worker.getWorkerConfig()).thenReturn(config);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Functions functions = mock(Functions.class);
        when(worker.getFunctionAdmin()).thenReturn(admin);
        when(admin.functions()).thenReturn(functions);
        @Cleanup
        FunctionRuntimeManager manager = new FunctionRuntimeManager(config, worker, null, null, null, null,
                null, mock(WorkerStatsManager.class), null);
        when(worker.getFunctionRuntimeManager()).thenReturn(manager);
        WorkerImpl workers = new WorkerImpl(() -> worker);
        FunctionMetaData function = createFunctionMetaData("tenant", "ns", "fn");
        function.getFunctionDetails().setRuntime(FunctionDetails.Runtime.JAVA).setParallelism(2);
        Assignment local = createAssignment(config.getWorkerId(), function, 0);
        manager.setAssignment(local);
        manager.setAssignment(createAssignment("worker-2", function, 1));

        // Before the process starts, its metrics request fails because there is no gRPC stub.
        InstanceConfig instance = new InstanceConfig();
        instance.setFunctionDetails(function.getFunctionDetails());
        RuntimeSpawner spawner = new RuntimeSpawner(instance, "fn.jar", "fn.jar", null, null,
                manager.getRuntimeFactory(), 0);
        manager.functionRuntimeInfos.put(FunctionCommon.getFullyQualifiedInstanceId(local.getInstance()),
                new FunctionRuntimeInfo().setFunctionInstance(local.getInstance()).setRuntimeSpawner(spawner));
        FunctionInstanceStatsDataImpl remote = new FunctionInstanceStatsDataImpl();
        remote.setReceivedTotal(7);
        when(functions.getFunctionStats("tenant", "ns", "fn", 1)).thenReturn(remote);

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(catchThrowable(() -> manager.getFunctionInstanceStats("tenant", "ns", "fn", 0, null)))
                .isInstanceOfSatisfying(RestException.class, e -> assertEquals(e.getResponse().getStatus(), 503));
        FunctionStatsImpl stats = manager.getFunctionStats("tenant", "ns", "fn", null);
        softly.assertThat(stats.getInstances()).extracting(FunctionInstanceStatsImpl::getInstanceId).containsExactly(1);
        softly.assertThat(stats.getReceivedTotal()).isEqualTo(7);
        softly.assertThat(workers.getFunctionsMetrics(null)).isEmpty();

        when(functions.getFunctionStats("tenant", "ns", "fn", 1))
                .thenThrow(new PulsarAdminException(null, "Metrics unavailable", 503));
        softly.assertThat(catchThrowable(() -> manager.getFunctionStats("tenant", "ns", "fn", null)))
                .isInstanceOfSatisfying(RestException.class, e -> assertEquals(e.getResponse().getStatus(), 503));
        softly.assertAll();

        function.putInstanceStates(0, FunctionState.STOPPED);
        manager.processAssignment(createAssignment(config.getWorkerId(), function, 0));
        assertThat(manager.getFunctionInstanceStats("tenant", "ns", "fn", 0, null).getReceivedTotal()).isZero();
        assertThat(manager.getFunctionStats("tenant", "ns", "fn", null).getInstances())
                .extracting(FunctionInstanceStatsImpl::getInstanceId).containsExactly(0);
        assertThat(workers.getFunctionsMetrics(null)).extracting(WorkerFunctionInstanceStats::getName)
                .containsExactly("tenant/ns/fn:0");

        PulsarAdminException error = new PulsarAdminException("Unexpected error");
        doThrow(error).when(functions).getFunctionStats("tenant", "ns", "fn", 1);
        assertThat(catchThrowable(() -> manager.getFunctionStats("tenant", "ns", "fn", null))).isSameAs(error);
    }

    @Test
    public void testUnavailableKubernetesInstanceStats() throws Exception {
        WorkerConfig config = new WorkerConfig().setWorkerId("worker-1")
                .setFunctionRuntimeFactoryClassName(KubernetesRuntimeFactory.class.getName());
        PulsarWorkerService worker = mock(PulsarWorkerService.class);
        when(worker.isInitialized()).thenReturn(true);
        when(worker.getWorkerConfig()).thenReturn(config);
        KubernetesRuntimeFactory factory = mock(KubernetesRuntimeFactory.class);
        when(factory.externallyManaged()).thenReturn(true);
        KubernetesRuntime runtime = mock(KubernetesRuntime.class);
        RuntimeSpawner spawner = mock(RuntimeSpawner.class);
        when(spawner.getRuntime()).thenReturn(runtime);
        when(spawner.getRuntimeFactory()).thenReturn(factory);
        var unavailable = CompletableFuture.<MetricsData>failedFuture(new RuntimeException("unavailable"));
        when(runtime.getMetrics(0)).thenReturn(unavailable);
        when(runtime.getMetrics(1)).thenReturn(
                CompletableFuture.completedFuture(new MetricsData().setReceivedTotal(7)));

        try (MockedStatic<RuntimeFactory> factories = Mockito.mockStatic(RuntimeFactory.class)) {
            factories.when(() -> RuntimeFactory.getFuntionRuntimeFactory(anyString())).thenReturn(factory);
            @Cleanup
            FunctionRuntimeManager manager = new FunctionRuntimeManager(config, worker, null, null, null, null,
                    null, null, null);
            when(worker.getFunctionRuntimeManager()).thenReturn(manager);
            FunctionMetaData function = createFunctionMetaData("tenant", "ns", "fn");
            function.getFunctionDetails().setParallelism(2);
            Assignment assignment = createAssignment(config.getWorkerId(), function, -1);
            manager.setAssignment(assignment);
            manager.functionRuntimeInfos.put(FunctionCommon.getFullyQualifiedInstanceId(assignment.getInstance()),
                    new FunctionRuntimeInfo().setFunctionInstance(assignment.getInstance()).setRuntimeSpawner(spawner));

            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(catchThrowable(() -> manager.getFunctionInstanceStats("tenant", "ns", "fn", 0, null)))
                    .isInstanceOfSatisfying(RestException.class, e -> assertEquals(e.getResponse().getStatus(), 503));
            FunctionStatsImpl stats = manager.getFunctionStats("tenant", "ns", "fn", null);
            softly.assertThat(stats.getInstances()).extracting(FunctionInstanceStatsImpl::getInstanceId)
                    .containsExactly(1);
            softly.assertThat(stats.getReceivedTotal()).isEqualTo(7);
            softly.assertThat(new WorkerImpl(() -> worker).getFunctionsMetrics(null))
                    .extracting(WorkerFunctionInstanceStats::getName).containsExactly("tenant/ns/fn:1");

            when(runtime.getMetrics(1)).thenReturn(unavailable);
            softly.assertThat(catchThrowable(() -> manager.getFunctionStats("tenant", "ns", "fn", null)))
                    .isInstanceOfSatisfying(RestException.class, e -> assertEquals(e.getResponse().getStatus(), 503));
            softly.assertAll();

            // A rebalance can transfer an intentionally stopped function without changing its metadata.
            FunctionMetaData stopped = createFunctionMetaData("tenant", "ns", "stopped");
            stopped.getFunctionDetails().setParallelism(1);
            stopped.putInstanceStates(0, FunctionState.STOPPED);
            stopped.setPackageLocation().setPackagePath("pkg");
            stopped.setTransformFunctionPackageLocation().setPackagePath("transform");
            FunctionActioner actioner = mock(FunctionActioner.class);
            when(actioner.getRuntimeSpawner(any(), anyString(), anyString())).thenReturn(spawner);
            manager.setFunctionActioner(actioner);
            manager.processAssignment(createAssignment("worker-2", stopped, -1));
            manager.processAssignment(createAssignment(config.getWorkerId(), stopped, -1));

            assertEquals(manager.getFunctionInstanceStats("tenant", "ns", "stopped", 0, null).getReceivedTotal(), 0L);
            assertEquals(manager.getFunctionStats("tenant", "ns", "stopped", null).getInstances().size(), 1);
            assertEquals(new WorkerImpl(() -> worker).getFunctionsMetrics(null).get(0).getName(),
                    "tenant/ns/stopped:0");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExternallyManagedRuntimeUpdate() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(KubernetesRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper()
                        .convertValue(new KubernetesRuntimeFactoryConfig()
                                .setSubmittingInsidePod(false), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");
        workerConfig.setPulsarFunctionsCluster("cluster");

        PulsarClient pulsarClient = mock(PulsarClient.class);
        ReaderBuilder readerBuilder = mock(ReaderBuilder.class);
        doReturn(readerBuilder).when(pulsarClient).newReader();
        doReturn(readerBuilder).when(readerBuilder).topic(anyString());
        doReturn(readerBuilder).when(readerBuilder).startMessageId(any());
        doReturn(readerBuilder).when(readerBuilder).readCompacted(anyBoolean());
        doReturn(mock(Reader.class)).when(readerBuilder).create();
        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        doReturn(pulsarClient).when(workerService).getClient();
        doReturn(mock(PulsarAdmin.class)).when(workerService).getFunctionAdmin();

        KubernetesRuntimeFactory kubernetesRuntimeFactory = mock(KubernetesRuntimeFactory.class);
        doNothing().when(kubernetesRuntimeFactory).initialize(
            any(WorkerConfig.class),
            any(AuthenticationConfig.class),
            any(SecretsProviderConfigurator.class),
            any(),
            any(),
            any(),
            any()
        );
        doNothing().when(kubernetesRuntimeFactory).setupClient();
        doReturn(true).when(kubernetesRuntimeFactory).externallyManaged();

        KubernetesRuntime kubernetesRuntime = mock(KubernetesRuntime.class);
        doReturn(kubernetesRuntime).when(kubernetesRuntimeFactory).createContainer(any(),
                any(), any(), any(), any(), any());

        FunctionActioner functionActioner = spy(new FunctionActioner(
                workerConfig,
                kubernetesRuntimeFactory, null, null, null, null, workerService.getPackageUrlValidator()));

        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {
            runtimeFactoryMockedStatic.when(() -> RuntimeFactory.getFuntionRuntimeFactory(anyString()))
                    .thenAnswer(invocation -> kubernetesRuntimeFactory);


            // test new assignment update functions
            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            functionRuntimeManager.setFunctionActioner(functionActioner);

            FunctionMetaData function1 = new FunctionMetaData();
            function1.setPackageLocation().setPackagePath("path");
            function1.setTransformFunctionPackageLocation().setPackagePath("function-path");
            function1.setFunctionDetails()
                    .setTenant("test-tenant").setNamespace("test-namespace").setName("func-1");


            Assignment assignment1 = createAssignment("worker-1", function1, 0);

            /** Test transfer from me to other worker **/

            // add existing assignments
            functionRuntimeManager.setAssignment(assignment1);

            // new assignment with different worker
            Assignment assignment2 = createAssignment("worker-2", function1, 0);

            Instance instance = createInstance(function1, 0);
            FunctionRuntimeInfo functionRuntimeInfo = new FunctionRuntimeInfo()
                    .setFunctionInstance(instance)
                    .setRuntimeSpawner(functionActioner
                            .getRuntimeSpawner(instance, function1.getPackageLocation().getPackagePath(),
                                    function1.getTransformFunctionPackageLocation().getPackagePath()));
            functionRuntimeManager.functionRuntimeInfos.put(
                    "test-tenant/test-namespace/func-1:0", functionRuntimeInfo);

            functionRuntimeManager.processAssignment(assignment2);

            // make sure nothing is called
            verify(functionActioner, times(0)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).stopFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-2").get("test-tenant/test-namespace/func-1:0"), assignment2);
            assertNull(functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0"));

            // Clear invocations to ensure the next verify block starts fresh
            Mockito.clearInvocations(functionActioner);

            /** Test transfer from other worker to me **/

            Assignment assignment3 = createAssignment("worker-1", function1, 0);

            functionRuntimeManager.processAssignment(assignment3);

            // make sure nothing is called
            verify(functionActioner, times(0)).startFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).terminateFunction(any(FunctionRuntimeInfo.class));
            verify(functionActioner, times(0)).stopFunction(any(FunctionRuntimeInfo.class));

            assertEquals(functionRuntimeManager.workerIdToAssignments
                    .get("worker-1").get("test-tenant/test-namespace/func-1:0"), assignment3);
            assertNull(functionRuntimeManager.workerIdToAssignments
                    .get("worker-2"));

            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getFunctionInstance().toByteArray(),
                    functionRuntimeInfo.getFunctionInstance().toByteArray());
            assertNotNull(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getRuntimeSpawner());

            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getRuntimeSpawner().getInstanceConfig().getFunctionDetails().toByteArray(),
                    function1.getFunctionDetails().toByteArray());
            assertEquals(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getRuntimeSpawner().getInstanceConfig().getInstanceId(),
                    instance.getInstanceId());
            assertTrue(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getRuntimeSpawner().getRuntimeFactory() instanceof KubernetesRuntimeFactory);
            assertNotNull(
                    functionRuntimeManager.functionRuntimeInfos.get("test-tenant/test-namespace/func-1:0")
                            .getRuntimeSpawner().getRuntime());

            verify(kubernetesRuntime, times(1)).reinitialize();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFunctionRuntimeSetCorrectly() {

        // Function runtime not set
        try {
            WorkerConfig workerConfig = new WorkerConfig();
            workerConfig.setWorkerId("worker-1");
            workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
            workerConfig.setStateStorageServiceUrl("foo");
            workerConfig.setFunctionAssignmentTopicName("assignments");
            new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));
            fail();
        } catch (Exception e) {
            assertEquals(e.getMessage(), "A Function Runtime Factory needs to be set");
        }

        // Function runtime class not found
        try {
            WorkerConfig workerConfig = new WorkerConfig();
            workerConfig.setWorkerId("worker-1");
            workerConfig.setFunctionRuntimeFactoryClassName("foo");
            workerConfig.setFunctionRuntimeFactoryConfigs(
                    ObjectMapperFactory.getMapper().getObjectMapper()
                            .convertValue(new KubernetesRuntimeFactoryConfig(), Map.class));
            workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
            workerConfig.setStateStorageServiceUrl("foo");
            workerConfig.setFunctionAssignmentTopicName("assignments");
            new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));

            fail();
        } catch (Exception e) {
            assertEquals(e.getCause().getClass(), ClassNotFoundException.class);
        }

        // Function runtime class does not implement correct interface
        try {
            WorkerConfig workerConfig = new WorkerConfig();
            workerConfig.setWorkerId("worker-1");
            workerConfig.setFunctionRuntimeFactoryClassName(FunctionRuntimeManagerTest.class.getName());
            workerConfig.setFunctionRuntimeFactoryConfigs(
                    ObjectMapperFactory.getMapper().getObjectMapper()
                            .convertValue(new KubernetesRuntimeFactoryConfig(), Map.class));
            workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
            workerConfig.setStateStorageServiceUrl("foo");
            workerConfig.setFunctionAssignmentTopicName("assignments");
            new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));

            fail();
        } catch (Exception e) {
            assertEquals(e.getMessage(),
                    "org.apache.pulsar.functions.worker.FunctionRuntimeManagerTest does not implement "
                            + "org.apache.pulsar.functions.runtime.RuntimeFactory");
        }

        // Correct runtime class
        try {
            WorkerConfig workerConfig = new WorkerConfig();
            workerConfig.setWorkerId("worker-1");
            workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
            workerConfig.setFunctionRuntimeFactoryConfigs(
                    ObjectMapperFactory.getMapper().getObjectMapper()
                            .convertValue(new KubernetesRuntimeFactoryConfig(), Map.class));
            workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
            workerConfig.setStateStorageServiceUrl("foo");
            workerConfig.setFunctionAssignmentTopicName("assignments");
            try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                    .mockStatic(RuntimeFactory.class);) {
                mockRuntimeFactory(runtimeFactoryMockedStatic);


                @Cleanup
                FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                        workerConfig,
                        mock(PulsarWorkerService.class),
                        mock(Namespace.class),
                        mock(MembershipManager.class),
                        mock(ConnectorsManager.class),
                        mock(FunctionsManager.class),
                        mock(FunctionMetaDataManager.class),
                        mock(WorkerStatsManager.class),
                        mock(ErrorNotifier.class));

                assertEquals(functionRuntimeManager.getRuntimeFactory().getClass(), ThreadRuntimeFactory.class);
            }
        } catch (Exception e) {
            log.error().exception(e).log("Failed to initialize the runtime manager");
            fail();
        }
    }

    @SuppressWarnings({"deprecation", "try"})
    @Test
    public void testFunctionRuntimeFactoryConfigsBackwardsCompatibility() throws Exception {

        // Test kubernetes runtime
        WorkerConfig.KubernetesContainerFactory kubernetesContainerFactory =
                new WorkerConfig.KubernetesContainerFactory();
        kubernetesContainerFactory.setK8Uri("k8Uri");
        kubernetesContainerFactory.setJobNamespace("jobNamespace");
        kubernetesContainerFactory.setJobName("jobName");
        kubernetesContainerFactory.setPulsarDockerImageName("pulsarDockerImageName");
        kubernetesContainerFactory.setImagePullPolicy("imagePullPolicy");
        kubernetesContainerFactory.setPulsarRootDir("pulsarRootDir");
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setKubernetesContainerFactory(kubernetesContainerFactory);

        try (MockedConstruction<KubernetesRuntimeFactory> mocked =
                     Mockito.mockConstruction(KubernetesRuntimeFactory.class,
                withSettings().defaultAnswer(CALLS_REAL_METHODS),
                (mockedKubernetesRuntimeFactory, context) -> {
                    doNothing().when(mockedKubernetesRuntimeFactory).initialize(
                            any(WorkerConfig.class),
                            any(AuthenticationConfig.class),
                            any(SecretsProviderConfigurator.class),
                            any(),
                            any(),
                            any(),
                            any()
                    );
                    doNothing().when(mockedKubernetesRuntimeFactory).setupClient();
                    doReturn(true).when(mockedKubernetesRuntimeFactory).externallyManaged();

                })) {

            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));

            KubernetesRuntimeFactory kubernetesRuntimeFactory =
                    (KubernetesRuntimeFactory) functionRuntimeManager.getRuntimeFactory();
            assertEquals(kubernetesRuntimeFactory.getK8Uri(), "k8Uri");
            assertEquals(kubernetesRuntimeFactory.getJobNamespace(), "jobNamespace");
            assertEquals(kubernetesRuntimeFactory.getPulsarDockerImageName(), "pulsarDockerImageName");
            assertEquals(kubernetesRuntimeFactory.getImagePullPolicy(), "imagePullPolicy");
            assertEquals(kubernetesRuntimeFactory.getPulsarRootDir(), "pulsarRootDir");

            // Test process runtime

            WorkerConfig.ProcessContainerFactory processContainerFactory = new WorkerConfig.ProcessContainerFactory();
            processContainerFactory.setExtraFunctionDependenciesDir("extraDependenciesDir");
            processContainerFactory.setLogDirectory("logDirectory");
            processContainerFactory.setPythonInstanceLocation("pythonInstanceLocation");
            processContainerFactory.setJavaInstanceJarLocation("javaInstanceJarLocation");
            workerConfig = new WorkerConfig();
            workerConfig.setProcessContainerFactory(processContainerFactory);

            functionRuntimeManager.close();
            functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));

            assertEquals(functionRuntimeManager.getRuntimeFactory().getClass(), ProcessRuntimeFactory.class);
            ProcessRuntimeFactory processRuntimeFactory =
                    (ProcessRuntimeFactory) functionRuntimeManager.getRuntimeFactory();
            assertEquals(processRuntimeFactory.getExtraDependenciesDir(), "extraDependenciesDir");
            assertEquals(processRuntimeFactory.getLogDirectory(), "logDirectory/functions");
            assertEquals(processRuntimeFactory.getPythonInstanceFile(), "pythonInstanceLocation");
            assertEquals(processRuntimeFactory.getJavaInstanceJarFile(), "javaInstanceJarLocation");

            // Test thread runtime

            WorkerConfig.ThreadContainerFactory threadContainerFactory = new WorkerConfig.ThreadContainerFactory();
            threadContainerFactory.setThreadGroupName("threadGroupName");
            workerConfig = new WorkerConfig();
            workerConfig.setThreadContainerFactory(threadContainerFactory);
            workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);

            functionRuntimeManager.close();
            functionRuntimeManager = new FunctionRuntimeManager(
                    workerConfig,
                    mock(PulsarWorkerService.class),
                    mock(Namespace.class),
                    mock(MembershipManager.class),
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class));

            assertEquals(functionRuntimeManager.getRuntimeFactory().getClass(), ThreadRuntimeFactory.class);
            ThreadRuntimeFactory threadRuntimeFactory =
                    (ThreadRuntimeFactory) functionRuntimeManager.getRuntimeFactory();
            assertEquals(threadRuntimeFactory.getThreadGroup().getName(), "threadGroupName");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testThreadFunctionInstancesRestart() throws Exception {

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setFunctionRuntimeFactoryClassName(ThreadRuntimeFactory.class.getName());
        workerConfig.setFunctionRuntimeFactoryConfigs(
                ObjectMapperFactory.getMapper().getObjectMapper().convertValue(
                        new ThreadRuntimeFactoryConfig().setThreadGroupName("test"), Map.class));
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");
        workerConfig.setFunctionAssignmentTopicName("assignments");

        PulsarWorkerService workerService = mock(PulsarWorkerService.class);
        // mock pulsarAdmin sources sinks functions
        PulsarAdmin pulsarAdmin = mock(PulsarAdmin.class);
        Sources sources = mock(Sources.class);
        doNothing().when(sources).restartSource(ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
        doReturn(sources).when(pulsarAdmin).sources();
        Sinks sinks = mock(Sinks.class);
        doReturn(sinks).when(pulsarAdmin).sinks();
        Functions functions = mock(Functions.class);
        doNothing().when(functions)
                .restartFunction(ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
        doReturn(functions).when(pulsarAdmin).functions();

        doReturn(pulsarAdmin).when(workerService).getFunctionAdmin();
        try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                .mockStatic(RuntimeFactory.class);) {

            mockRuntimeFactory(runtimeFactoryMockedStatic);

            List<WorkerInfo> workerInfos = new LinkedList<>();
            workerInfos.add(WorkerInfo.of("worker-1", "localhost", 0));
            workerInfos.add(WorkerInfo.of("worker-2", "localhost", 0));

            MembershipManager membershipManager = mock(MembershipManager.class);
            doReturn(workerInfos).when(membershipManager).getCurrentMembership();

            // build three types of FunctionMetaData
            FunctionMetaData function = new FunctionMetaData();
            function.setFunctionDetails()
                    .setTenant("test-tenant").setNamespace("test-namespace").setName("function")
                    .setComponentType(FunctionDetails.ComponentType.FUNCTION);
            FunctionMetaData source = new FunctionMetaData();
            source.setFunctionDetails()
                    .setTenant("test-tenant").setNamespace("test-namespace").setName("source")
                    .setComponentType(FunctionDetails.ComponentType.SOURCE);
            FunctionMetaData sink = new FunctionMetaData();
            sink.setFunctionDetails()
                    .setTenant("test-tenant").setNamespace("test-namespace").setName("sink")
                    .setComponentType(FunctionDetails.ComponentType.SINK);

            @Cleanup
            FunctionRuntimeManager functionRuntimeManager = spy(new FunctionRuntimeManager(
                    workerConfig,
                    workerService,
                    mock(Namespace.class),
                    membershipManager,
                    mock(ConnectorsManager.class),
                    mock(FunctionsManager.class),
                    mock(FunctionMetaDataManager.class),
                    mock(WorkerStatsManager.class),
                    mock(ErrorNotifier.class)));

            // verify restart function/source/sink using different assignment
            verifyRestart(functionRuntimeManager, function, "worker-1", false, false);
            verifyRestart(functionRuntimeManager, function, "worker-2", false, true);
            verifyRestart(functionRuntimeManager, source, "worker-1", false, false);
            verifyRestart(functionRuntimeManager, source, "worker-2", false, true);
            verifyRestart(functionRuntimeManager, sink, "worker-1", false, false);
            verifyRestart(functionRuntimeManager, sink, "worker-2", false, true);
        }
    }

    @SuppressWarnings({"deprecation", "try"})
    @Test
    public void testKubernetesFunctionInstancesRestart() throws Exception {

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerId("worker-1");
        workerConfig.setPulsarServiceUrl(PULSAR_SERVICE_URL);
        workerConfig.setStateStorageServiceUrl("foo");
        workerConfig.setFunctionAssignmentTopicName("assignments");
        WorkerConfig.KubernetesContainerFactory kubernetesContainerFactory =
                new WorkerConfig.KubernetesContainerFactory();
        workerConfig.setKubernetesContainerFactory(kubernetesContainerFactory);
        try (MockedConstruction<KubernetesRuntimeFactory> mocked =
                     Mockito.mockConstruction(KubernetesRuntimeFactory.class,
                             (mockedKubernetesRuntimeFactory, context) -> {
                    doNothing().when(mockedKubernetesRuntimeFactory).initialize(
                            any(WorkerConfig.class),
                            any(AuthenticationConfig.class),
                            any(SecretsProviderConfigurator.class),
                            any(),
                            any(),
                            any(),
                            any()
                    );
                    doNothing().when(mockedKubernetesRuntimeFactory).setupClient();
                    doReturn(true).when(mockedKubernetesRuntimeFactory).externallyManaged();

                })) {

            PulsarWorkerService workerService = mock(PulsarWorkerService.class);
            // mock pulsarAdmin sources sinks functions
            PulsarAdmin pulsarAdmin = mock(PulsarAdmin.class);
            Sources sources = mock(Sources.class);
            doNothing().when(sources)
                    .restartSource(ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
            doReturn(sources).when(pulsarAdmin).sources();
            Sinks sinks = mock(Sinks.class);
            doReturn(sinks).when(pulsarAdmin).sinks();
            Functions functions = mock(Functions.class);
            doNothing().when(functions)
                    .restartFunction(ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any());
            doReturn(functions).when(pulsarAdmin).functions();

            doReturn(pulsarAdmin).when(workerService).getFunctionAdmin();
            try (final MockedStatic<RuntimeFactory> runtimeFactoryMockedStatic = Mockito
                    .mockStatic(RuntimeFactory.class);) {

                mockRuntimeFactory(runtimeFactoryMockedStatic);

                List<WorkerInfo> workerInfos = new LinkedList<>();
                workerInfos.add(WorkerInfo.of("worker-1", "localhost", 0));
                workerInfos.add(WorkerInfo.of("worker-2", "localhost", 0));

                MembershipManager membershipManager = mock(MembershipManager.class);
                doReturn(workerInfos).when(membershipManager).getCurrentMembership();

                // build three types of FunctionMetaData
                FunctionMetaData function = new FunctionMetaData();
                function.setFunctionDetails()
                        .setTenant("test-tenant").setNamespace("test-namespace").setName("function")
                        .setComponentType(FunctionDetails.ComponentType.FUNCTION);
                FunctionMetaData source = new FunctionMetaData();
                source.setFunctionDetails()
                        .setTenant("test-tenant").setNamespace("test-namespace").setName("source")
                        .setComponentType(FunctionDetails.ComponentType.SOURCE);
                FunctionMetaData sink = new FunctionMetaData();
                sink.setFunctionDetails()
                        .setTenant("test-tenant").setNamespace("test-namespace").setName("sink")
                        .setComponentType(FunctionDetails.ComponentType.SINK);

                @Cleanup
                FunctionRuntimeManager functionRuntimeManager = spy(new FunctionRuntimeManager(
                        workerConfig,
                        workerService,
                        mock(Namespace.class),
                        membershipManager,
                        mock(ConnectorsManager.class),
                        mock(FunctionsManager.class),
                        mock(FunctionMetaDataManager.class),
                        mock(WorkerStatsManager.class),
                        mock(ErrorNotifier.class)));

                // verify restart function/source/sink using different assignment
                verifyRestart(functionRuntimeManager, function, "worker-1", true, false);
                verifyRestart(functionRuntimeManager, function, "worker-2", true, true);
                verifyRestart(functionRuntimeManager, source, "worker-1", true, false);
                verifyRestart(functionRuntimeManager, source, "worker-2", true, true);
                verifyRestart(functionRuntimeManager, sink, "worker-1", true, false);
                verifyRestart(functionRuntimeManager, sink, "worker-2", true, true);
            }
        }
    }

    private static void verifyRestart(FunctionRuntimeManager functionRuntimeManager, FunctionMetaData function,
             String workerId, boolean externallyManaged, boolean expectRestartByPulsarAdmin) throws Exception {
        Assignment assignment = createAssignment(workerId, function, 0);
        doReturn(List.of(assignment)).when(functionRuntimeManager)
                .findFunctionAssignments("test-tenant", "test-namespace", "function");
        functionRuntimeManager.restartFunctionInstances("test-tenant", "test-namespace", "function");
        if (expectRestartByPulsarAdmin) {
            verify(functionRuntimeManager, times(1))
                    .restartFunctionUsingPulsarAdmin(eq(assignment), eq("test-tenant"),
                            eq("test-namespace"), eq("function"), eq(externallyManaged));
        } else {
            verify(functionRuntimeManager).stopFunction(eq(
                    FunctionCommon.getFullyQualifiedInstanceId(assignment.getInstance())), eq(true));
        }
    }

}
