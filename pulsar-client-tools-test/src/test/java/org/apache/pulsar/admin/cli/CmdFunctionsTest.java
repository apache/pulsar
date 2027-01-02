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
package org.apache.pulsar.admin.cli;


import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.admin.cli.CmdFunctions.CreateFunction;
import org.apache.pulsar.admin.cli.CmdFunctions.DeleteFunction;
import org.apache.pulsar.admin.cli.CmdFunctions.GetFunction;
import org.apache.pulsar.admin.cli.CmdFunctions.GetFunctionStatus;
import org.apache.pulsar.admin.cli.CmdFunctions.ListFunctions;
import org.apache.pulsar.admin.cli.CmdFunctions.RestartFunction;
import org.apache.pulsar.admin.cli.CmdFunctions.StateGetter;
import org.apache.pulsar.admin.cli.CmdFunctions.StopFunction;
import org.apache.pulsar.admin.cli.CmdFunctions.UpdateFunction;
import org.apache.pulsar.client.admin.Functions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.MemoryLimit;
import org.apache.pulsar.common.functions.MessagePayloadProcessorConfig;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.functions.WindowConfig;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.Function;
import org.apache.pulsar.functions.api.utils.IdentityFunction;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;
import picocli.CommandLine;

/**
 * Unit test of {@link CmdFunctions}.
 */
@CustomLog
public class CmdFunctionsTest {

    private static final String TEST_NAME = "test_name";
    private static final String JAR_NAME = CmdFunctionsTest.class.getClassLoader()
            .getResource("dummyexamples.jar").getFile();
    private static final String GO_EXEC_FILE_NAME = "test-go-function-with-url";
    private static final String PYTHON_FILE_NAME = "test-go-function-with-url";
    private static final String URL = "file:" + JAR_NAME;
    private static final String URL_WITH_GO = "file:" + GO_EXEC_FILE_NAME;
    private static final String URL_WITH_PY = "file:" + PYTHON_FILE_NAME;
    private static final String FN_NAME = TEST_NAME + "-function";
    private static final String INPUT_TOPIC_NAME = TEST_NAME + "-input-topic";
    private static final String OUTPUT_TOPIC_NAME = TEST_NAME + "-output-topic";
    private static final String TENANT = TEST_NAME + "-tenant";
    private static final String NAMESPACE = TEST_NAME + "-namespace";
    private static final String PACKAGE_URL = "function://sample/ns1/jardummyexamples@1";
    private static final String PACKAGE_GO_URL = "function://sample/ns1/godummyexamples@1";
    private static final String PACKAGE_PY_URL = "function://sample/ns1/pydummyexamples@1";
    private static final String PACKAGE_INVALID_URL = "functionsample.jar";
    private static final String BUILTIN_NAR = "dummyexamples";

    private PulsarAdmin admin;
    private Functions functions;
    private CmdFunctions cmd;

    public static class DummyFunction implements Function<String, String> {

        public DummyFunction() {

        }

        @Override
        public String process(String input, Context context) throws Exception {
            return null;
        }
    }

    @BeforeMethod
    public void setup() throws Exception {
        this.admin = mock(PulsarAdmin.class);
        this.functions = mock(Functions.class);
        when(admin.functions()).thenReturn(functions);
        when(admin.getServiceUrl()).thenReturn("http://localhost:1234");
        this.cmd = new CmdFunctions(() -> admin);
    }

//    @Test
//    public void testLocalRunnerCmdNoArguments() throws Exception {
//        cmd.run(new String[] { "run" });
//
//        LocalRunner runner = cmd.getLocalRunner();
//        assertNull(runner.getFunctionName());
//        assertNull(runner.getInputs());
//        assertNull(runner.getOutput());
//        assertNull(runner.getFnConfigFile());
//    }

    /*
    TODO(sijie):- Can we fix this?
    @Test
    public void testLocalRunnerCmdSettings() throws Exception {
        String fnName = TEST_NAME + "-function";
        String sourceTopicName = TEST_NAME + "-source-topic";
        String output = TEST_NAME + "-sink-topic";
        cmd.run(new String[] {
            "localrun",
            "--name", fnName,
            "--source-topics", sourceTopicName,
            "--output", output
        });

        LocalRunner runner = cmd.getLocalRunner();
        assertEquals(fnName, runner.getFunctionName());
        assertEquals(sourceTopicName, runner.getInputs());
        assertEquals(output, runner.getOutput());
        assertNull(runner.getFnConfigFile());
    }

    @Test
    public void testLocalRunnerCmdYaml() throws Exception {
        URL yamlUrl = getClass().getClassLoader().getResource("test_function_config.yml");
        String configFile = yamlUrl.getPath();
        cmd.run(new String[] {
            "localrun",
            "--function-config", configFile
        });

        LocalRunner runner = cmd.getLocalRunner();
        assertNull(runner.getFunctionName());
        assertNull(runner.getInputs());
        assertNull(runner.getOutput());
        assertEquals(configFile, runner.getFnConfigFile());
    }
    */

    @Test
    public void testCreateFunction() throws Exception {
        cmd.run(new String[] {
            "create",
            "--name", FN_NAME,
            "--inputs", INPUT_TOPIC_NAME,
            "--output", OUTPUT_TOPIC_NAME,
            "--jar", JAR_NAME,
            "--auto-ack", "false",
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
            "--dead-letter-topic", "test-dead-letter-topic",
            "--custom-runtime-options", "custom-runtime-options",
            "--user-config", "{\"key\": [\"value1\", \"value2\"]}",
            "--runtime-flags", "--add-opens java.base/java.lang=ALL-UNNAMED"
        });

        CreateFunction creater = cmd.getCreater();
        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        assertEquals(Boolean.FALSE, creater.getAutoAck());
        assertEquals("test-dead-letter-topic", creater.getDeadLetterTopic());
        assertEquals("custom-runtime-options", creater.getCustomRuntimeOptions());
        assertEquals("--add-opens java.base/java.lang=ALL-UNNAMED", creater.getRuntimeFlags());

        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());

    }

    @Test
    public void restartFunction() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        int instanceId = 0;
        cmd.run(new String[] { "restart", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", Integer.toString(instanceId)});

        RestartFunction restarter = cmd.getRestarter();
        assertEquals(FN_NAME, restarter.getFunctionName());

        verify(functions, times(1)).restartFunction(tenant, namespace, FN_NAME, instanceId);
    }

    @Test
    public void restartFunctionInstances() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        cmd.run(new String[] { "restart", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME});

        RestartFunction restarter = cmd.getRestarter();
        assertEquals(FN_NAME, restarter.getFunctionName());

        verify(functions, times(1)).restartFunction(tenant, namespace, FN_NAME);
    }

    @Test
    public void stopFunction() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        int instanceId = 0;
        cmd.run(new String[] { "stop", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", Integer.toString(instanceId)});

        StopFunction stop = cmd.getStopper();
        assertEquals(FN_NAME, stop.getFunctionName());

        verify(functions, times(1)).stopFunction(tenant, namespace, FN_NAME, instanceId);
    }

    @Test
    public void stopFunctionInstances() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        cmd.run(new String[] { "stop", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME});

        StopFunction stop = cmd.getStopper();
        assertEquals(FN_NAME, stop.getFunctionName());

        verify(functions, times(1)).stopFunction(tenant, namespace, FN_NAME);
    }

    @Test
    public void startFunction() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        int instanceId = 0;
        cmd.run(new String[] { "start", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", Integer.toString(instanceId)});

        CmdFunctions.StartFunction stop = cmd.getStarter();
        assertEquals(FN_NAME, stop.getFunctionName());

        verify(functions, times(1)).startFunction(tenant, namespace, FN_NAME, instanceId);
    }

    @Test
    public void startFunctionInstances() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        cmd.run(new String[] { "start", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME});

        CmdFunctions.StartFunction stop = cmd.getStarter();
        assertEquals(FN_NAME, stop.getFunctionName());

        verify(functions, times(1)).startFunction(tenant, namespace, FN_NAME);
    }


    @Test
    public void testGetFunctionStatus() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        int instanceId = 0;
        cmd.run(new String[] { "getstatus", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", Integer.toString(instanceId)});

        GetFunctionStatus status = cmd.getStatuser();
        assertEquals(FN_NAME, status.getFunctionName());

        verify(functions, times(1)).getFunctionStatus(tenant, namespace, FN_NAME, instanceId);
    }

    @Test
    public void testGetFunctionStats() throws Exception {
        assertTrue(cmd.run(new String[] {"stats", "--tenant", TENANT, "--namespace", NAMESPACE, "--name", FN_NAME}));

        verify(functions, times(1)).getFunctionStats(TENANT, NAMESPACE, FN_NAME);
    }

    @Test
    public void testGetFunctionInstanceStats() throws Exception {
        assertTrue(cmd.run(new String[] {"stats", "--tenant", TENANT, "--namespace", NAMESPACE, "--name", FN_NAME,
                "--instance-id", "1"}));

        verify(functions, times(1)).getFunctionStats(TENANT, NAMESPACE, FN_NAME, 1);
    }

    @Test
    public void testCreateFunctionWithFileUrl() throws Exception {
        cmd.run(new String[] {
            "create",
            "--name", FN_NAME,
            "--inputs", INPUT_TOPIC_NAME,
            "--output", OUTPUT_TOPIC_NAME,
            "--jar", URL,
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());

        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateGoFunctionWithFileUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", "test-go-function",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--go", URL_WITH_GO,
                "--tenant", "sample",
                "--namespace", "ns1",
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals("test-go-function", creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreatePyFunctionWithFileUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", "test-py-function",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--py", URL_WITH_PY,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", "process_python_function",
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals("test-py-function", creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithPackageUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", PACKAGE_URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateGoFunctionWithPackageUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", "test-go-function",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--go", PACKAGE_GO_URL,
                "--tenant", "sample",
                "--namespace", "ns1",
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals("test-go-function", creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreatePyFunctionWithPackageUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", "test-py-function",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--py", PACKAGE_PY_URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", "process_python_function",
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals("test-py-function", creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithInvalidPackageUrl() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", PACKAGE_INVALID_URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(0)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithBuiltinNar() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--function-type", BUILTIN_NAR,
                "--tenant", "sample",
                "--namespace", "ns1",
        });
        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        assertEquals("builtin://" + BUILTIN_NAR, creater.getFunctionConfig().getJar());
        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithoutClassName() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", PACKAGE_URL,
                "--tenant", "sample",
                "--namespace", "ns1",
        });
        verify(functions, times(0)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithoutBasicArguments() throws Exception {
        cmd.run(new String[] {
                "create",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--className", IdentityFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals("IdentityFunction", creater.getFunctionConfig().getName());
        assertEquals("public", creater.getFunctionConfig().getTenant());
        assertEquals("default", creater.getFunctionConfig().getNamespace());

        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithTopicPatterns() throws Exception {
        String topicPatterns = "persistent://tenant/ns/topicPattern*";
        cmd.run(new String[] {
            "create",
            "--name", FN_NAME,
            "--topicsPattern", topicPatterns,
            "--output", OUTPUT_TOPIC_NAME,
            "--jar", JAR_NAME,
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(topicPatterns, creater.getTopicsPattern());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());

        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());

    }

    @Test
    public void testCreateFunctionWithClientApi() throws Exception {
        cmd.run(new String[] {
            "create",
            "--name", FN_NAME,
            "--inputs", "persistent://sample/ns1/in",
            "--output", "persistent://sample/ns1/out",
            "--client-api", "V5",
            "--jar", JAR_NAME,
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertEquals(FunctionConfig.ClientApi.V5, creater.getFunctionConfig().getClientApi());
        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithPulsarClientMemoryLimit() throws Exception {
        cmd.run(new String[] {
            "create",
            "--name", FN_NAME,
            "--inputs", "persistent://sample/ns1/in",
            "--output", "persistent://sample/ns1/out",
            "--client-memory-limit", "64M",
            "--client-memory-limit-percent", "25",
            "--jar", JAR_NAME,
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertEquals(new MemoryLimit().setLimitInBytes(64L * 1024 * 1024).setPercentOfMaxDirectMemory(25.0),
                creater.getFunctionConfig().getPulsarClientMemoryLimit());
        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateUsingFullyQualifiedFunctionName() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        String functionName = "func";
        String fqfn = String.format("%s/%s/%s", tenant, namespace, functionName);

        cmd.run(new String[] {
                "create",
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--fqfn", fqfn,
                "--jar", JAR_NAME,
                "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertEquals(tenant, creater.getFunctionConfig().getTenant());
        assertEquals(namespace, creater.getFunctionConfig().getNamespace());
        assertEquals(functionName, creater.getFunctionConfig().getName());
        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateWithoutOutputTopicWithSkipFlag() throws Exception {
        cmd.run(new String[] {
                "create",
                "--inputs", INPUT_TOPIC_NAME,
                "--jar", JAR_NAME,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertNull(creater.getFunctionConfig().getOutput());
        verify(functions, times(1)).createFunction(any(FunctionConfig.class), anyString());

    }


    @Test
    public void testCreateWithoutOutputTopic() throws Exception {
        @Cleanup
        StringWriter stringWriter = new StringWriter();
        @Cleanup
        PrintWriter printWriter = new PrintWriter(stringWriter);
        cmd.getCommander().setOut(printWriter);
        cmd.run(new String[] {
                "create",
                "--inputs", INPUT_TOPIC_NAME,
                "--jar", JAR_NAME,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
        });

        CreateFunction creater = cmd.getCreater();
        assertNull(creater.getFunctionConfig().getOutput());
        assertTrue(stringWriter.toString().contains("Created successfully"));
    }

    // Runs "functions create" for a Java function with the given options and returns the config that the command
    // passes to Functions.createFunction
    private FunctionConfig createFunctionWith(String... options) throws Exception {
        List<String> args = new ArrayList<>(List.of(
                "create",
                "--tenant", "sample",
                "--namespace", "ns1",
                "--name", FN_NAME,
                "--className", DummyFunction.class.getName(),
                "--jar", JAR_NAME));
        args.addAll(List.of(options));
        assertTrue(cmd.run(args.toArray(new String[0])));
        ArgumentCaptor<FunctionConfig> config = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).createFunction(config.capture(), eq(JAR_NAME));
        return config.getValue();
    }

    @Test
    public void testCreateFunctionWithRetainOrdering() throws Exception {
        FunctionConfig config = createFunctionWith("--retain-ordering");
        assertEquals(config.getRetainOrdering(), Boolean.TRUE);
    }

    @Test
    public void testCreateFunctionWithRetainKeyOrdering() throws Exception {
        FunctionConfig config = createFunctionWith("--retain-key-ordering");
        assertEquals(config.getRetainKeyOrdering(), Boolean.TRUE);
    }

    @Test
    public void testCreateFunctionWithProducerConfig() throws Exception {
        FunctionConfig config = createFunctionWith("--producer-config", """
                {"batchingConfig": {"enabled": true, "batchingMaxPublishDelayMs": 5, "batchingMaxMessages": 100,
                "batchingMaxBytes": 65536, "roundRobinRouterBatchingPartitionSwitchFrequency": 5,
                "batchBuilder": "KEY_BASED"}}""");
        assertEquals(config.getProducerConfig(), ProducerConfig.builder()
                .batchingConfig(BatchingConfig.builder()
                        .enabled(true)
                        .batchingMaxPublishDelayMs(5)
                        .batchingMaxMessages(100)
                        .batchingMaxBytes(65536)
                        .roundRobinRouterBatchingPartitionSwitchFrequency(5)
                        .batchBuilder("KEY_BASED")
                        .build())
                .build());
    }

    @Test
    public void testCreateFunctionWithInputSpecs() throws Exception {
        FunctionConfig config = createFunctionWith(
                "--inputs", INPUT_TOPIC_NAME,
                "--input-specs", """
                        {"%s": {"messagePayloadProcessorConfig": {"className": "org.example.PayloadProcessor",
                        "config": {"key": "value"}}}}""".formatted(INPUT_TOPIC_NAME));
        ConsumerConfig consumerConfig = new ConsumerConfig();
        consumerConfig.setMessagePayloadProcessorConfig(
                new MessagePayloadProcessorConfig("org.example.PayloadProcessor", Map.of("key", "value")));
        assertEquals(config.getInputs(), List.of(INPUT_TOPIC_NAME));
        assertEquals(config.getInputSpecs(), Map.of(INPUT_TOPIC_NAME, consumerConfig));
    }

    @Test
    public void testCreateFunctionWithInputSpecsRegexPattern() throws Exception {
        assertFunctionInputSpecsRegexPattern("regexPattern");
    }

    @Test
    public void testCreateFunctionWithInputSpecsIsRegexPatternAlias() throws Exception {
        assertFunctionInputSpecsRegexPattern("isRegexPattern");
    }

    private void assertFunctionInputSpecsRegexPattern(String property) throws Exception {
        FunctionConfig config = createFunctionWith(
                "--inputs", INPUT_TOPIC_NAME,
                "--input-specs", "{\"%s\": {\"%s\": true}}".formatted(INPUT_TOPIC_NAME, property));
        assertTrue(config.getInputSpecs().get(INPUT_TOPIC_NAME).isRegexPattern());
    }

    @Test
    public void testCreateFunctionWithSerDe() throws Exception {
        String topicsPattern = "persistent://sample/ns1/input-.*";
        FunctionConfig config = createFunctionWith(
                "--topics-pattern", topicsPattern,
                "--custom-serde-inputs", "{\"" + topicsPattern + "\": \"org.example.InputSerDe\"}",
                "--output", OUTPUT_TOPIC_NAME,
                "--output-serde-classname", "org.example.OutputSerDe");
        assertEquals(config.getTopicsPattern(), topicsPattern);
        assertEquals(config.getCustomSerdeInputs(), Map.of(topicsPattern, "org.example.InputSerDe"));
        assertEquals(config.getOutput(), OUTPUT_TOPIC_NAME);
        assertEquals(config.getOutputSerdeClassName(), "org.example.OutputSerDe");
    }

    @Test
    public void testCreateFunctionWithSchemas() throws Exception {
        FunctionConfig config = createFunctionWith(
                "--custom-schema-inputs", """
                        {"%s": "{\\"schemaType\\": \\"AVRO\\"}"}""".formatted(INPUT_TOPIC_NAME),
                "--input-type-class-name", "org.example.Input",
                "--output", OUTPUT_TOPIC_NAME,
                "--schema-type", "JSON",
                "--output-type-class-name", "org.example.Output");
        assertEquals(config.getCustomSchemaInputs(), Map.of(INPUT_TOPIC_NAME, "{\"schemaType\": \"AVRO\"}"));
        assertEquals(config.getInputTypeClassName(), "org.example.Input");
        assertEquals(config.getOutput(), OUTPUT_TOPIC_NAME);
        assertEquals(config.getOutputSchemaType(), "JSON");
        assertEquals(config.getOutputTypeClassName(), "org.example.Output");
    }

    @Test
    public void testCreateFunctionWithSubscriptionPosition() throws Exception {
        FunctionConfig config = createFunctionWith("--subs-position", "Earliest");
        assertEquals(config.getSubscriptionPosition(), SubscriptionInitialPosition.Earliest);
    }

    @Test
    public void testCreateFunctionWithCountWindow() throws Exception {
        FunctionConfig config = createFunctionWith(
                "--window-length-count", "10",
                "--sliding-interval-count", "5");
        assertEquals(config.getWindowConfig(), new WindowConfig()
                .setWindowLengthCount(10)
                .setSlidingIntervalCount(5));
    }

    @Test
    public void testCreateFunctionWithTimeout() throws Exception {
        FunctionConfig config = createFunctionWith("--timeout-ms", "10000");
        assertEquals(config.getTimeoutMs(), Long.valueOf(10000));
    }

    @Test
    public void testCreateFunctionWithLogTopic() throws Exception {
        FunctionConfig config = createFunctionWith("--log-topic", "persistent://sample/ns1/log-topic");
        assertEquals(config.getLogTopic(), "persistent://sample/ns1/log-topic");
    }

    @Test
    public void testCreateFunctionWithParallelism() throws Exception {
        FunctionConfig config = createFunctionWith("--parallelism", "2");
        assertEquals(config.getParallelism(), Integer.valueOf(2));
    }

    @Test
    public void testCreateFunctionWithUserConfig() throws Exception {
        FunctionConfig config = createFunctionWith("--user-config", "{\"publish-topic\": \"publish-topic-name\"}");
        assertEquals(config.getUserConfig(), Map.of("publish-topic", "publish-topic-name"));
    }

    // The hidden option names that CmdFunctions keeps for backwards compatibility
    @Test
    public void testCreateFunctionWithDeprecatedOptionNames() throws Exception {
        String topicsPattern = "persistent://sample/ns1/input-.*";
        FunctionConfig config = createFunctionWith(
                "--topicsPattern", topicsPattern,
                "--customSerdeInputs", "{\"" + topicsPattern + "\": \"org.example.InputSerDe\"}",
                "--outputSerdeClassName", "org.example.OutputSerDe",
                "--logTopic", "persistent://sample/ns1/log-topic",
                "--userConfig", "{\"publish-topic\": \"publish-topic-name\"}",
                "--retainOrdering",
                "--windowLengthCount", "10",
                "--slidingIntervalCount", "5",
                "--timeoutMs", "10000");
        assertEquals(config.getTopicsPattern(), topicsPattern);
        assertEquals(config.getCustomSerdeInputs(), Map.of(topicsPattern, "org.example.InputSerDe"));
        assertEquals(config.getOutputSerdeClassName(), "org.example.OutputSerDe");
        assertEquals(config.getLogTopic(), "persistent://sample/ns1/log-topic");
        assertEquals(config.getUserConfig(), Map.of("publish-topic", "publish-topic-name"));
        assertEquals(config.getRetainOrdering(), Boolean.TRUE);
        assertEquals(config.getWindowConfig(), new WindowConfig()
                .setWindowLengthCount(10)
                .setSlidingIntervalCount(5));
        assertEquals(config.getTimeoutMs(), Long.valueOf(10000));
    }

    @Test
    public void testGetFunction() throws Exception {
        cmd.run(new String[] {
            "get",
            "--name", FN_NAME,
            "--tenant", TENANT,
            "--namespace", NAMESPACE
        });

        GetFunction getter = cmd.getGetter();
        assertEquals(FN_NAME, getter.getFunctionName());
        assertEquals(TENANT, getter.getTenant());
        assertEquals(NAMESPACE, getter.getNamespace());

        verify(functions, times(1)).getFunction(eq(TENANT), eq(NAMESPACE), eq(FN_NAME));
    }

    @Test
    public void testDeleteFunction() throws Exception {
        cmd.run(new String[] {
            "delete",
            "--name", FN_NAME,
            "--tenant", TENANT,
            "--namespace", NAMESPACE
        });

        DeleteFunction deleter = cmd.getDeleter();
        assertEquals(FN_NAME, deleter.getFunctionName());
        assertEquals(TENANT, deleter.getTenant());
        assertEquals(NAMESPACE, deleter.getNamespace());

        verify(functions, times(1)).deleteFunction(eq(TENANT), eq(NAMESPACE), eq(FN_NAME));
    }

    @Test
    public void testUpdateFunction() throws Exception {
        cmd.run(new String[] {
            "update",
            "--name", FN_NAME,
            "--inputs", INPUT_TOPIC_NAME,
            "--output", OUTPUT_TOPIC_NAME,
            "--jar", JAR_NAME,
            "--tenant", "sample",
            "--namespace", "ns1",
            "--className", DummyFunction.class.getName(),
        });

        UpdateFunction updater = cmd.getUpdater();
        assertEquals(FN_NAME, updater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, updater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, updater.getOutput());

        verify(functions, times(1)).updateFunction(any(FunctionConfig.class), anyString(), eq(new UpdateOptionsImpl()));
    }

    @Test
    public void testListFunctions() throws Exception {
        cmd.run(new String[] {
            "list",
            "--tenant", TENANT,
            "--namespace", NAMESPACE
        });

        ListFunctions lister = cmd.getLister();
        assertEquals(TENANT, lister.getTenant());
        assertEquals(NAMESPACE, lister.getNamespace());

        verify(functions, times(1)).getFunctions(eq(TENANT), eq(NAMESPACE));
    }

    @Test
    public void testListFunctionsWithDefaultValue() throws Exception {
        cmd.run(new String[] {
                "list",
        });

        ListFunctions lister = cmd.getLister();
        assertEquals("public", lister.getTenant());
        assertEquals("default", lister.getNamespace());

        verify(functions, times(1)).getFunctions(eq("public"), eq("default"));
    }

    @Test
    public void testStateGetter() throws Exception {
        String key = TEST_NAME + "-key";

        cmd.run(new String[] {
            "querystate",
            "--tenant", TENANT,
            "--namespace", NAMESPACE,
            "--name", FN_NAME,
            "--key", key
        });

        StateGetter stateGetter = cmd.getStateGetter();

        assertEquals(TENANT, stateGetter.getTenant());
        assertEquals(NAMESPACE, stateGetter.getNamespace());
        assertEquals(FN_NAME, stateGetter.getFunctionName());

        verify(functions, times(1)).getFunctionState(eq(TENANT), eq(NAMESPACE), eq(FN_NAME), eq(key));
    }

    @Test
    public void testStateGetterWithoutKey() throws Exception {
        CommandLine commander = cmd.getCommander();
        @Cleanup
        StringWriter stringWriter = new StringWriter();
        @Cleanup
        PrintWriter printWriter = new PrintWriter(stringWriter);
        commander.setErr(printWriter);
        cmd.run(new String[]{
                "querystate",
                "--tenant", TENANT,
                "--namespace", NAMESPACE,
                "--name", FN_NAME,
        });
        assertTrue(stringWriter.toString().startsWith(("State key needs to be specified")));
        StateGetter stateGetter = cmd.getStateGetter();
        assertEquals(TENANT, stateGetter.getTenant());
        assertEquals(NAMESPACE, stateGetter.getNamespace());
        assertEquals(FN_NAME, stateGetter.getFunctionName());
        verify(functions, times(0)).getFunctionState(any(), any(), any(), any());
    }

    @Test
    public void testCreateFunctionWithCpu() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--cpu", "5.0"
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        assertEquals(creater.getFunctionConfig().getResources().getCpu(), 5.0, 0);
        // the omitted ram and disk stay null: the worker applies the defaults
        assertNull(creater.getFunctionConfig().getResources().getRam());
        assertNull(creater.getFunctionConfig().getResources().getDisk());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithRam() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--ram", "5656565656"
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        assertEquals(creater.getFunctionConfig().getResources().getRam(), Long.valueOf(5656565656L));
        // the omitted cpu and disk stay null: the worker applies the defaults
        assertNull(creater.getFunctionConfig().getResources().getCpu());
        assertNull(creater.getFunctionConfig().getResources().getDisk());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }

    @Test
    public void testCreateFunctionWithDisk() throws Exception {
        cmd.run(new String[] {
                "create",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--disk", "8080808080808080"
        });

        CreateFunction creater = cmd.getCreater();

        assertEquals(FN_NAME, creater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, creater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, creater.getOutput());
        assertEquals(creater.getFunctionConfig().getResources().getDisk(), Long.valueOf(8080808080808080L));
        // the omitted ram and cpu stay null: the worker applies the defaults
        assertNull(creater.getFunctionConfig().getResources().getRam());
        assertNull(creater.getFunctionConfig().getResources().getCpu());
        verify(functions, times(1)).createFunctionWithUrl(any(FunctionConfig.class), anyString());
    }


    @Test
    public void testUpdateFunctionWithCpu() throws Exception {
        cmd.run(new String[] {
                "update",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--cpu", "5.0"
        });

        UpdateFunction updater = cmd.getUpdater();

        assertEquals(FN_NAME, updater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, updater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, updater.getOutput());
        assertEquals(updater.getFunctionConfig().getResources().getCpu(), 5.0, 0);
        // the omitted ram and disk stay null: the worker keeps the existing values
        assertNull(updater.getFunctionConfig().getResources().getRam());
        assertNull(updater.getFunctionConfig().getResources().getDisk());
        verify(functions, times(1)).updateFunctionWithUrl(
                any(FunctionConfig.class), anyString(), eq(new UpdateOptionsImpl()));
    }

    @Test
    public void testUpdateFunctionWithRam() throws Exception {
        cmd.run(new String[] {
                "update",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--ram", "5656565656"
        });

        UpdateFunction updater = cmd.getUpdater();

        assertEquals(FN_NAME, updater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, updater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, updater.getOutput());
        assertEquals(updater.getFunctionConfig().getResources().getRam(), Long.valueOf(5656565656L));
        // the omitted cpu and disk stay null: the worker keeps the existing values
        assertNull(updater.getFunctionConfig().getResources().getCpu());
        assertNull(updater.getFunctionConfig().getResources().getDisk());
        verify(functions, times(1)).updateFunctionWithUrl(
                any(FunctionConfig.class), anyString(), eq(new UpdateOptionsImpl()));
    }

    @Test
    public void testUpdateFunctionWithDisk() throws Exception {
        cmd.run(new String[] {
                "update",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--disk", "8080808080808080"
        });

        UpdateFunction updater = cmd.getUpdater();

        assertEquals(FN_NAME, updater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, updater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, updater.getOutput());
        assertEquals(updater.getFunctionConfig().getResources().getDisk(), Long.valueOf(8080808080808080L));
        // the omitted ram and cpu stay null: the worker keeps the existing values
        assertNull(updater.getFunctionConfig().getResources().getRam());
        assertNull(updater.getFunctionConfig().getResources().getCpu());
        verify(functions, times(1)).updateFunctionWithUrl(
                any(FunctionConfig.class), anyString(), eq(new UpdateOptionsImpl()));
    }

    @Test
    public void testUpdateAuthData() throws Exception {
        cmd.run(new String[] {
                "update",
                "--name", FN_NAME,
                "--inputs", INPUT_TOPIC_NAME,
                "--output", OUTPUT_TOPIC_NAME,
                "--jar", URL,
                "--tenant", "sample",
                "--namespace", "ns1",
                "--className", DummyFunction.class.getName(),
                "--disk", "8080808080808080",
                "--update-auth-data"
        });

        UpdateFunction updater = cmd.getUpdater();

        assertEquals(FN_NAME, updater.getFunctionName());
        assertEquals(INPUT_TOPIC_NAME, updater.getInputs());
        assertEquals(OUTPUT_TOPIC_NAME, updater.getOutput());
        assertEquals(updater.getFunctionConfig().getResources().getDisk(), Long.valueOf(8080808080808080L));
        // the omitted ram and cpu stay null: the worker keeps the existing values
        assertNull(updater.getFunctionConfig().getResources().getRam());
        assertNull(updater.getFunctionConfig().getResources().getCpu());
        UpdateOptionsImpl updateOptions = new UpdateOptionsImpl();
        updateOptions.setUpdateAuthData(true);
        verify(functions, times(1)).updateFunctionWithUrl(any(FunctionConfig.class), anyString(), eq(updateOptions));
    }

    @Test
    public void testDownloadFunction() throws Exception {
        cmd.run(new String[] {
                "download",
                "--destination-file", JAR_NAME,
                "--name", FN_NAME,
                "--tenant", TENANT,
                "--namespace", NAMESPACE
        });
        verify(functions, times(1))
                .downloadFunction(JAR_NAME, TENANT, NAMESPACE, FN_NAME, false);
    }

    @Test
    public void testDownloadFunctionByPath() throws Exception {
        cmd.run(new String[] {
                "download",
                "--destination-file", JAR_NAME,
                "--path", PACKAGE_URL
        });
        verify(functions, times(1))
                .downloadFunction(JAR_NAME, PACKAGE_URL);
    }

    @Test
    public void testDownloadTransformFunction() throws Exception {
        cmd.run(new String[] {
                "download",
                "--destination-file", JAR_NAME,
                "--name", FN_NAME,
                "--tenant", TENANT,
                "--namespace", NAMESPACE,
                "--transform-function"
        });
        verify(functions, times(1))
                .downloadFunction(JAR_NAME, TENANT, NAMESPACE, FN_NAME, true);
    }

    @Test
    public void restartFunctionWithInvalidInstanceId() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        assertFalse(cmd.run(new String[] { "restart", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", "abc"}));

        verifyNoInteractions(functions);
    }

    @Test
    public void stopFunctionWithInvalidInstanceId() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        assertFalse(cmd.run(new String[] { "stop", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", "abc"}));

        verifyNoInteractions(functions);
    }

    @Test
    public void startFunctionWithInvalidInstanceId() throws Exception {
        String tenant = "sample";
        String namespace = "ns1";
        assertFalse(cmd.run(new String[] { "start", "--tenant", tenant, "--namespace", namespace, "--name", FN_NAME,
                "--instance-id", "abc"}));

        verifyNoInteractions(functions);
    }
}
