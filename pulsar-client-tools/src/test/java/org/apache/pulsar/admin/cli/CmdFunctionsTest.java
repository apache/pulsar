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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.pulsar.client.admin.Functions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.Resources;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit tests for the {@code functions} admin commands.
 */
public class CmdFunctionsTest {

    private PulsarAdmin pulsarAdmin;
    private Functions functions;
    private CmdFunctions cmdFunctions;
    private Path tempDir;

    @BeforeMethod
    public void setup() throws Exception {
        pulsarAdmin = mock(PulsarAdmin.class);
        functions = mock(Functions.class);
        when(pulsarAdmin.functions()).thenReturn(functions);
        cmdFunctions = new CmdFunctions(() -> pulsarAdmin);
        tempDir = Files.createTempDirectory("cmd-functions-test");
    }

    @AfterMethod
    public void cleanup() throws IOException {
        if (tempDir != null && Files.exists(tempDir)) {
            try (Stream<Path> paths = Files.walk(tempDir)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException e) {
                        // ignore, best-effort cleanup
                    }
                });
            }
        }
    }

    /**
     * Values set in a {@code --function-config-file} must survive {@code processArguments()} when the
     * corresponding command line options are not given: the option defaults must not overwrite them.
     *
     * @see <a href="https://github.com/apache/pulsar/issues/28138">pulsar#28138</a>
     */
    @Test
    public void testOptionDefaultsDoNotOverrideFunctionConfigFile() throws Exception {
        Path jarFile = tempDir.resolve("dummy-function.jar");
        Files.createFile(jarFile);
        Path configFile = tempDir.resolve("function.yaml");
        Files.write(configFile, ("tenant: public\n"
                + "namespace: default\n"
                + "name: test-function\n"
                + "className: org.example.TestFunction\n"
                + "jar: \"" + jarFile + "\"\n"
                + "forwardSourceMessageProperty: false\n"
                + "outputSchemaType: avro\n").getBytes(StandardCharsets.UTF_8));

        boolean result = cmdFunctions.run(new String[] {"create", "--function-config-file", configFile.toString()});
        assertTrue(result, "pulsar-admin functions create should succeed");

        ArgumentCaptor<FunctionConfig> configCaptor = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).createFunction(configCaptor.capture(), eq(jarFile.toString()));
        FunctionConfig submitted = configCaptor.getValue();
        assertEquals(submitted.getForwardSourceMessageProperty(), Boolean.FALSE,
                "forwardSourceMessageProperty=false from --function-config-file must not be overwritten by the "
                        + "--forward-source-message-property option default when the option is not given");
        assertEquals(submitted.getOutputSchemaType(), "avro",
                "outputSchemaType=avro from --function-config-file must not be overwritten by the --schema-type "
                        + "option default when the option is not given");
    }

    /**
     * Options given on the command line still take precedence over the values of the
     * {@code --function-config-file}.
     */
    @Test
    public void testOptionsOverrideFunctionConfigFile() throws Exception {
        Path jarFile = tempDir.resolve("dummy-function.jar");
        Files.createFile(jarFile);
        Path configFile = tempDir.resolve("function.yaml");
        Files.write(configFile, ("tenant: public\n"
                + "namespace: default\n"
                + "name: test-function\n"
                + "className: org.example.TestFunction\n"
                + "jar: \"" + jarFile + "\"\n"
                + "forwardSourceMessageProperty: false\n"
                + "outputSchemaType: avro\n").getBytes(StandardCharsets.UTF_8));

        boolean result = cmdFunctions.run(new String[] {"create", "--function-config-file", configFile.toString(),
                "--forward-source-message-property", "true", "--schema-type", "json"});
        assertTrue(result, "pulsar-admin functions create should succeed");

        ArgumentCaptor<FunctionConfig> configCaptor = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).createFunction(configCaptor.capture(), eq(jarFile.toString()));
        FunctionConfig submitted = configCaptor.getValue();
        assertEquals(submitted.getForwardSourceMessageProperty(), Boolean.TRUE);
        assertEquals(submitted.getOutputSchemaType(), "json");
    }

    @Test
    public void testUpdateSendsOnlyTheGivenResources() throws Exception {
        boolean result = cmdFunctions.run(new String[] {"update", "--name", "test-function", "--cpu", "2"});
        assertTrue(result, "pulsar-admin functions update should succeed");

        ArgumentCaptor<FunctionConfig> configCaptor = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).updateFunction(configCaptor.capture(), isNull(), any());
        assertEquals(configCaptor.getValue().getResources(), new Resources(2.0, null, null));
    }

    @Test
    public void testUserConfigAndSecretsPreserveIntegers() throws Exception {
        boolean result = cmdFunctions.run(new String[] {"update", "--name", "test-function",
                "--user-config", "{\"big\":1234567890123456789,\"n\":5}",
                "--secrets", "{\"s\":{\"path\":\"p\",\"key\":7}}"});
        assertTrue(result, "pulsar-admin functions update should succeed");

        ArgumentCaptor<FunctionConfig> configCaptor = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).updateFunction(configCaptor.capture(), isNull(), any());
        FunctionConfig submitted = configCaptor.getValue();
        assertEquals(submitted.getUserConfig().get("big"), 1234567890123456789L);
        assertEquals(submitted.getUserConfig().get("n"), 5L);
        Map<?, ?> secret = (Map<?, ?>) submitted.getSecrets().get("s");
        assertEquals(secret.get("key"), 7L);
    }

    @Test
    public void testInputSpecsAndProducerConfigPreserveIntegers() throws Exception {
        String numbers = "{\"big\":1234567890123456789,\"n\":5}";
        boolean result = cmdFunctions.run(new String[] {"update", "--name", "test-function",
                "--input-specs", """
                        {"input":{"messagePayloadProcessorConfig":{"className":"example.Processor","config":%s}}}
                        """.formatted(numbers),
                "--producer-config", """
                        {"cryptoConfig":{"cryptoKeyReaderClassName":"example.Reader","cryptoKeyReaderConfig":%s}}
                        """.formatted(numbers)});
        assertTrue(result, "pulsar-admin functions update should succeed");

        ArgumentCaptor<FunctionConfig> configCaptor = ArgumentCaptor.forClass(FunctionConfig.class);
        verify(functions).updateFunction(configCaptor.capture(), isNull(), any());
        FunctionConfig submitted = configCaptor.getValue();
        Map<String, Long> expected = Map.of("big", 1234567890123456789L, "n", 5L);
        assertEquals(submitted.getInputSpecs().get("input").getMessagePayloadProcessorConfig().getConfig(), expected);
        assertEquals(submitted.getProducerConfig().getCryptoConfig().getCryptoKeyReaderConfig(), expected);
    }
}
