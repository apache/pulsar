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
package org.apache.pulsar.functions.runtime;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.functions.instance.InstanceConfig;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionStatus;
import org.testng.annotations.Test;

public class RuntimeSpawnerTest {

    @Test
    public void testGetFunctionStatusAsJsonReturnsValidJson() throws Exception {
        InstanceConfig instanceConfig = new InstanceConfig();
        instanceConfig.setInstanceId(0);
        instanceConfig.setFunctionDetails(new FunctionDetails());

        FunctionStatus status = new FunctionStatus();
        status.setRunning(true);
        status.setNumReceived(5);
        status.setNumSuccessfullyProcessed(3);
        status.setInstanceId("remote-instance");

        Runtime runtime = mock(Runtime.class);
        when(runtime.getFunctionStatus(0)).thenReturn(CompletableFuture.completedFuture(status));
        RuntimeFactory runtimeFactory = mock(RuntimeFactory.class);
        when(runtimeFactory.createContainer(any(), nullable(String.class), nullable(String.class),
                nullable(String.class), nullable(String.class), anyLong())).thenReturn(runtime);

        try (RuntimeSpawner spawner = new RuntimeSpawner(instanceConfig, "code.jar", null, null, null,
                runtimeFactory, 0)) {
            String json = spawner.getFunctionStatusAsJson(0).get(10, TimeUnit.SECONDS);
            JsonObject parsed = JsonParser.parseString(json).getAsJsonObject();

            assertTrue(parsed.get("running").getAsBoolean());
            assertEquals(parsed.get("numReceived").getAsLong(), 5L);
            assertEquals(parsed.get("numSuccessfullyProcessed").getAsLong(), 3L);
            assertEquals(parsed.get("instanceId").getAsString(), "0");
        }
    }
}
