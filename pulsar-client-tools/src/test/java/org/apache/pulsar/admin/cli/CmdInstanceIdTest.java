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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import org.apache.pulsar.client.admin.Functions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.Sinks;
import org.apache.pulsar.client.admin.Sources;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class CmdInstanceIdTest {

    @DataProvider
    public Object[][] blankInstanceIds() {
        return new Object[][] {
                {"start", ""}, {"start", " "},
                {"stop", ""}, {"stop", " "},
                {"restart", ""}, {"restart", " "}
        };
    }

    @Test(dataProvider = "blankInstanceIds")
    public void testBlankInstanceIdDoesNotTargetAllFunctions(String action, String instanceId) throws Exception {
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Functions functions = mock(Functions.class);
        when(admin.functions()).thenReturn(functions);
        CmdFunctions cmd = new CmdFunctions(() -> admin);

        assertThat(cmd.run(new String[] {action, "--name", "test", "--instance-id", instanceId})).isFalse();
        verifyNoInteractions(functions);
    }

    @Test(dataProvider = "blankInstanceIds")
    public void testBlankInstanceIdDoesNotTargetAllSinks(String action, String instanceId) {
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Sinks sinks = mock(Sinks.class);
        when(admin.sinks()).thenReturn(sinks);
        CmdSinks cmd = new CmdSinks(() -> admin);

        assertThat(cmd.run(new String[] {action, "--name", "test", "--instance-id", instanceId})).isFalse();
        verifyNoInteractions(sinks);
    }

    @Test(dataProvider = "blankInstanceIds")
    public void testBlankInstanceIdDoesNotTargetAllSources(String action, String instanceId) {
        PulsarAdmin admin = mock(PulsarAdmin.class);
        Sources sources = mock(Sources.class);
        when(admin.sources()).thenReturn(sources);
        CmdSources cmd = new CmdSources(() -> admin);

        assertThat(cmd.run(new String[] {action, "--name", "test", "--instance-id", instanceId})).isFalse();
        verifyNoInteractions(sources);
    }
}
