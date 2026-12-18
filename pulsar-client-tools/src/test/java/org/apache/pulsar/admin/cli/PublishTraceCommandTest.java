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
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.admin.Brokers;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class PublishTraceCommandTest {
    private static final String TOPIC = "persistent://tenant/ns/orders";
    private static final String BROKER = "broker.example.net:8080";

    @DataProvider
    public Object[][] invalidOptions() {
        return new Object[][] {
                {"1", "0", "10", "--period"},
                {"1", "0", "0s", "--period"},
                {"1", "0", "-2m", "--period"},
                {"1", "0", "1.5s", "--period"},
                {"1", "0", "100ms", "--period"},
                {"1", "0", "3x", "--period"},
                {"1", "0", "9223372036854775807m", "--period"},
                {"1", "0", "9223372036854775807s", "--period"},
                {"-0.1", "0", "10m", "--sample-rate"},
                {"1.1", "0", "10m", "--sample-rate"},
                {"NaN", "0", "10m", "--sample-rate"},
                {"Infinity", "0", "10m", "--sample-rate"},
                {"1", "-1", "10m", "--min-duration-ms"}
        };
    }

    @Test(dataProvider = "invalidOptions")
    public void rejectInvalidOptionsBeforeCallingAdmin(String rate, String threshold, String period, String option) {
        var admin = mock(PulsarAdmin.class);
        assertInvalid(new CmdTopics(() -> admin), option, "start-publish-trace", TOPIC,
                "--sample-rate", rate, "--min-duration-ms", threshold, "--period", period);
        assertInvalid(new CmdBrokers(() -> admin), option, "start-publish-trace", "--broker", BROKER,
                "--sample-rate", rate, "--min-duration-ms", threshold, "--period", period);
        verifyNoInteractions(admin);
    }

    @Test
    public void rejectInvalidTargetsBeforeCallingAdmin() {
        var admin = mock(PulsarAdmin.class);
        for (String target : List.of("orders", "non-persistent://tenant/ns/orders", "segment://tenant/ns/orders")) {
            assertInvalid(new CmdTopics(() -> admin), "topic", "start-publish-trace", target,
                    "--sample-rate", "1", "--min-duration-ms", "0", "--period", "30s");
        }
        assertInvalid(new CmdBrokers(() -> admin), "--broker", "start-publish-trace", "--broker", " ",
                "--sample-rate", "1", "--min-duration-ms", "0", "--period", "30s");
        verifyNoInteractions(admin);
    }

    private static void assertInvalid(CmdBase command, String option, String... args) {
        var error = new StringWriter();
        command.getCommander().setErr(new PrintWriter(error, true));
        assertThat(command.getCommander().execute(args)).isEqualTo(CommandLine.ExitCode.USAGE);
        assertThat(error.toString().lines().findFirst().orElseThrow()).contains(option);
    }

    @Test
    public void acceptRateBoundariesAndConvertUnits() {
        var admin = mock(PulsarAdmin.class);
        var topics = mock(Topics.class);
        var brokers = mock(Brokers.class);
        when(admin.topics()).thenReturn(topics);
        when(admin.brokers()).thenReturn(brokers);
        var response = CompletableFuture.completedFuture(new PublishTraceResponse(List.of()));
        when(topics.startPublishTraceAsync(new PublishTraceRequest(TOPIC, 0, 0, 1))).thenReturn(response);
        when(brokers.startPublishTraceAsync(new PublishTraceRequest(BROKER, 1, 0, 600))).thenReturn(response);
        assertThat(new CmdTopics(() -> admin).run(new String[]{"start-publish-trace", TOPIC,
                "--sample-rate", "0", "--min-duration-ms", "0", "--period", "1s"})).isTrue();
        assertThat(new CmdBrokers(() -> admin).run(new String[]{"start-publish-trace", "--broker", BROKER,
                "--sample-rate", "1", "--min-duration-ms", "0", "--period", "10m"})).isTrue();
    }
}
