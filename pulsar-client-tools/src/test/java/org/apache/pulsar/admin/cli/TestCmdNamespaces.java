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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.admin.Namespaces;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaAutoUpdateCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class TestCmdNamespaces {

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws IOException {
        //NOTHING FOR NOW
    }


    @Test
    public void testSetRetentionCmd() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);

        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run("set-retention public/default -s 2T -t 200d".split("\\s+"));
        verify(namespaces, times(1)).setRetention("public/default",
                new RetentionPolicies(200 * 24 * 60, 2 * 1024 * 1024));
   }

    @Test
    public void testSetRetentionRejectsTimeOverflowingIntMinutes() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        // 4294967296 minutes does not fit in an int; (int) 4294967296L == 0, which means "no retention".
        assertFalse(cmd.run("set-retention public/default -s 10G -t 4294967296m".split("\\s+")));
        verify(namespaces, never()).setRetention(any(), any(RetentionPolicies.class));

        // The largest value that fits is still accepted.
        assertTrue(cmd.run("set-retention public/default -s 10G -t 2147483647m".split("\\s+")));
        verify(namespaces, times(1)).setRetention("public/default",
                new RetentionPolicies(Integer.MAX_VALUE, 10 * 1024));
    }

    @Test
    public void testSchemaStrategiesWithTurkishLocale() throws Exception {
        // Isolate both the default locale and System.out from other tests.
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Duser.language=tr", "-Duser.country=TR", "-cp", System.getProperty("java.class.path"),
                SchemaStrategyCommands.class.getName()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try (var output = process.inputReader(StandardCharsets.UTF_8)) {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Schema strategy commands timed out");
            assertThat(output.lines()).contains("ALWAYSCOMPATIBLE", "FULL_TRANSITIVE");
            assertThat(process.exitValue()).isZero();
        } finally {
            process.destroyForcibly();
        }
    }

    public static class SchemaStrategyCommands {
        @SuppressWarnings("deprecation")
        public static void main(String[] args) throws Exception {
            String namespace = "public/default";
            Namespaces namespaces = mock(Namespaces.class);
            PulsarAdmin admin = mock(PulsarAdmin.class);
            when(admin.namespaces()).thenReturn(namespaces);
            when(namespaces.getSchemaAutoUpdateCompatibilityStrategy(namespace))
                    .thenReturn(SchemaAutoUpdateCompatibilityStrategy.AlwaysCompatible);
            when(namespaces.getSchemaCompatibilityStrategy(namespace))
                    .thenReturn(SchemaCompatibilityStrategy.FULL_TRANSITIVE);
            CmdNamespaces cmd = new CmdNamespaces(() -> admin);

            assertTrue(cmd.run(new String[]{"set-schema-autoupdate-strategy", namespace, "-c", "none"}));
            verify(namespaces).setSchemaAutoUpdateCompatibilityStrategy(namespace,
                    SchemaAutoUpdateCompatibilityStrategy.AlwaysCompatible);
            assertTrue(cmd.run(new String[]{"get-schema-autoupdate-strategy", namespace}));
            assertTrue(cmd.run(new String[]{"get-schema-compatibility-strategy", namespace}));

            String set = "set-schema-compatibility-strategy";
            assertFalse(cmd.run(new String[]{set, namespace, "-c", "invalid"}));
            verify(namespaces, never()).setSchemaCompatibilityStrategy(anyString(), any());
            assertTrue(cmd.run(new String[]{set, namespace, "-c", "full_transitive"}));
            assertTrue(cmd.run(new String[]{set, namespace, "-c", "FULL_TRANSITIVE"}));
            verify(namespaces, times(2)).setSchemaCompatibilityStrategy(namespace,
                    SchemaCompatibilityStrategy.FULL_TRANSITIVE);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testSetIsAllowAutoUpdateSchemaCmd() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run("set-is-allow-auto-update-schema public/default --disable"
                .split("\\s+"));
        verify(namespaces, times(1)).setIsAllowAutoUpdateSchema("public/default", false, null);

        cmd.run("set-is-allow-auto-update-schema public/default --enable"
                .split("\\s+"));
        verify(namespaces, times(1)).setIsAllowAutoUpdateSchema("public/default", true, null);

        cmd.run("set-is-allow-auto-update-schema public/default --disable --enable-for-replicator"
                .split("\\s+"));
        verify(namespaces, times(1)).setIsAllowAutoUpdateSchema("public/default", false, Boolean.TRUE);

        cmd.run("set-is-allow-auto-update-schema public/default --enable --enable-for-replicator"
                .split("\\s+"));
        verify(namespaces, times(1)).setIsAllowAutoUpdateSchema("public/default", true, Boolean.TRUE);
    }

    @Test
    public void testSubscriptionPatternEvaluationCmds() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run("get-broker-side-subscription-pattern-evaluation public/default".split("\\s+"));
        verify(namespaces, times(1)).getBrokerSideSubscriptionPatternEvaluation("public/default");

        cmd.run("set-broker-side-subscription-pattern-evaluation public/default --enable".split("\\s+"));
        verify(namespaces, times(1)).setBrokerSideSubscriptionPatternEvaluation("public/default", true);

        cmd.run("set-broker-side-subscription-pattern-evaluation public/default --disable".split("\\s+"));
        verify(namespaces, times(1)).setBrokerSideSubscriptionPatternEvaluation("public/default", false);

        cmd.run("remove-broker-side-subscription-pattern-evaluation public/default".split("\\s+"));
        verify(namespaces, times(1)).removeBrokerSideSubscriptionPatternEvaluation("public/default");

        cmd.run("get-subscription-pattern-max-length public/default".split("\\s+"));
        verify(namespaces, times(1)).getSubscriptionPatternMaxLength("public/default");

        cmd.run("set-subscription-pattern-max-length public/default --max-length 128".split("\\s+"));
        verify(namespaces, times(1)).setSubscriptionPatternMaxLength("public/default", 128);

        cmd.run("remove-subscription-pattern-max-length public/default".split("\\s+"));
        verify(namespaces, times(1)).removeSubscriptionPatternMaxLength("public/default");
    }

    @Test
    public void testSetMessageTTLRejectsValueThatDoesNotFitInInt() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        // 4294967296 seconds does not fit in an int; (int) 4294967296L == 0 would silently disable the TTL.
        cmd.run("set-message-ttl public/default --messageTTL 4294967296s".split("\\s+"));
        verify(namespaces, never()).setNamespaceMessageTTL(anyString(), anyInt());
    }

    @Test
    public void testSetMessageTTLWithValueThatFitsInInt() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run("set-message-ttl public/default --messageTTL 2h".split("\\s+"));
        verify(namespaces, times(1)).setNamespaceMessageTTL("public/default", 7200);
    }

    @Test
    public void testSetBacklogQuotaRejectsLimitTimeThatDoesNotFitInInt() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run("set-backlog-quota public/default -t message_age -p producer_request_hold --limitTime 4294967296s"
                .split("\\s+"));
        verify(namespaces, never()).setBacklogQuota(anyString(), any(), any());
    }

    @Test
    public void testSetInactiveTopicPoliciesRejectsDurationThatDoesNotFitInInt() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);

        cmd.run(("set-inactive-topic-policies public/default -e -m delete_when_no_subscriptions "
                + "--max-inactive-duration 4294967296s").split("\\s+"));
        verify(namespaces, never()).setInactiveTopicPolicies(anyString(), any());
    }
}
