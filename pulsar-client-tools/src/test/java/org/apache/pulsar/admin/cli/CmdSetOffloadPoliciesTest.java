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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import org.apache.pulsar.client.admin.Namespaces;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.TopicPolicies;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests for the {@code set-offload-policies} command of {@link CmdNamespaces}, {@link CmdTopics} and
 * {@link CmdTopicPolicies}: {@code --maxBlockSize} and {@code --readBufferSize} must be sent to the broker only
 * when the user passes them, so a policy set without these options leaves the block and read buffer sizes to
 * the broker's defaults for the driver.
 */
public class CmdSetOffloadPoliciesTest {

    @Test
    public void testNamespaceSetOffloadPoliciesOmitsBlockSizeWhenOptionsAreNotGiven() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);
        cmd.run("set-offload-policies public/default -d google-cloud-storage".split("\\s+"));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(namespaces).setOffloadPolicies(eq("public/default"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertNull(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(),
                "the policy must not carry a max block size when --maxBlockSize is not given, "
                        + "otherwise it overrides the broker's default");
        assertNull(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(),
                "the policy must not carry a read buffer size when --readBufferSize is not given, "
                        + "otherwise it overrides the broker's default");
    }

    @Test
    public void testNamespaceSetOffloadPoliciesSendsBlockSizeWhenOptionsAreGiven() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);
        cmd.run(("set-offload-policies public/default -d google-cloud-storage"
                + " --maxBlockSize 32M --readBufferSize 2M").split("\\s+"));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(namespaces).setOffloadPolicies(eq("public/default"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertEquals(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(), Integer.valueOf(32 * 1024 * 1024));
        assertEquals(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(), Integer.valueOf(2 * 1024 * 1024));
    }

    @Test
    public void testTopicSetOffloadPoliciesOmitsBlockSizeWhenOptionsAreNotGiven() throws Exception {
        Topics topics = mock(Topics.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topics()).thenReturn(topics);

        CmdTopics cmd = new CmdTopics(() -> admin);
        cmd.run("set-offload-policies persistent://public/default/t -d google-cloud-storage".split("\\s+"));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(topics).setOffloadPolicies(eq("persistent://public/default/t"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertNull(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(),
                "the policy must not carry a max block size when --maxBlockSize is not given, "
                        + "otherwise it overrides the broker's default");
        assertNull(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(),
                "the policy must not carry a read buffer size when --readBufferSize is not given, "
                        + "otherwise it overrides the broker's default");
    }

    @Test
    public void testTopicPoliciesSetOffloadPoliciesOmitsBlockSizeWhenOptionsAreNotGiven() throws Exception {
        TopicPolicies topicPolicies = mock(TopicPolicies.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topicPolicies(false)).thenReturn(topicPolicies);

        CmdTopicPolicies cmd = new CmdTopicPolicies(() -> admin);
        cmd.run("set-offload-policies persistent://public/default/t -d google-cloud-storage".split("\\s+"));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(topicPolicies).setOffloadPolicies(eq("persistent://public/default/t"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertNull(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(),
                "the policy must not carry a max block size when --maxBlockSize is not given, "
                        + "otherwise it overrides the broker's default");
        assertNull(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(),
                "the policy must not carry a read buffer size when --readBufferSize is not given, "
                        + "otherwise it overrides the broker's default");
    }

    @Test
    public void testNamespaceSetOffloadPoliciesOmitsBlockSizeWithS3Driver() throws Exception {
        Namespaces namespaces = mock(Namespaces.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.namespaces()).thenReturn(namespaces);

        CmdNamespaces cmd = new CmdNamespaces(() -> admin);
        assertTrue(cmd.run("set-offload-policies public/default -d aws-s3 -r us-east-1 -b test-bucket".split("\\s+")));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(namespaces).setOffloadPolicies(eq("public/default"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertNull(policies.getManagedLedgerOffloadMaxBlockSizeInBytes());
        assertNull(policies.getManagedLedgerOffloadReadBufferSizeInBytes());
        assertNull(policies.getS3ManagedLedgerOffloadMaxBlockSizeInBytes());
        assertNull(policies.getS3ManagedLedgerOffloadReadBufferSizeInBytes());
    }

    @Test
    public void testTopicSetOffloadPoliciesSendsBlockSizeWhenOptionsAreGiven() throws Exception {
        Topics topics = mock(Topics.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topics()).thenReturn(topics);

        CmdTopics cmd = new CmdTopics(() -> admin);
        assertTrue(cmd.run(("set-offload-policies persistent://public/default/t -d google-cloud-storage"
                + " --maxBlockSize 32M --readBufferSize 2M").split("\\s+")));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(topics).setOffloadPolicies(eq("persistent://public/default/t"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertEquals(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(), Integer.valueOf(32 * 1024 * 1024));
        assertEquals(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(), Integer.valueOf(2 * 1024 * 1024));
    }

    @Test
    public void testTopicPoliciesSetOffloadPoliciesSendsBlockSizeWhenOptionsAreGiven() throws Exception {
        TopicPolicies topicPolicies = mock(TopicPolicies.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topicPolicies(false)).thenReturn(topicPolicies);

        CmdTopicPolicies cmd = new CmdTopicPolicies(() -> admin);
        assertTrue(cmd.run(("set-offload-policies persistent://public/default/t -d google-cloud-storage"
                + " -m 33554432 -rb 2097152").split("\\s+")));

        ArgumentCaptor<OffloadPolicies> captor = ArgumentCaptor.forClass(OffloadPolicies.class);
        verify(topicPolicies).setOffloadPolicies(eq("persistent://public/default/t"), captor.capture());
        OffloadPolicies policies = captor.getValue();
        assertEquals(policies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(), Integer.valueOf(32 * 1024 * 1024));
        assertEquals(policies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(), Integer.valueOf(2 * 1024 * 1024));
    }

    @DataProvider
    public Object[][] nonPositiveSizeOptions() {
        return new Object[][] {{"-m 0"}, {"-m -1"}, {"-rb 0"}, {"-rb -1"}};
    }

    @Test(dataProvider = "nonPositiveSizeOptions")
    public void testTopicPoliciesSetOffloadPoliciesRejectsNonPositiveSize(String option) throws Exception {
        TopicPolicies topicPolicies = mock(TopicPolicies.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topicPolicies(false)).thenReturn(topicPolicies);

        CmdTopicPolicies cmd = new CmdTopicPolicies(() -> admin);
        assertFalse(cmd.run(("set-offload-policies persistent://public/default/t -d google-cloud-storage "
                + option).split("\\s+")));

        verify(topicPolicies, never()).setOffloadPolicies(anyString(), any());
    }
}
