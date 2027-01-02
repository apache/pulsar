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

import static org.apache.pulsar.common.naming.TopicName.DEFAULT_NAMESPACE;
import static org.apache.pulsar.common.naming.TopicName.PUBLIC_TENANT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Lists;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.ListTopicsOptions;
import org.apache.pulsar.client.admin.Lookup;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Schemas;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.LedgerInfo;
import org.apache.pulsar.common.policies.data.PartitionedSubscriptionCursorInternalStats;
import org.apache.pulsar.common.policies.data.PartitionedSubscriptionCursorInternalStats.PartitionError;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TestCmdTopics {

    private static final String PERSISTENT_TOPIC_URL = "persistent://";
    private static final String PARTITIONED_TOPIC_NAME = "my-topic";
    private static final String URL_SLASH = "/";
    private PulsarAdmin pulsarAdmin;
    private CmdTopics cmdTopics;
    private Lookup mockLookup;
    private Topics mockTopics;
    private CmdTopics.PartitionedLookup partitionedLookup;
    private CmdTopics.DeleteCmd deleteCmd;

    @BeforeMethod
    public void setup() throws Exception {
        pulsarAdmin = Mockito.mock(PulsarAdmin.class);
        mockTopics = mock(Topics.class);
        when(pulsarAdmin.topics()).thenReturn(mockTopics);
        Schemas mockSchemas = mock(Schemas.class);
        when(pulsarAdmin.schemas()).thenReturn(mockSchemas);
        mockLookup = mock(Lookup.class);
        when(pulsarAdmin.lookups()).thenReturn(mockLookup);
        when(pulsarAdmin.topics()).thenReturn(mockTopics);
        cmdTopics = spy(new CmdTopics(() -> pulsarAdmin));
        partitionedLookup = spy(cmdTopics.getPartitionedLookup());
        deleteCmd = spy(cmdTopics.getDeleteCmd());
    }

    @Test
    public void testPrintMessagesContinuesAfterNullValue() {
        var tombstone = new MessageImpl<>("topic", "1:2:0", Map.of(), new byte[0], Schema.BYTES,
                new MessageMetadata().setNullValue(true));
        var next = new MessageImpl<>("topic", "1:2:1", Map.of(), new byte[]{65}, Schema.BYTES, new MessageMetadata());
        PrintStream original = System.out;
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream output = new PrintStream(bytes, true, StandardCharsets.UTF_8)) {
            System.setOut(output);
            CmdTopics.printMessages(List.of(tombstone, next), false, null);
        } finally {
            System.setOut(original);
            tombstone.release();
            next.release();
        }
        String text = bytes.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Null value"));
        assertTrue(text.indexOf("Batch Message ID: 1:2:1") > text.indexOf("Null value"));
        assertTrue(text.contains("41"));
    }

    @Test
    public void publishTracePrintsPhysicalAndLogicalRetryCommands() {
        String logical = "topic://tenant/ns/orders";
        String physical = "segment://tenant/ns/orders/0000-ffff-0";
        var request = new PublishTraceRequest(logical, 0.5, 5, 600);
        var row = new Result(physical, "unconfirmed", null, null, null, "Lost reply", true);
        when(mockTopics.startPublishTraceAsync(request))
                .thenReturn(CompletableFuture.completedFuture(new PublishTraceResponse(List.of(row))));
        var output = new StringWriter();
        cmdTopics.getCommander().setOut(new PrintWriter(output, true));
        assertTrue(cmdTopics.run(new String[]{"start-publish-trace", "--sample-rate", "0.5", "--min-duration-ms",
                "5", "--period", "10m", logical}));
        String retry = "pulsar-admin topics start-publish-trace --sample-rate 0.5 --min-duration-ms 5 --period 10m '";
        assertTrue(output.toString().contains(retry + logical + "'"));
        assertTrue(output.toString().contains(retry + physical + "'"));
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws IOException {
        //NOTHING FOR NOW
    }

    private static LedgerInfo newLedger(long id, long entries, long size) {
        LedgerInfo l = new LedgerInfo();
        l.ledgerId = id;
        l.entries = entries;
        l.size = size;
        return l;
    }

    @Test
    public void testFindFirstLedgerWithinThreshold() throws Exception {
        List<LedgerInfo> ledgers = new ArrayList<>();
        ledgers.add(newLedger(0, 10, 1000));
        ledgers.add(newLedger(1, 10, 2000));
        ledgers.add(newLedger(2, 10, 3000));

        // test huge threshold
        Assert.assertNull(CmdTopics.findFirstLedgerWithinThreshold(ledgers, Long.MAX_VALUE));

        // test small threshold
        Assert.assertEquals(CmdTopics.findFirstLedgerWithinThreshold(ledgers, 0),
                            new MessageIdImpl(2, 0, -1));

        // test middling thresholds
        Assert.assertEquals(CmdTopics.findFirstLedgerWithinThreshold(ledgers, 1000),
                            new MessageIdImpl(2, 0, -1));
        Assert.assertEquals(CmdTopics.findFirstLedgerWithinThreshold(ledgers, 5000),
                            new MessageIdImpl(1, 0, -1));
    }

    @Test
    public void testListCmd() throws Exception {
        List<String> topicList = Lists.newArrayList("persistent://public/default/t1", "persistent://public/default/t2",
                "persistent://public/default/t3");

        Topics topics = mock(Topics.class);
        doReturn(topicList).when(topics).getList(anyString(), any());
        doReturn(topicList).when(topics).getList(anyString(), any(), any(ListTopicsOptions.class));

        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.topics()).thenReturn(topics);

        assertEquals(admin.topics().getList("test", TopicDomain.persistent), topicList);

        CmdTopics cmd = new CmdTopics(() -> admin);
        @Cleanup
        StringWriter stringWriter = new StringWriter();
        @Cleanup
        PrintWriter printWriter = new PrintWriter(stringWriter);
        cmd.getCommander().setOut(printWriter);

        cmd.run("list public/default".split("\\s+"));
        Assert.assertEquals(stringWriter.toString(), String.join("\n", topicList) + "\n");
    }

    @Test
    public void testSubscriptionCursorStatsOutput() throws Exception {
        String topic = "persistent://public/default/my-topic";
        CursorStats stats = new CursorStats();
        stats.markDeletePosition = "1:2";
        when(mockTopics.getSubscriptionCursorInternalStats(topic, "sub", false)).thenReturn(stats);
        StringWriter output = new StringWriter();
        cmdTopics.getCommander().setOut(new PrintWriter(output));

        assertThat(cmdTopics.run(new String[] {"stats-internal", "-s", "sub", topic})).isTrue();
        assertThat(output.toString()).contains("markDeletePosition", "1:2")
                .doesNotContain("individuallyDeletedMessages");

        CursorStats completeStats = new CursorStats();
        completeStats.individuallyDeletedMessages = "[(1:3..1:4]]";
        when(mockTopics.getSubscriptionCursorInternalStats(topic, "sub", true)).thenReturn(completeStats);
        CmdTopics detailed = new CmdTopics(() -> pulsarAdmin);
        output.getBuffer().setLength(0);
        detailed.getCommander().setOut(new PrintWriter(output));

        assertThat(detailed.run(new String[] {
                "stats-internal", "--subscription", "sub", "--include-individual-deleted-messages", topic})).isTrue();
        assertThat(output.toString()).contains("individuallyDeletedMessages",
                completeStats.individuallyDeletedMessages);
    }

    @Test
    public void testPartitionedSubscriptionCursorStatsPrintsPartialResult() throws Exception {
        String topic = "persistent://public/default/my-topic";
        var partial = new PartitionedSubscriptionCursorInternalStats(new PartitionedTopicMetadata(2),
                Map.of(topic + "-partition-0", new CursorStats()),
                Map.of(topic + "-partition-1", new PartitionError(404, "NOT_FOUND", "Subscription not found")));
        when(mockTopics.getPartitionedSubscriptionCursorInternalStats(topic, "sub", true)).thenReturn(partial);
        StringWriter output = new StringWriter();
        cmdTopics.getCommander().setOut(new PrintWriter(output));

        assertThat(cmdTopics.run(new String[] {
                "partitioned-stats-internal", "-s", "sub", "--include-individual-deleted-messages", topic})).isTrue();
        assertThat(output.toString()).contains(
                "\"complete\" : false", topic + "-partition-0", topic + "-partition-1", "NOT_FOUND");
    }

    @DataProvider
    public Object[][] invalidSubscriptionCursorStatsOptions() {
        String topic = "persistent://public/default/my-topic";
        String nonPersistentTopic = "non-persistent://public/default/my-topic";
        return new Object[][] {
                {new String[] {"stats-internal", "-s", "sub", "--metadata", topic}},
                {new String[] {"stats-internal", "-s", "sub", "--metadata=false", topic}},
                {new String[] {"stats-internal", "--include-individual-deleted-messages", topic}},
                {new String[] {"partitioned-stats-internal", "--include-individual-deleted-messages=false", topic}},
                {new String[] {"stats-internal", "-s", "sub", nonPersistentTopic}},
                {new String[] {"partitioned-stats-internal", "-s", "sub", nonPersistentTopic}},
        };
    }

    @Test(dataProvider = "invalidSubscriptionCursorStatsOptions")
    public void testRejectsInvalidSubscriptionCursorStatsOptions(String[] args) {
        cmdTopics.getCommander().setErr(new PrintWriter(new StringWriter()));
        assertThat(cmdTopics.run(args)).isFalse();
        verifyNoInteractions(mockTopics);
    }

    @Test
    public void testSubscriptionCursorStatsPropagatesAdminFailure() throws Exception {
        String topic = "persistent://public/default/my-topic";
        when(mockTopics.getPartitionedSubscriptionCursorInternalStats(topic, "sub", false))
                .thenThrow(new PulsarAdminException.NotFoundException(null, "No partition result", 404));
        cmdTopics.getCommander().setErr(new PrintWriter(new StringWriter()));

        assertThat(cmdTopics.run(new String[] {"partitioned-stats-internal", "-s", "sub", topic})).isFalse();
    }

    @Test
    public void testTopicInternalStatsStillIncludesCursorRanges() throws Exception {
        String topic = "persistent://public/default/my-topic";
        PersistentTopicInternalStats stats = new PersistentTopicInternalStats();
        CursorStats cursor = new CursorStats();
        cursor.individuallyDeletedMessages = "[(1:3..1:4]]";
        stats.cursors = Map.of("sub", cursor);
        when(mockTopics.getInternalStats(topic, true)).thenReturn(stats);
        StringWriter output = new StringWriter();
        cmdTopics.getCommander().setOut(new PrintWriter(output));

        assertThat(cmdTopics.run(new String[] {"stats-internal", "--metadata", topic})).isTrue();
        assertThat(output.toString()).contains("cursors", "individuallyDeletedMessages",
                cursor.individuallyDeletedMessages);
    }

    @Test
    public void testPartitionedLookup() throws Exception {
        partitionedLookup.topicName = "persistent://public/default/my-topic";
        partitionedLookup.run();
        StringBuilder topic = new StringBuilder();
        topic.append(PERSISTENT_TOPIC_URL);
        topic.append(PUBLIC_TENANT);
        topic.append(URL_SLASH);
        topic.append(DEFAULT_NAMESPACE);
        topic.append(URL_SLASH);
        topic.append(PARTITIONED_TOPIC_NAME);
        verify(mockLookup).lookupPartitionedTopic(eq(topic.toString()));
    }

    @Test
    public void testPartitionedLookupSortByBroker() throws Exception {
        partitionedLookup.topicName = "persistent://public/default/my-topic";
        partitionedLookup.run();
        StringBuilder topic = new StringBuilder();
        topic.append(PERSISTENT_TOPIC_URL);
        topic.append(PUBLIC_TENANT);
        topic.append(URL_SLASH);
        topic.append(DEFAULT_NAMESPACE);
        topic.append(URL_SLASH);
        topic.append(PARTITIONED_TOPIC_NAME);
        partitionedLookup.sortByBroker = true;
        verify(mockLookup).lookupPartitionedTopic(eq(topic.toString()));
    }
    @Test
    public void testRunDeleteSingleTopic() throws PulsarAdminException, IOException {
        // Setup: Specify a single topic to delete
        deleteCmd.topic = "persistent://tenant/namespace/topic";

        // Act: Run the delete command
        deleteCmd.run();

        // Assert: Verify that the delete method was called once for the specified topic
        verify(mockTopics, times(1)).delete("persistent://tenant/namespace/topic", false);
    }

    @Test
    public void testRunDeleteMultipleTopics() throws PulsarAdminException, IOException {
        // Setup: Specify a regex to delete multiple topics
        deleteCmd.topic = "persistent://tenant/namespace/.*";
        deleteCmd.regex = true;

        // Mock: Simulate the return of multiple topics that match the regex
        when(mockTopics.getList("tenant/namespace")).thenReturn(List.of(
                "persistent://tenant/namespace/topic1",
                "persistent://tenant/namespace/topic2"));

        // Act: Run the delete command
        deleteCmd.run();

        // Assert: Verify that the delete method was called once for each of the matching topics
        verify(mockTopics, times(1)).getList("tenant/namespace");
        verify(mockTopics, times(1)).delete("persistent://tenant/namespace/topic1", false);
        verify(mockTopics, times(1)).delete("persistent://tenant/namespace/topic2", false);
    }

    @Test
    public void testRunDeleteTopicsFromFile() throws PulsarAdminException, IOException {
        // Setup: Create a temporary file and write some topics to it
        Path tempFile = Files.createTempFile("topics", ".txt");
        List<String> topics = List.of(
                "persistent://tenant/namespace/topic1",
                "persistent://tenant/namespace/topic2");
        Files.write(tempFile, topics);

        // Setup: Specify the temporary file as input for the delete command
        deleteCmd.topic = tempFile.toString();
        deleteCmd.readFromFile = true;

        // Act: Run the delete command
        deleteCmd.run();

        // Assert: Verify that the delete method was called once for each topic in the file
        for (String topic : topics) {
            verify(mockTopics, times(1)).delete(topic, false);
        }

        // Cleanup: Delete the temporary file
        Files.delete(tempFile);
    }

    @Test
    public void testRunDeleteTopicsFromFileWithException() throws PulsarAdminException, IOException {
        // Setup: Create a temporary file and write some topics to it.
        // Configure the delete method of mockTopics to throw a PulsarAdminException on any input.
        doThrow(new PulsarAdminException("mock fail")).when(mockTopics).delete(anyString(), anyBoolean());
        Path tempFile = Files.createTempFile("topics", ".txt");
        List<String> topics = List.of(
                "persistent://tenant/namespace/topic1",
                "persistent://tenant/namespace/topic2");
        Files.write(tempFile, topics);

        // Setup: Specify the temporary file as input for the delete command
        deleteCmd.topic = tempFile.toString();
        deleteCmd.readFromFile = true;

        // Act: Run the delete command
        // Since we have configured the delete method of mockTopics to throw an exception when called,
        // an exception should be thrown here.
        deleteCmd.run();

        // Assert: Verify that the delete method was called once for each topic in the file,
        // even if one of them threw an exception.
        // This proves that the program continues to attempt to delete the other topics
        // even if an exception occurred while deleting a topic.
        for (String topic : topics) {
            verify(mockTopics, times(1)).delete(topic, false);
        }

        // Cleanup: Delete the temporary file and recreate the mockTopics.
        Files.delete(tempFile);
        mockTopics = mock(Topics.class);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetRetentionCmd() throws Exception {
        cmdTopics.run("set-retention public/default/topic -s 2T -t 200d".split("\\s+"));
        verify(mockTopics, times(1)).setRetention("persistent://public/default/topic",
                new RetentionPolicies(200 * 24 * 60, 2 * 1024 * 1024));
    }

    @Test
    public void testSetMessageTTLRejectsValueThatDoesNotFitInInt() throws Exception {
        // 4294967296 seconds does not fit in an int; (int) 4294967296L == 0 would silently disable the TTL.
        cmdTopics.run("set-message-ttl public/default/topic -t 4294967296s".split("\\s+"));
        verify(mockTopics, never()).setMessageTTL(anyString(), anyInt());
    }

    @Test
    public void testSetBacklogQuotaRejectsLimitTimeThatDoesNotFitInInt() throws Exception {
        cmdTopics.run(("set-backlog-quota public/default/topic -t message_age -p producer_request_hold "
                + "--limitTime 4294967296s").split("\\s+"));
        verify(mockTopics, never()).setBacklogQuota(anyString(), any(), any());
    }

    @Test
    public void testSetInactiveTopicPoliciesRejectsDurationThatDoesNotFitInInt() throws Exception {
        cmdTopics.run(("set-inactive-topic-policies public/default/topic -e -m delete_when_no_subscriptions "
                + "--max-inactive-duration 4294967296s").split("\\s+"));
        verify(mockTopics, never()).setInactiveTopicPolicies(anyString(), any());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetRetentionRejectsTimeOverflowingIntMinutes() throws Exception {
        // 4294967296 minutes does not fit in an int; (int) 4294967296L == 0, which means "no retention".
        assertFalse(cmdTopics.run("set-retention public/default/topic -s 10G -t 4294967296m".split("\\s+")));
        verify(mockTopics, never()).setRetention(any(), any(RetentionPolicies.class));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetPersistenceWithDefaultMarkDeleteRate() throws Exception {
        // Test that the default value is now -1 (unset) instead of 0
        cmdTopics.run("set-persistence persistent://public/default/topic -e 2 -w 2 -a 2".split("\\s+"));
        verify(mockTopics, times(1)).setPersistence("persistent://public/default/topic",
                new PersistencePolicies(2, 2, 2, -1.0, null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetPersistenceWithNegativeMarkDeleteRate() throws Exception {
        // Test that negative values are now allowed (previously would throw exception)
        cmdTopics.run("set-persistence persistent://public/default/topic -e 2 -w 2 -a 2 -r -5.0".split("\\s+"));
        verify(mockTopics, times(1)).setPersistence("persistent://public/default/topic",
                new PersistencePolicies(2, 2, 2, -5.0, null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetPersistenceWithZeroMarkDeleteRate() throws Exception {
        // Test that zero is still allowed
        cmdTopics.run("set-persistence persistent://public/default/topic -e 2 -w 2 -a 2 -r 0".split("\\s+"));
        verify(mockTopics, times(1)).setPersistence("persistent://public/default/topic",
                new PersistencePolicies(2, 2, 2, 0.0, null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetPersistenceWithPositiveMarkDeleteRate() throws Exception {
        // Test that positive values still work
        cmdTopics.run("set-persistence persistent://public/default/topic -e 2 -w 2 -a 2 -r 10.5".split("\\s+"));
        verify(mockTopics, times(1)).setPersistence("persistent://public/default/topic",
                new PersistencePolicies(2, 2, 2, 10.5, null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testSetPersistenceWithUnsetMarkDeleteRate() throws Exception {
        // Test explicitly setting to -1 (unset)
        cmdTopics.run("set-persistence persistent://public/default/topic -e 2 -w 2 -a 2 -r -1".split("\\s+"));
        verify(mockTopics, times(1)).setPersistence("persistent://public/default/topic",
                new PersistencePolicies(2, 2, 2, -1.0, null));
    }
}
