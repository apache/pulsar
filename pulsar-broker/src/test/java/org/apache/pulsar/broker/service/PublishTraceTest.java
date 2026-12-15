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

package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.PublishTraceRule.Scope;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class PublishTraceTest extends ProducerConsumerBase {
    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        internalSetup();
        producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test(timeOut = 30000)
    public void logicalTracingRequiresAuthenticationButExactPartitionStillWorks() throws Exception {
        assertThat(conf.isAuthenticationEnabled()).isFalse();
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        String partition = TopicName.get(topic).getPartition(0).toString();
        var loaded = loadPersistentTopic(partition);

        var topics = (TopicsImpl) admin.topics();
        var exact = new PublishTraceRequest(partition, 1, 0, 60);
        assertAuthenticationRequired(topics.startPublishTraceAsync(new PublishTraceRequest(topic, 1, 0, 60)));
        assertAuthenticationRequired(topics.checkPublishTraceFanoutAsync());
        assertAuthenticationRequired(topics.startLogicalPublishTraceAsync(exact, System.currentTimeMillis() + 60_000));
        assertThat(loaded.activePublishTraceRule()).isNull();

        var result = topics.startPublishTraceAsync(exact).get(10, TimeUnit.SECONDS);
        assertThat(result.results().get(0).status()).isEqualTo("started");
    }

    private static void assertAuthenticationRequired(CompletableFuture<?> request) {
        assertThatThrownBy(() -> request.get(10, TimeUnit.SECONDS)).cause()
                .isInstanceOfSatisfying(PulsarAdminException.class, error -> {
                    assertThat(error.getStatusCode()).isEqualTo(403);
                    assertThat(error.getHttpError()).contains("authentication to be enabled", "superuser");
                });
    }

    @Test(timeOut = 30000)
    public void unloadingBundleReturnsRetryableFailureWithoutInstallingRule() throws Exception {
        String name = newTopicName();
        var topic = loadPersistentTopic(name);
        var namespaces = getPulsar().getNamespaceService();
        var bundle = namespaces.getBundleAsync(TopicName.get(name)).get();
        var ownership = namespaces.getOwnershipCache();
        var request = new PublishTraceRequest(name, 1, 0, 60);
        ownership.updateBundleState(bundle, false).get();
        try {
            var response = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS);
            assertThat(response.results()).singleElement().satisfies(row -> {
                assertThat(row.target()).isEqualTo(name);
                assertThat(row.status()).isEqualTo("failed");
                assertThat(row.retryable()).isTrue();
            });
            assertThat(topic.activePublishTraceRule()).isNull();
        } finally {
            ownership.updateBundleState(bundle, true).get();
        }
        assertThat(admin.topics().startPublishTraceAsync(request).get().results().get(0).status()).isEqualTo("started");
    }

    @Test(timeOut = 30000)
    public void sampledReceiptBelowThresholdDoesNotLog() throws Exception {
        String topic = newTopicName();
        loadPersistentTopic(topic);
        var request = new PublishTraceRequest(topic, 1, 60_000, 60);
        var result = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS);
        assertThat(result.results().get(0).status()).isEqualTo("started");
        try (var logs = TestLogAppender.create(Producer.class)) {
            // Closing the producer waits for the broker to finish handling the receipt.
            try (var producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
                producer.send(new byte[1]);
            }
            assertThat(logs.getEvents().stream().map(e -> e.getMessage().getFormattedMessage()))
                    .noneMatch(message -> message.contains("broker_publish_trace") && message.contains(topic));
        }
    }

    @Test
    public void nativeReceiptsIncludeOnlyStagesTraversed() throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus("my-property/my-ns", true);
        admin.topics().createNonPartitionedTopic(topic);
        loadPersistentTopic(topic);
        var request = new PublishTraceRequest(topic, 1, 0, 60);
        var first = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS);
        assertThat(first.results()).singleElement().satisfies(r -> assertThat(r.status()).isEqualTo("started"));
        var repeat = admin.topics().startPublishTraceAsync(new PublishTraceRequest(topic, 0, 1000, 3)).get();
        assertThat(repeat.results().get(0).expiresAt()).isEqualTo(first.results().get(0).expiresAt());
        try (var logs = TestLogAppender.create(Producer.class);
             var producer = pulsarClient.newProducer().topic(topic).producerName("traced").enableBatching(false)
                     .create()) {
            for (int i = 0; i < 2; i++) {
                producer.newMessage().sequenceId(8).value(new byte[1]).send();
            }
            Awaitility.await().untilAsserted(() -> {
                List<String> messages = logs.getEvents().stream().map(e -> e.getMessage().getFormattedMessage())
                        .filter(s -> s.startsWith("{") && s.contains(topic)).toList();
                assertThat(messages).hasSize(2);
                var reader = ObjectMapperFactory.getMapper().reader();
                var normal = reader.readTree(messages.get(0));
                var duplicate = reader.readTree(messages.get(1));
                assertThat(normal.get("event").asText()).isEqualTo("broker_publish_trace");
                assertThat(normal.get("path").asText()).isEqualTo("non_transactional");
                assertThat(normal.get("spans").findValuesAsText("stage")).contains("ml_queue",
                        "bookkeeper_add_to_callback", "topic_complete", "receipt_send");
                JsonNode receipt = normal.get("spans").findParents("stage").stream()
                        .filter(s -> "receipt_send".equals(s.get("stage").asText())).findFirst().orElseThrow();
                assertThat(receipt.get("end_ns").asLong() - normal.get("trace_start_ns").asLong())
                        .isEqualTo(normal.get("duration_ns").asLong());
                assertThat(duplicate.get("spans").findValuesAsText("result")).containsExactly("duplicate");
                assertThat(duplicate.get("spans").findValuesAsText("stage")).contains("receipt_send")
                        .doesNotContain("bookkeeper_add_to_callback", "topic_complete");
            });
        }
        admin.topics().unload(topic);
        PersistentTopic reloaded = loadPersistentTopic(topic);
        assertThat(reloaded.activePublishTraceRule()).isNull();
    }

    @Test(timeOut = 30000)
    public void sampledReceiptCompletesAfterExactRuleExpires() throws Exception {
        String logical = newTopicName();
        admin.topics().createPartitionedTopic(logical, 1);
        String name = TopicName.get(logical).getPartition(0).toString();
        var topic = loadPersistentTopic(name);
        var fallback = new PublishTraceRule(Scope.LOGICAL, 0, 1000, 60, System.currentTimeMillis() + 60000, null);
        assertThat(topic.startPublishTrace(fallback).status()).isEqualTo("started");
        try (var logs = TestLogAppender.create(Producer.class);
             var producer = pulsarClient.newProducer().topic(name).enableBatching(false).create()) {
            var result = admin.topics().startPublishTraceAsync(new PublishTraceRequest(name, 1, 0, 2)).get();
            assertThat(result.results().get(0).status()).isEqualTo("started");
            var release = new CompletableFuture<Void>();
            var ledger = (ManagedLedgerImpl) topic.getManagedLedger();
            var gate = CompletableFuture.runAsync(() -> release.orTimeout(12, TimeUnit.SECONDS).join(),
                    ledger.getExecutor());
            CompletableFuture<?> inFlight;
            try {
                inFlight = producer.sendAsync(new byte[1]);
                Awaitility.await().until(() -> topic.getPendingWriteOps().get() == 1);
                Awaitility.await().until(() -> topic.activePublishTraceRule() == fallback);
            } finally {
                release.complete(null);
            }
            gate.get(5, TimeUnit.SECONDS);
            inFlight.get(5, TimeUnit.SECONDS);
            producer.send(new byte[1]);
            assertThat(logs.getEvents().stream().map(e -> e.getMessage().getFormattedMessage())
                    .filter(s -> s.startsWith("{") && s.contains(name))).hasSize(1);
        }
    }

    @Test
    public void concurrentExactStartsInstallOneRuleAndRetainItsDeadline() throws Exception {
        String logical = newTopicName();
        admin.topics().createPartitionedTopic(logical, 1);
        String name = TopicName.get(logical).getPartition(0).toString();
        loadPersistentTopic(name);
        var request = new PublishTraceRequest(name, 1, 0, 60);
        var starts = IntStream.range(0, 16).mapToObj(i -> admin.topics().startPublishTraceAsync(request)).toList();
        CompletableFuture.allOf(starts.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
        var rows = starts.stream().map(f -> f.join().results().get(0)).toList();
        assertThat(rows.stream().filter(row -> "started".equals(row.status()))).hasSize(1);
        assertThat(rows.stream().filter(row -> "retained".equals(row.status()))).hasSize(15);
        assertThat(rows.stream().map(row -> row.expiresAt()).distinct()).hasSize(1);
    }

    @Test(timeOut = 30000)
    public void firstSendAfterReconnectUsesInstalledRule() throws Exception {
        String name = newTopicName();
        admin.topics().createNonPartitionedTopic(name);
        try (var client = newPulsarClient();
             var producer = (ProducerImpl<byte[]>) client.newProducer().topic(name).enableBatching(false).create();
             var logs = TestLogAppender.create(Producer.class)) {
            producer.send(new byte[1]);
            var firstConnection = producer.getClientCnx();
            var request = new PublishTraceRequest(name, 1, 0, 60);
            assertThat(admin.topics().startPublishTraceAsync(request).get().results().get(0).status())
                    .isEqualTo("started");
            firstConnection.ctx().close().sync();
            Awaitility.await().until(() -> producer.isConnected() && producer.getClientCnx() != firstConnection);
            producer.send(new byte[1]);
            Awaitility.await().untilAsserted(() -> assertThat(logs.getEvents().stream()
                    .map(e -> e.getMessage().getFormattedMessage())
                    .filter(s -> s.startsWith("{") && s.contains(name))).hasSize(1));
        }
    }

    private PersistentTopic loadPersistentTopic(String name) throws Exception {
        admin.lookups().lookupTopic(name);
        return (PersistentTopic) pulsar.getBrokerService().getTopic(name, true)
                .get(10, TimeUnit.SECONDS).orElseThrow();
    }
}
