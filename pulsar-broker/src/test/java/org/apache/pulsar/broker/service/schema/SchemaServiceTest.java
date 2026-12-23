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
package org.apache.pulsar.broker.service.schema;

import static io.opentelemetry.sdk.testing.assertj.OpenTelemetryAssertions.assertThat;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy.BACKWARD;
import static org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy.BACKWARD_TRANSITIVE;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.fail;
import static org.testng.AssertJUnit.assertEquals;
import static org.testng.AssertJUnit.assertNull;
import com.google.common.collect.Multimap;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import io.opentelemetry.api.common.Attributes;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.StreamSupport;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.schema.SchemaRegistry.SchemaAndMetadata;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.NotExistSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.SchemaException;
import org.apache.pulsar.broker.service.schema.generated.enums.NativeLegacyEnum;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.client.impl.schema.ProtobufNativeSchemaUtils;
import org.apache.pulsar.client.impl.schema.generic.GenericProtobufNativeSchema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.protocol.schema.IsCompatibilityResponse;
import org.apache.pulsar.common.protocol.schema.ProtobufNativeSchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaInfoWithVersion;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.apache.zookeeper.AddWatchMode;
import org.apache.zookeeper.AsyncCallback.MultiCallback;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.OpResult;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.awaitility.Awaitility;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SchemaServiceTest extends MockedPulsarServiceBaseTest {

    // Metrics, client/admin calls and broker startup checks need the complete broker fixture.
    private static final String REQUIRES_BROKER = "requires-broker";

    private static final Clock MockClock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

    private final String schemaId1 = "1/2/3/4";
    private static final String userId = "user";

    private static final String schemaJson1 =
            "{\"type\":\"record\",\"name\":\"DefaultTest\",\"namespace\":\"org.apache.pulsar.broker.service.schema"
                    + ".AvroSchemaCompatibilityCheckTest\",\"fields\":[{\"name\":\"field1\",\"type\":\"string\"}]}";
    private static final SchemaData schemaData1 = getSchemaData(schemaJson1);

    private static final String schemaJson2 =
            "{\"type\":\"record\",\"name\":\"DefaultTest\",\"namespace\":\"org.apache.pulsar.broker.service.schema"
                    + ".AvroSchemaCompatibilityCheckTest\",\"fields\":[{\"name\":\"field1\",\"type\":\"string\"},"
                    + "{\"name\":\"field2\",\"type\":\"string\",\"default\":\"foo\"}]}";
    private static final SchemaData schemaData2 = getSchemaData(schemaJson2);

    private static final String schemaJson3 =
            "{\"type\":\"record\",\"name\":\"DefaultTest\",\"namespace\":\"org.apache.pulsar.broker.service.schema"
                    + ".AvroSchemaCompatibilityCheckTest\",\"fields\":[{\"name\":\"field1\",\"type\":\"string\"},"
                    + "{\"name\":\"field2\",\"type\":\"string\"}]}";
    private static final SchemaData schemaData3 = getSchemaData(schemaJson3);

    private SchemaRegistryServiceImpl schemaRegistryService;
    private boolean runningBroker;

    @BeforeMethod
    protected void setup(Method method) throws Exception {
        schemaRegistryService = null;
        if (List.of(method.getAnnotation(Test.class).groups()).contains(REQUIRES_BROKER)) {
            setup();
        } else {
            runningBroker = false;
            incrementSetupNumber();
            conf.setSchemaRegistryStorageClassName(
                    "org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorageFactory");
            doInitConf();
            conf.setBrokerShutdownTimeoutMs(5000L);
            // Keep the real schema storage and ZK metadata path, with fresh state for every invocation.
            pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                    .config(conf)
                    .spyByDefault()
                    .withMockZookeeper(true)
                    .build();
            pulsar = pulsarTestContext.getPulsarService();
            setupSchemaRegistry();
        }
    }

    @Override
    protected void setup() throws Exception {
        runningBroker = true;
        conf.setSchemaRegistryStorageClassName(
                "org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorageFactory");
        super.internalSetup();
        setupSchemaRegistry();
        setupDefaultTenantAndNamespace();
    }

    private void setupSchemaRegistry() throws Exception {
        setupSchemaRegistry(pulsar);
    }

    private void setupSchemaRegistry(PulsarService pulsarService) throws Exception {
        BookkeeperSchemaStorage storage = new BookkeeperSchemaStorage(pulsarService);
        storage.start();
        Map<SchemaType, SchemaCompatibilityCheck> checkMap = new HashMap<>();
        checkMap.put(SchemaType.AVRO, new AvroSchemaCompatibilityCheck());
        checkMap.put(SchemaType.PROTOBUF_NATIVE, new ProtobufNativeSchemaAdvancedCompatibilityCheck());
        checkMap.put(SchemaType.KEY_VALUE, new KeyValueSchemaCompatibilityCheck(checkMap));
        schemaRegistryService = new SchemaRegistryServiceImpl(storage, checkMap, MockClock, pulsarService);

        var schemaRegistryStats =
                Mockito.spy((SchemaRegistryStats) FieldUtils.readField(schemaRegistryService, "stats", true));
        // Disable periodic cleanup of Prometheus entries.
        Mockito.doNothing().when(schemaRegistryStats).run();
        FieldUtils.writeField(schemaRegistryService, "stats", schemaRegistryStats, true);
    }

    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder pulsarTestContextBuilder) {
        super.customizeMainPulsarTestContextBuilder(pulsarTestContextBuilder);
        pulsarTestContextBuilder.enableOpenTelemetry(true);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (runningBroker) {
            super.internalCleanup();
            schemaRegistryService.close();
        } else {
            try {
                if (schemaRegistryService != null) {
                    schemaRegistryService.close();
                }
            } finally {
                schemaRegistryService = null;
                super.internalCleanup();
            }
        }
    }

    @Test(groups = REQUIRES_BROKER)
    public void testSchemaRegistryMetrics() throws Exception {
        String schemaId = "tenant/ns/topic" + UUID.randomUUID();
        String namespace = TopicName.get(schemaId).getNamespace();
        putSchema(schemaId, schemaData1, version(0));
        getSchema(schemaId, version(0));
        deleteSchema(schemaId, version(1));

        var otelMetrics = pulsarTestContext.getOpenTelemetryMetricReader().collectAllMetrics();
        assertThat(otelMetrics).anySatisfy(metric -> assertThat(metric)
                .hasName(SchemaRegistryStats.SCHEMA_REGISTRY_REQUEST_DURATION_METRIC_NAME)
                .hasHistogramSatisfying(histogram -> histogram.hasPointsSatisfying(
                        point -> point
                                .hasAttributes(Attributes.of(OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                        SchemaRegistryStats.REQUEST_TYPE_KEY, "delete",
                                        SchemaRegistryStats.RESPONSE_TYPE_KEY, "success"))
                                .hasCount(1),
                        point -> point
                                .hasAttributes(Attributes.of(OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                        SchemaRegistryStats.REQUEST_TYPE_KEY, "put",
                                        SchemaRegistryStats.RESPONSE_TYPE_KEY, "success"))
                                .hasCount(1),
                        point -> point
                                .hasAttributes(Attributes.of(OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                        SchemaRegistryStats.REQUEST_TYPE_KEY, "list",
                                        SchemaRegistryStats.RESPONSE_TYPE_KEY, "success"))
                                .hasCount(1),
                        point -> point
                                .hasAttributes(Attributes.of(OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                        SchemaRegistryStats.REQUEST_TYPE_KEY, "get",
                                        SchemaRegistryStats.RESPONSE_TYPE_KEY, "success"))
                                .hasCount(1)
                )));

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, output);
        output.flush();
        String metricsStr = output.toString(StandardCharsets.UTF_8);
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        // The *_ops_failed_total counters are registered on the default Prometheus
        // registry (a JVM-wide static), so labels accumulated by other tests in the
        // same JVM persist here. Only assert that no failed metric exists for THIS
        // test's namespace.
        Collection<Metric> delMetrics = metrics.get("pulsar_schema_del_ops_failed_total");
        assertThat(delMetrics).noneMatch(metric -> namespace.equals(metric.tags.get("namespace")));
        Collection<Metric> getMetrics = metrics.get("pulsar_schema_get_ops_failed_total");
        assertThat(getMetrics).noneMatch(metric -> namespace.equals(metric.tags.get("namespace")));
        Collection<Metric> putMetrics = metrics.get("pulsar_schema_put_ops_failed_total");
        assertThat(putMetrics).noneMatch(metric -> namespace.equals(metric.tags.get("namespace")));

        Collection<Metric> deleteLatency = metrics.get("pulsar_schema_del_ops_latency_count");
        assertThat(deleteLatency).anySatisfy(metric -> {
            Assert.assertEquals(metric.tags.get("namespace"), namespace);
            Assert.assertTrue(metric.value > 0);
        });

        Collection<Metric> getLatency = metrics.get("pulsar_schema_get_ops_latency_count");
        assertThat(getLatency).anySatisfy(metric -> {
            Assert.assertEquals(metric.tags.get("namespace"), namespace);
            Assert.assertTrue(metric.value > 0);
        });

        Collection<Metric> putLatency = metrics.get("pulsar_schema_put_ops_latency_count");
        assertThat(putLatency).anySatisfy(metric -> {
            Assert.assertEquals(metric.tags.get("namespace"), namespace);
            Assert.assertTrue(metric.value > 0);
        });
    }

    @Test
    public void writeReadBackDeleteSchemaEntry() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));

        SchemaData latest = getLatestSchema(schemaId1, version(0));
        assertEquals(schemaData1, latest);

        deleteSchema(schemaId1, version(1));

        assertNull(schemaRegistryService.getSchema(schemaId1).get());
    }

    @DataProvider
    public Object[][] schemaWriteFailureCases() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "schemaWriteFailureCases")
    public void testSchemaWriteFailureDeletesOrphanLedger(boolean existingSchema) throws Exception {
        String schemaId = "public/default/" + UUID.randomUUID();
        PulsarMockBookKeeper bookKeeper = pulsarTestContext.getMockBookKeeper();
        if (existingSchema) {
            putSchema(schemaId, schemaData1, version(0));
        }
        String path = "/schemas/" + schemaId;
        byte[] locatorBefore = pulsar.getLocalMetadataStore().get(path).get(10, TimeUnit.SECONDS)
                .map(result -> result.getValue()).orElse(null);

        bookKeeper.addEntryFailAfter(0, BKException.Code.WriteException);
        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schemaData2, SchemaCompatibilityStrategy.FULL);

        assertThatThrownBy(() -> put.get(10, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(SchemaException.class)
                .rootCause().hasMessageContaining("operation=Failed to add entry");
        byte[] locatorAfter = pulsar.getLocalMetadataStore().get(path).get(10, TimeUnit.SECONDS)
                .map(result -> result.getValue()).orElse(null);
        assertThat(locatorAfter).isEqualTo(locatorBefore);
        assertThat(schemaLedgers(bookKeeper, schemaId))
                .as("A failed schema write must not leave an unreferenced ledger")
                .hasSize(existingSchema ? 1 : 0);

        putSchema(schemaId, schemaData2, version(existingSchema ? 1 : 0));
        assertThat(schemaLedgers(bookKeeper, schemaId)).hasSize(existingSchema ? 2 : 1);
    }

    @DataProvider
    public Object[][] schemaCleanupFailureCases() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(dataProvider = "schemaCleanupFailureCases")
    public void testSchemaWriteFailurePreservesExceptionDuringCleanup(boolean closeSucceeds, boolean deleteSucceeds)
            throws Exception {
        String schemaId = "public/default/" + UUID.randomUUID();
        PulsarMockBookKeeper bookKeeper = pulsarTestContext.getMockBookKeeper();
        bookKeeper.addEntryFailAfter(0, BKException.Code.WriteException);
        // Creation is the first operation; the add failure has its own queue.
        CompletableFuture<Void> close = bookKeeper.promiseAfter(1);
        CompletableFuture<Void> deletion = bookKeeper.promiseAfter(2);
        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schemaData1, SchemaCompatibilityStrategy.FULL);
        try {
            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(schemaLedgers(bookKeeper, schemaId)).hasSize(1);
                assertThat(schemaLedgers(bookKeeper, schemaId).get(0).getAsyncCloseCount()).hasValue(1);
            });
            PulsarMockLedgerHandle ledger = schemaLedgers(bookKeeper, schemaId).get(0);
            assertThat(put).isNotDone();
            assertThat(pulsar.getLocalMetadataStore().exists("/schemas/" + schemaId).get(10, TimeUnit.SECONDS))
                    .isFalse();

            if (closeSucceeds) {
                close.complete(null);
            } else {
                close.completeExceptionally(BKException.create(BKException.Code.NoSuchLedgerExistsException));
            }
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> deletion.getNumberOfDependents() > 0);
            assertThat(put).isNotDone();
            if (deleteSucceeds) {
                deletion.complete(null);
            } else {
                deletion.completeExceptionally(BKException.create(BKException.Code.UnexpectedConditionException));
            }
            assertThatThrownBy(() -> put.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(SchemaException.class)
                    .rootCause().hasMessage(BookkeeperSchemaStorage.bkException("Failed to add entry",
                            BKException.Code.WriteException, ledger.getId(), -1, false).getMessage());
            assertThat(ledger.getAsyncCloseCount()).hasValue(1);
            assertThat(schemaLedgers(bookKeeper, schemaId)).hasSize(deleteSucceeds ? 0 : 1);
            assertThat(pulsar.getLocalMetadataStore().exists("/schemas/" + schemaId).get(10, TimeUnit.SECONDS))
                    .isFalse();
        } finally {
            close.complete(null);
            deletion.complete(null);
        }
    }

    @DataProvider
    public Object[][] schemaDeleteResults() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "schemaDeleteResults")
    public void testSchemaCloseFailurePreservesExceptionDuringCleanup(boolean deleteSucceeds) throws Exception {
        String schemaId = "public/default/" + UUID.randomUUID();
        PulsarMockBookKeeper bookKeeper = pulsarTestContext.getMockBookKeeper();
        // Creation and the successful add precede close.
        CompletableFuture<Void> close = bookKeeper.promiseAfter(2);
        CompletableFuture<Void> deletion = bookKeeper.promiseAfter(3);
        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schemaData1, SchemaCompatibilityStrategy.FULL);
        try {
            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(schemaLedgers(bookKeeper, schemaId)).hasSize(1);
                assertThat(schemaLedgers(bookKeeper, schemaId).get(0).getAsyncCloseCount()).hasValue(1);
            });
            PulsarMockLedgerHandle ledger = schemaLedgers(bookKeeper, schemaId).get(0);
            assertThat(ledger.getLastAddConfirmed()).isZero();
            assertThat(put).isNotDone();
            assertThat(pulsar.getLocalMetadataStore().exists("/schemas/" + schemaId).get(10, TimeUnit.SECONDS))
                    .isFalse();
            close.completeExceptionally(BKException.create(BKException.Code.WriteException));
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> deletion.getNumberOfDependents() > 0);
            assertThat(put).isNotDone();
            if (deleteSucceeds) {
                deletion.complete(null);
            } else {
                deletion.completeExceptionally(BKException.create(BKException.Code.UnexpectedConditionException));
            }
            assertThatThrownBy(() -> put.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BKException.BKWriteException.class);
            assertThat(ledger.getAsyncCloseCount()).hasValue(1);
            assertThat(schemaLedgers(bookKeeper, schemaId)).hasSize(deleteSucceeds ? 0 : 1);
            assertThat(pulsar.getLocalMetadataStore().exists("/schemas/" + schemaId).get(10, TimeUnit.SECONDS))
                    .isFalse();
        } finally {
            close.complete(null);
            deletion.complete(null);
        }
    }

    @DataProvider
    public Object[][] lostLocatorReplyCases() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "lostLocatorReplyCases")
    public void testSchemaHistorySurvivesLostLocatorReply(boolean existingSchema, boolean anotherWriter)
            throws Exception {
        String schemaId = "public/default/" + UUID.randomUUID();
        List<SchemaData> expectedSchemas = new ArrayList<>();
        // Create the parent nodes, so that the first locator of the tested schema is written in a single operation.
        putSchema("public/default/" + UUID.randomUUID(), schemaData1, version(0));
        if (existingSchema) {
            putSchema(schemaId, schemaData1, version(0));
            expectedSchemas.add(schemaData1);
        }
        @Cleanup
        SchemaRegistryServiceImpl otherBroker = schemaRegistryService;
        CompletableFuture<Void> locatorCommitted = new CompletableFuture<>();
        CompletableFuture<Void> connectionLoss = new CompletableFuture<>();
        @Cleanup
        ZKMetadataStore store = metadataStoreLosingLocatorReply(schemaId, locatorCommitted, connectionLoss, false);
        setupSchemaRegistry(pulsarServiceWithLocalMetadataStore(store));

        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schemaData2, SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);
        locatorCommitted.get(10, TimeUnit.SECONDS);
        expectedSchemas.add(schemaData2);
        if (anotherWriter) {
            otherBroker.putSchemaIfAbsent(schemaId, schemaData3, SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE)
                    .get(10, TimeUnit.SECONDS);
            expectedSchemas.add(schemaData3);
        }
        connectionLoss.complete(null);

        assertThat(put).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(version(existingSchema ? 1 : 0));
        assertThat(getAllSchemas(schemaId)).containsExactlyElementsOf(expectedSchemas);
        assertThat(schemaLedgers(pulsarTestContext.getMockBookKeeper(), schemaId)).hasSameSizeAs(expectedSchemas);
    }

    @Test
    public void testSchemaLedgerIsKeptWhenLocatorCannotBeReadAfterConflict() throws Exception {
        String schemaId = "public/default/" + UUID.randomUUID();
        putSchema(schemaId, schemaData1, version(0));
        schemaRegistryService.close();
        CompletableFuture<Void> locatorCommitted = new CompletableFuture<>();
        @Cleanup
        ZKMetadataStore store = metadataStoreLosingLocatorReply(schemaId, locatorCommitted,
                CompletableFuture.completedFuture(null), true);
        setupSchemaRegistry(pulsarServiceWithLocalMetadataStore(store));
        pulsarTestContext.getMockZooKeeper().failConditional(KeeperException.Code.APIERROR,
                (op, path) -> op == MockZooKeeper.Op.SYNC && path.equals("/schemas/" + schemaId));

        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schemaData2, SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);

        assertThatThrownBy(() -> put.get(10, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(KeeperException.APIErrorException.class);
        assertThat(locatorCommitted).isCompleted();
        // The locator cache is refreshed asynchronously.
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(getAllSchemas(schemaId)).containsExactly(schemaData1, schemaData2));
    }

    /**
     * Create a metadata store for which ZooKeeper commits the next write of the schema locator, but the client gets a
     * connection loss instead of the reply once {@code connectionLoss} completes.
     *
     * @param watchChanges whether the store gets change notifications. Without them, a locator that it has cached stays
     *                     stale until it is invalidated, as if the notification of the committed write was late.
     */
    private ZKMetadataStore metadataStoreLosingLocatorReply(String schemaId, CompletableFuture<Void> locatorCommitted,
                                                            CompletableFuture<Void> connectionLoss,
                                                            boolean watchChanges) throws Exception {
        String locatorPath = "/schemas/" + schemaId;
        MockZooKeeper server = pulsarTestContext.getMockZooKeeper();
        ZooKeeper client = Mockito.mock(ZooKeeper.class, AdditionalAnswers.delegatesTo(server));
        Mockito.doAnswer(invocation -> {
            Iterable<Op> ops = invocation.getArgument(0);
            MultiCallback callback = invocation.getArgument(1);
            boolean writesLocator = StreamSupport.stream(ops.spliterator(), false)
                    .anyMatch(op -> op.getPath().equals(locatorPath)
                            && (op.getType() == ZooDefs.OpCode.create || op.getType() == ZooDefs.OpCode.setData));
            server.multi(ops, (rc, path, ctx, results) -> {
                boolean committed = results != null
                        && results.stream().noneMatch(OpResult.ErrorResult.class::isInstance);
                if (writesLocator && committed && locatorCommitted.complete(null)) {
                    connectionLoss.thenRun(() -> callback.processResult(
                            KeeperException.Code.CONNECTIONLOSS.intValue(), path, ctx, null));
                } else {
                    callback.processResult(rc, path, ctx, results);
                }
            }, invocation.getArgument(2));
            return null;
        }).when(client).multi(Mockito.any(), Mockito.any(MultiCallback.class), Mockito.any());
        if (!watchChanges) {
            Mockito.doNothing().when(client)
                    .addWatch(Mockito.anyString(), Mockito.any(Watcher.class), Mockito.any(AddWatchMode.class));
        }
        return new ZKMetadataStore(client);
    }

    /**
     * Wrap the broker's {@link PulsarService} instead of stubbing it, because other threads, such as the notification
     * thread of its metadata store, use it at the same time and could consume the stubbing.
     */
    private PulsarService pulsarServiceWithLocalMetadataStore(ZKMetadataStore store) {
        PulsarService pulsarService = Mockito.mock(PulsarService.class, AdditionalAnswers.delegatesTo(pulsar));
        Mockito.doReturn(store).when(pulsarService).getLocalMetadataStore();
        return pulsarService;
    }

    private List<PulsarMockLedgerHandle> schemaLedgers(PulsarMockBookKeeper bookKeeper, String schemaId) {
        return bookKeeper.getLedgerMap().values().stream()
                .filter(ledger -> {
                    byte[] id = ledger.getLedgerMetadata().getCustomMetadata()
                            .get(LedgerMetadataUtils.METADATA_PROPERTY_SCHEMAID);
                    return id != null && schemaId.equals(new String(id, StandardCharsets.UTF_8));
                }).toList();
    }

    @Test
    public void findSchemaVersionTest() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        assertEquals(0, schemaRegistryService.findSchemaVersion(schemaId1, schemaData1).get().longValue());
    }

    @DataProvider
    public Object[][] schemaRecoveryHistories() {
        return new Object[][] {{false}, {true}};
    }

    @Test(groups = REQUIRES_BROKER, dataProvider = "schemaRecoveryHistories")
    public void testSchemaRecoveryDoesNotReuseDeletedVersions(boolean hasVersionAfterDeletion) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/schema-recovery");
        String schemaId = TopicName.get(topic).getSchemaName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.schemas().createSchema(topic, schemaData1.toSchemaInfo());
        admin.schemas().deleteSchema(topic);
        admin.schemas().createSchema(topic, schemaData2.toSchemaInfo());
        long missingLedgerId = admin.schemas().getSchemaMetadata(topic).info.getLedgerId();
        if (hasVersionAfterDeletion) {
            admin.schemas().createSchema(topic, schemaData1.toSchemaInfo());
        }

        // Keep the locator and deletion marker intact, but lose one schema data ledger.
        PulsarMockBookKeeper bookKeeper = pulsarTestContext.getMockBookKeeper();
        bookKeeper.deleteLedger(missingLedgerId);
        long expectedVersion = hasVersionAfterDeletion ? 3 : SchemaRegistryService.NO_SCHEMA_VERSION;
        assertThat(admin.schemas().getVersionBySchema(topic, schemaData1.toSchemaInfo()))
                .as("Recovery must search only versions after the last deletion marker")
                .isEqualTo(expectedVersion);
        assertThat(pulsar.getLocalMetadataStore().exists("/schemas/" + schemaId).get(10, TimeUnit.SECONDS))
                .isFalse();
        assertThat(schemaLedgers(bookKeeper, schemaId)).isEmpty();

        admin.schemas().createSchema(topic, schemaData1.toSchemaInfo());
        assertThat(admin.schemas().getSchemaInfoWithVersion(topic).getVersion()).isZero();
        assertThat(admin.schemas().getSchemaInfo(topic).getSchema()).isEqualTo(schemaData1.getData());
    }

    @Test
    public void deleteSchemaAndAddSchema() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        SchemaData latest = getLatestSchema(schemaId1, version(0));
        assertEquals(schemaData1, latest);

        deleteSchema(schemaId1, version(1));

        assertNull(schemaRegistryService.getSchema(schemaId1).get());

        putSchema(schemaId1, schemaData1, version(2));

        latest = getLatestSchema(schemaId1, version(2));
        assertEquals(schemaData1, latest);

    }

    @Test
    public void getReturnsTheLastWrittenEntry() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));

        SchemaData latest = getLatestSchema(schemaId1, version(1));
        assertEquals(schemaData2, latest);

    }

    @Test
    public void getByVersionReturnsTheCorrectEntry() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));

        SchemaData version0 = getSchema(schemaId1, version(0));
        assertEquals(schemaData1, version0);
    }

    @Test
    public void getByVersionReturnsTheCorrectEntry2() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));

        SchemaData version1 = getSchema(schemaId1, version(1));
        assertEquals(schemaData2, version1);
    }

    @Test
    public void getByVersionReturnsTheCorrectEntry3() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));

        SchemaData version1 = getSchema(schemaId1, version(0));
        assertEquals(schemaData1, version1);
    }

    @Test
    public void getAllVersionSchema() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));
        putSchema(schemaId1, schemaData3, version(2));

        List<SchemaData> allSchemas = getAllSchemas(schemaId1);
        assertEquals(schemaData1, allSchemas.get(0));
        assertEquals(schemaData2, allSchemas.get(1));
        assertEquals(schemaData3, allSchemas.get(2));
    }

    @Test
    public void addLotsOfEntriesThenDelete() throws Exception {

        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));
        putSchema(schemaId1, schemaData3, version(2));

        SchemaData version0 = getSchema(schemaId1, version(0));
        assertEquals(schemaData1, version0);

        SchemaData version1 = getSchema(schemaId1, version(1));
        assertEquals(schemaData2, version1);

        SchemaData version2 = getSchema(schemaId1, version(2));
        assertEquals(schemaData3, version2);

        deleteSchema(schemaId1, version(3));

        SchemaRegistry.SchemaAndMetadata version3 = schemaRegistryService.getSchema(schemaId1, version(3)).get();
        assertNull(version3);

    }

    @Test
    public void writeSchemasToDifferentIds() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        String schemaId2 = "id2";
        putSchema(schemaId2, schemaData3, version(0));

        SchemaData withFirstId = getLatestSchema(schemaId1, version(0));
        SchemaData withDifferentId = getLatestSchema(schemaId2, version(0));

        assertEquals(schemaData1, withFirstId);
        assertEquals(schemaData3, withDifferentId);
    }

    @Test
    public void dontReAddExistingSchemaAtRoot() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData1, version(0));
    }

    @Test
    public void trimDeletedSchemaAndGetListTest() throws Exception {
        List<SchemaAndMetadata> list = new ArrayList<>();
        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId1, schemaData1, SchemaCompatibilityStrategy.FULL);
        SchemaVersion newVersion = put.get();
        list.add(new SchemaAndMetadata(schemaId1, schemaData1, newVersion));
        put = schemaRegistryService.putSchemaIfAbsent(
                schemaId1, schemaData2, SchemaCompatibilityStrategy.FULL);
        newVersion = put.get();
        list.add(new SchemaAndMetadata(schemaId1, schemaData2, newVersion));
        List<SchemaAndMetadata> list1 = schemaRegistryService.trimDeletedSchemaAndGetList(schemaId1).get();
        assertEquals(list.size(), list1.size());
        HashFunction hashFunction = Hashing.sha256();
        for (int i = 0; i < list.size(); i++) {
            SchemaAndMetadata schemaAndMetadata1 = list.get(i);
            SchemaAndMetadata schemaAndMetadata2 = list1.get(i);
            assertEquals(hashFunction.hashBytes(schemaAndMetadata1.schema.getData()).asBytes(),
                    hashFunction.hashBytes(schemaAndMetadata2.schema.getData()).asBytes());
            assertEquals(((LongSchemaVersion) schemaAndMetadata1.version).getVersion()
                    , ((LongSchemaVersion) schemaAndMetadata2.version).getVersion());
            assertEquals(schemaAndMetadata1.id, schemaAndMetadata2.id);
        }
    }

    @Test
    public void dontReAddExistingSchemaInMiddle() throws Exception {
        putSchema(schemaId1, schemaData1, version(0));
        putSchema(schemaId1, schemaData2, version(1));
        putSchema(schemaId1, schemaData3, version(2));
        putSchema(schemaId1, schemaData2, version(1));
    }

    @Test(groups = REQUIRES_BROKER)
    public void checkIsCompatible() throws Exception {
        var schemaId = BrokerTestUtil.newUniqueName("tenant/ns/topic");
        putSchema(schemaId, schemaData1, version(0), BACKWARD_TRANSITIVE);
        putSchema(schemaId, schemaData2, version(1), BACKWARD_TRANSITIVE);

        var timeout = Duration.ofSeconds(1);
        assertThat(schemaRegistryService.isCompatible(schemaId, schemaData3, BACKWARD))
                .succeedsWithin(timeout, InstanceOfAssertFactories.BOOLEAN)
                .isTrue();
        assertThat(schemaRegistryService.isCompatible(schemaId, schemaData3, BACKWARD_TRANSITIVE))
                .failsWithin(timeout)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IncompatibleSchemaException.class);
        assertThatThrownBy(() -> putSchema(schemaId, schemaData3, version(2), BACKWARD_TRANSITIVE))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IncompatibleSchemaException.class);

        assertThat(pulsarTestContext.getOpenTelemetryMetricReader().collectAllMetrics())
                .anySatisfy(metric -> assertThat(metric)
                        .hasName(SchemaRegistryStats.COMPATIBLE_COUNTER_METRIC_NAME)
                        .hasLongSumSatisfying(
                                sum -> sum.hasPointsSatisfying(
                                    point -> point
                                            .hasAttributes(Attributes.of(
                                                    OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                                    SchemaRegistryStats.COMPATIBILITY_CHECK_RESPONSE_KEY,
                                                    "compatible"))
                                            .hasValue(2),
                                    point -> point
                                            .hasAttributes(Attributes.of(
                                                    OpenTelemetryAttributes.PULSAR_NAMESPACE, "tenant/ns",
                                                    SchemaRegistryStats.COMPATIBILITY_CHECK_RESPONSE_KEY,
                                                    "incompatible"))
                                            .hasValue(2))));
    }

    @Test
    public void testAdvancedNativeHistoryAndReuse() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-topic");
        SchemaData v1 = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
        SchemaData v2 = nativeSchema(null, 0, null, false);
        SchemaData v3 = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_STRING, false);
        putSchema(id, v1, version(0), BACKWARD_TRANSITIVE);
        putSchema(id, v2, version(1), BACKWARD_TRANSITIVE);
        putSchema(id, v2, version(1), BACKWARD_TRANSITIVE);
        putSchema(id, v3, version(2), BACKWARD);

        assertThat(schemaRegistryService.isCompatible(id, v3, BACKWARD)).succeedsWithin(Duration.ofSeconds(2),
                InstanceOfAssertFactories.BOOLEAN).isTrue();
        assertThat(schemaRegistryService.isCompatible(id, v3, BACKWARD_TRANSITIVE))
                .failsWithin(Duration.ofSeconds(2))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IncompatibleSchemaException.class);
    }

    @Test
    public void testAdvancedNativeConsumerStrategyMapping() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-consumer");
        SchemaData required = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, true);
        SchemaData optional = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
        putSchema(id, required, version(0));
        for (SchemaCompatibilityStrategy strategy : List.of(SchemaCompatibilityStrategy.BACKWARD,
                SchemaCompatibilityStrategy.FORWARD, SchemaCompatibilityStrategy.FULL,
                SchemaCompatibilityStrategy.BACKWARD_TRANSITIVE,
                SchemaCompatibilityStrategy.FORWARD_TRANSITIVE)) {
            schemaRegistryService.checkConsumerCompatibility(id, optional, strategy).get();
        }
        assertThat(schemaRegistryService.checkConsumerCompatibility(id, optional,
                SchemaCompatibilityStrategy.FULL_TRANSITIVE))
                .failsWithin(Duration.ofSeconds(2))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IncompatibleSchemaException.class);
        schemaRegistryService.checkConsumerCompatibility(id, optional,
                SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE).get();
    }

    @Test
    public void testAdvancedNativeConsumerLatestOnlyAndMissingSchema() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-consumer-latest");
        SchemaData v1 = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
        SchemaData v2 = nativeSchema(null, 0, null, false);
        SchemaData consumer = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_STRING, false);
        putSchema(id, v1, version(0), BACKWARD);
        putSchema(id, v2, version(1), BACKWARD);
        schemaRegistryService.checkConsumerCompatibility(id, consumer,
                SchemaCompatibilityStrategy.FORWARD_TRANSITIVE).get();
        assertThat(schemaRegistryService.checkConsumerCompatibility(id, consumer,
                SchemaCompatibilityStrategy.BACKWARD_TRANSITIVE))
                .failsWithin(Duration.ofSeconds(2))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IncompatibleSchemaException.class);

        String absent = BrokerTestUtil.newUniqueName("tenant/ns/native-missing");
        schemaRegistryService.checkConsumerCompatibility(absent, consumer,
                SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE).get();
        assertThat(schemaRegistryService.checkConsumerCompatibility(absent, consumer,
                SchemaCompatibilityStrategy.BACKWARD))
                .failsWithin(Duration.ofSeconds(2))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(NotExistSchemaException.class);
    }

    @Test
    public void testAdvancedNativeUnsupportedHistoryEqualityShortcuts() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-legacy-enum");
        SchemaData unsupported = SchemaData.builder().type(SchemaType.PROTOBUF_NATIVE)
                .data(ProtobufNativeSchemaUtils.serialize(NativeLegacyEnum.Order.getDescriptor()))
                .user(userId).timestamp(MockClock.millis()).build();
        putSchema(id, unsupported, version(0), BACKWARD);
        putSchema(id, unsupported, version(0), BACKWARD);
        schemaRegistryService.checkConsumerCompatibility(id, unsupported, SchemaCompatibilityStrategy.BACKWARD).get();
        schemaRegistryService.checkConsumerCompatibility(id, unsupported,
                SchemaCompatibilityStrategy.BACKWARD_TRANSITIVE).get();
        schemaRegistryService.checkConsumerCompatibility(id, unsupported,
                SchemaCompatibilityStrategy.FULL_TRANSITIVE).get();
    }

    @Test
    public void testAdvancedNativeIdenticalConsumerStillChecksOtherVersions() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-reconnect");
        SchemaData first = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
        SchemaData changed = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_STRING, false);
        putSchema(id, first, version(0), BACKWARD);
        putSchema(id, changed, version(1), SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);
        schemaRegistryService.checkConsumerCompatibility(id, changed, BACKWARD).get();
        for (SchemaCompatibilityStrategy strategy : List.of(BACKWARD_TRANSITIVE,
                SchemaCompatibilityStrategy.FULL_TRANSITIVE)) {
            assertThatThrownBy(() -> schemaRegistryService.checkConsumerCompatibility(id, changed, strategy).get())
                    .hasCauseInstanceOf(IncompatibleSchemaException.class)
                    .hasStackTraceContaining("existingSchemaVersion=0")
                    .hasStackTraceContaining("TYPE_CHANGED");
        }
        assertThatThrownBy(() -> schemaRegistryService.checkConsumerCompatibility(id, first, BACKWARD).get())
                .hasCauseInstanceOf(IncompatibleSchemaException.class)
                .hasStackTraceContaining("existingSchemaVersion=1");
    }

    @DataProvider
    public Object[][] nativeKeyValueEncodings() {
        return new Object[][]{{KeyValueEncodingType.INLINE}, {KeyValueEncodingType.SEPARATED}};
    }

    @Test(dataProvider = "nativeKeyValueEncodings")
    public void testAdvancedNativeKeyValueFailureIdentifiesStoredVersion(KeyValueEncodingType encoding)
            throws Exception {
        for (boolean nativeKey : List.of(true, false)) {
            String id = BrokerTestUtil.newUniqueName("tenant/ns/native-kv-history");
            SchemaData first = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
            SchemaData empty = nativeSchema(null, 0, null, false);
            SchemaData changed = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_STRING, false);
            first = withNativeComponent(first, nativeKey, encoding);
            empty = withNativeComponent(empty, nativeKey, encoding);
            SchemaData proposed = withNativeComponent(changed, nativeKey, encoding);
            putSchema(id, first, version(0), BACKWARD);
            putSchema(id, empty, version(1), BACKWARD);
            assertThatThrownBy(() -> schemaRegistryService.checkConsumerCompatibility(id, proposed,
                    BACKWARD_TRANSITIVE).get())
                    .hasCauseInstanceOf(IncompatibleSchemaException.class)
                    .hasStackTraceContaining("existingSchemaVersion=0")
                    .hasStackTraceContaining("TYPE_CHANGED");
        }
    }

    private static SchemaData withNativeComponent(SchemaData nativeSchema, boolean key, KeyValueEncodingType encoding) {
        SchemaInfo schema = KeyValueSchemaInfo.encodeKeyValueSchemaInfo("native-kv",
                (key ? nativeSchema : schemaData1).toSchemaInfo(),
                (key ? schemaData1 : nativeSchema).toSchemaInfo(), encoding);
        return SchemaData.builder().type(schema.getType()).data(schema.getSchema()).props(schema.getProperties())
                .user(userId).timestamp(MockClock.millis()).build();
    }

    @Test(groups = REQUIRES_BROKER)
    public void testAdvancedNativeDiagnosticsReachProducerAndConsumer() throws Exception {
        Set<String> originalCheckers = conf.getSchemaRegistryCompatibilityCheckers();
        Set<String> advancedCheckers = new HashSet<>(originalCheckers);
        advancedCheckers.remove(ProtobufNativeSchemaCompatibilityCheck.class.getName());
        advancedCheckers.add(ProtobufNativeSchemaAdvancedCompatibilityCheck.class.getName());
        conf.setSchemaRegistryCompatibilityCheckers(advancedCheckers);
        try {
            restartBroker();
            admin.namespaces().setSchemaCompatibilityStrategy("public/default", BACKWARD);
            String topic = BrokerTestUtil.newUniqueName("persistent://public/default/native-diagnostics");
            GenericProtobufNativeSchema original = new GenericProtobufNativeSchema(
                    nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false).toSchemaInfo());
            GenericProtobufNativeSchema changed = new GenericProtobufNativeSchema(
                    nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_STRING, false).toSchemaInfo());

            try (Producer<GenericRecord> producer = pulsarClient.newProducer(original).topic(topic).create();
                 Consumer<GenericRecord> consumer = pulsarClient.newConsumer(original).topic(topic)
                         .subscriptionName("valid").subscribe()) {
                producer.send(original.newRecordBuilder().set("id", 42).build());
                Message<GenericRecord> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getValue().getField("id")).isEqualTo(42);

                assertThatThrownBy(() -> {
                    try (Producer<GenericRecord> ignored = pulsarClient.newProducer(changed).topic(topic).create()) {
                        fail("The advanced checker must reject the changed producer schema");
                    }
                }).isInstanceOf(PulsarClientException.IncompatibleSchemaException.class)
                        .hasMessageContaining("TYPE_CHANGED")
                        .hasMessageContaining("strategy=BACKWARD")
                        .hasMessageContaining("direction=BACKWARD")
                        .hasMessageContaining("existingSchemaVersion=0")
                        .hasMessageContaining("path=example.Order.id")
                        .hasMessageContaining("writer=INT32, reader=STRING");

                assertThatThrownBy(() -> {
                    try (Consumer<GenericRecord> ignored = pulsarClient.newConsumer(changed).topic(topic)
                            .subscriptionName("invalid").subscribe()) {
                        fail("The advanced checker must reject the changed consumer schema");
                    }
                }).isInstanceOf(PulsarClientException.IncompatibleSchemaException.class)
                        .hasMessageContaining("TYPE_CHANGED")
                        .hasMessageContaining("strategy=BACKWARD")
                        .hasMessageContaining("direction=BACKWARD")
                        .hasMessageContaining("existingSchemaVersion=0")
                        .hasMessageContaining("path=example.Order.id")
                        .hasMessageContaining("writer=INT32, reader=STRING");
            }
        } finally {
            conf.setSchemaRegistryCompatibilityCheckers(originalCheckers);
        }
    }

    @Test(groups = REQUIRES_BROKER)
    public void testDefaultNativeCheckerAcceptsReusedLegacyRootName() throws Exception {
        String id = BrokerTestUtil.newUniqueName("tenant/ns/native-legacy-root");
        SchemaData canonical = nativeSchema("id", 1, FieldDescriptorProto.Type.TYPE_INT32, false);
        ProtobufNativeSchemaData envelope = ObjectMapperFactory.getMapper().reader()
                .forType(ProtobufNativeSchemaData.class).readValue(canonical.getData());
        envelope.setRootMessageTypeName("Order");
        SchemaData legacy = SchemaData.builder().type(SchemaType.PROTOBUF_NATIVE)
                .data(ObjectMapperFactory.getMapperWithIncludeAlways().writer().writeValueAsBytes(envelope))
                .user(userId).timestamp(MockClock.millis()).build();
        SchemaRegistryService registry = pulsar.getSchemaRegistryService();
        SchemaVersion stored = registry.putSchemaIfAbsent(id, legacy, BACKWARD).get();
        assertThat(registry.putSchemaIfAbsent(id, legacy, BACKWARD).get()).isEqualTo(stored);
        registry.checkConsumerCompatibility(id, canonical, BACKWARD).get();
    }

    private static SchemaData nativeSchema(String fieldName, int number, FieldDescriptorProto.Type type,
                                           boolean required) throws Exception {
        DescriptorProto.Builder message = DescriptorProto.newBuilder().setName("Order");
        if (fieldName != null) {
            message.addField(FieldDescriptorProto.newBuilder().setName(fieldName).setNumber(number).setType(type)
                    .setLabel(required ? FieldDescriptorProto.Label.LABEL_REQUIRED
                            : FieldDescriptorProto.Label.LABEL_OPTIONAL));
        }
        FileDescriptorProto file = FileDescriptorProto.newBuilder().setName("native-order.proto")
                .setPackage("example").setSyntax("proto2").addMessageType(message).build();
        return SchemaData.builder().type(SchemaType.PROTOBUF_NATIVE)
                .data(ProtobufNativeSchemaUtils.serialize(FileDescriptor.buildFrom(file, new FileDescriptor[0])
                        .findMessageTypeByName("Order"))).user(userId).timestamp(MockClock.millis()).build();
    }

    @Test(groups = REQUIRES_BROKER)
    public void testSchemaStorageFailed() throws Exception {
        conf.setSchemaRegistryStorageClassName("Unknown class name");
        try {
            restartBroker();
            fail("An exception should have been thrown");
        } catch (Exception rte) {
            Throwable e = rte.getCause();
            Assert.assertEquals(e.getClass(), PulsarServerException.class);
            Assert.assertTrue(e.getMessage().contains("User class must be in class path"));
        }
    }

    @Test(groups = REQUIRES_BROKER)
    public void testBrokerRejectsBothNativeCheckersAtStartup() throws Exception {
        conf.setSchemaRegistryCompatibilityCheckers(Set.of(
                ProtobufNativeSchemaCompatibilityCheck.class.getName(),
                ProtobufNativeSchemaAdvancedCompatibilityCheck.class.getName()));
        assertThatThrownBy(this::restartBroker)
                .hasRootCauseMessage("Configure only one PROTOBUF_NATIVE compatibility checker");
    }

    @Test(groups = REQUIRES_BROKER)
    public void testBrokerRejectsMisspelledCheckerAtStartup() throws Exception {
        conf.setSchemaRegistryCompatibilityCheckers(Set.of(
                ProtobufNativeSchemaAdvancedCompatibilityCheck.class.getName() + "Typo"));
        assertThatThrownBy(this::restartBroker)
                .hasStackTraceContaining("Unable to initialize configured schema compatibility checkers");
    }

    private void putSchema(String schemaId, SchemaData schema, SchemaVersion expectedVersion) throws Exception {
        putSchema(schemaId, schema, expectedVersion, SchemaCompatibilityStrategy.FULL);
    }

    private void putSchema(String schemaId, SchemaData schema, SchemaVersion expectedVersion,
                           SchemaCompatibilityStrategy strategy) throws ExecutionException, InterruptedException {
        CompletableFuture<SchemaVersion> put = schemaRegistryService.putSchemaIfAbsent(
                schemaId, schema, strategy);
        SchemaVersion newVersion = put.get();
        assertEquals(expectedVersion, newVersion);
    }

    private SchemaData getLatestSchema(String schemaId, SchemaVersion expectedVersion) throws Exception {
        SchemaRegistry.SchemaAndMetadata schemaAndVersion = schemaRegistryService.getSchema(schemaId).get();
        assertEquals(expectedVersion, schemaAndVersion.version);
        assertEquals(schemaId, schemaAndVersion.id);
        return schemaAndVersion.schema;
    }

    private SchemaData getSchema(String schemaId, SchemaVersion version) throws Exception {
        SchemaRegistry.SchemaAndMetadata schemaAndVersion = schemaRegistryService.getSchema(schemaId, version).get();
        assertEquals(version, schemaAndVersion.version);
        assertEquals(schemaId, schemaAndVersion.id);
        return schemaAndVersion.schema;
    }

    private List<SchemaData> getAllSchemas(String schemaId) throws Exception {
        List<SchemaData> result = new ArrayList<>();
        for (CompletableFuture<SchemaRegistry.SchemaAndMetadata> schema :
                schemaRegistryService.getAllSchemas(schemaId).get()) {
            result.add(schema.get().schema);
        }
        return result;
    }

    private void deleteSchema(String schemaId, SchemaVersion expectedVersion) throws Exception {
        SchemaVersion version = schemaRegistryService.deleteSchema(schemaId, userId, false).get();
        assertEquals(expectedVersion, version);
    }

    private static SchemaData getSchemaData(String schemaJson) {
        return SchemaData.builder()
                .data(schemaJson.getBytes())
                .type(SchemaType.AVRO)
                .user(userId)
                .timestamp(MockClock.millis())
                .build();
    }

    private SchemaVersion version(long version) {
        return new LongSchemaVersion(version);
    }

    @Test(groups = REQUIRES_BROKER)
    public void testKeyValueSchema() throws Exception {
        final String topicName = "persistent://public/default/testKeyValueSchema";
        admin.topics().createNonPartitionedTopic(BrokerTestUtil.newUniqueName(topicName));

        final SchemaInfo schemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo(
                "keyValue",
                SchemaInfo.builder().type(SchemaType.STRING).schema(new byte[0])
                        .build(),
                SchemaInfo.builder().type(SchemaType.BOOLEAN).schema(new byte[0])
                        .build(), KeyValueEncodingType.SEPARATED);
        Assert.assertTrue(admin.schemas().testCompatibility(topicName, schemaInfo).isCompatibility());
        admin.schemas().createSchema(topicName, schemaInfo);

        final IsCompatibilityResponse isCompatibilityResponse = admin.schemas()
                .testCompatibility(topicName, schemaInfo);
        Assert.assertTrue(isCompatibilityResponse.isCompatibility());

        final SchemaInfoWithVersion schemaInfoWithVersion = admin.schemas().getSchemaInfoWithVersion(topicName);
        Assert.assertEquals(schemaInfoWithVersion.getVersion(), 0);

        final Long version1 = admin.schemas().getVersionBySchema(topicName, schemaInfo);
        Assert.assertEquals(version1, 0);

        final Long version2 = admin.schemas().getVersionBySchema(topicName, schemaInfoWithVersion.getSchemaInfo());
        Assert.assertEquals(version2, 0);

    }

    @DataProvider
    public static Object[][] invalidKeyValueSubSchemaProperties() {
        return new Object[][] {
                { "key.schema.type", "FOO" },
                { "value.schema.type", "FOO" },
                { "key.schema.properties", "not-json{" },
                { "value.schema.properties", "[\"not\", \"an\", \"object\"]" },
        };
    }

    @Test(dataProvider = "invalidKeyValueSubSchemaProperties")
    public void testCheckConsumerCompatibilityWithInvalidKeyValueSubSchemaProperties(String property, String value)
            throws Exception {
        String schemaId = BrokerTestUtil.newUniqueName("tenant/ns/topic");
        putSchema(schemaId, keyValueSchemaData("stored", Map.of()), version(0));

        // different schema bytes, so the compatibility check has to decode the sub-schemas
        schemaRegistryService.checkConsumerCompatibility(schemaId, keyValueSchemaData("consumer", Map.of()), BACKWARD)
                .get();
        SchemaData invalid = keyValueSchemaData("consumer", Map.of(property, value));
        assertThatThrownBy(() -> schemaRegistryService.checkConsumerCompatibility(schemaId, invalid, BACKWARD).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IncompatibleSchemaException.class);
    }

    private static SchemaData keyValueSchemaData(String name, Map<String, String> overriddenProperties) {
        SchemaInfo keyValueSchemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo("keyValue",
                SchemaInfo.builder().name(name + "-key").type(SchemaType.STRING)
                        .schema(name.getBytes(StandardCharsets.UTF_8)).build(),
                SchemaInfo.builder().name(name + "-value").type(SchemaType.STRING)
                        .schema(name.getBytes(StandardCharsets.UTF_8)).build(),
                KeyValueEncodingType.SEPARATED);
        Map<String, String> properties = new HashMap<>(keyValueSchemaInfo.getProperties());
        properties.putAll(overriddenProperties);
        return SchemaData.builder()
                .type(SchemaType.KEY_VALUE)
                .data(keyValueSchemaInfo.getSchema())
                .props(properties)
                .user(userId)
                .timestamp(MockClock.millis())
                .build();
    }
}
