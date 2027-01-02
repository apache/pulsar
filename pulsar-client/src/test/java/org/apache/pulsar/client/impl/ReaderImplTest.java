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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.AssertJUnit.assertFalse;
import static org.testng.AssertJUnit.assertTrue;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.KeySharedPolicy.KeySharedPolicySticky;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.ReaderInterceptor;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ReaderImplTest {
    private PulsarClientImpl client;
    private ExecutorProvider executorProvider;
    private ExecutorService internalExecutor;

    @BeforeMethod
    void setupReader() {
        executorProvider = new ExecutorProvider(1, "ReaderImplTest");
        internalExecutor = Executors.newSingleThreadScheduledExecutor();
        client = ClientTestFixtures.createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
    }

    @AfterMethod
    public void clean() throws Exception {
        if (client != null) {
            client.close();
            client = null;
        }
        if (executorProvider != null) {
            executorProvider.shutdownNow();
            executorProvider = null;
        }
        if (internalExecutor != null) {
            internalExecutor.shutdownNow();
            internalExecutor = null;
        }
    }

    @Test
    void shouldSupportCancellingReadNextAsync() {
        ReaderConfigurationData<byte[]> readerConfiguration = new ReaderConfigurationData<>();
        readerConfiguration.setTopicName("topicName");
        CompletableFuture<Consumer<byte[]>> consumerFuture = new CompletableFuture<>();
        ReaderImpl<byte[]> reader = new ReaderImpl<>(
                client,
                readerConfiguration,
                ClientTestFixtures.createMockedExecutorProvider(),
                consumerFuture,
                Schema.BYTES);

        // given
        CompletableFuture<Message<byte[]>> future = reader.readNextAsync();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(reader.getConsumer().hasNextPendingReceive());
        });

        // when
        future.cancel(false);

        // then
        assertFalse(reader.getConsumer().hasNextPendingReceive());
    }

    @Test
    public void testReaderKeyHashRangesAreIndependentOfInputArray() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        Range[] ranges = {Range.of(0, 9), Range.of(20, 29)};
        builder.keyHashRange(ranges);

        ranges[0] = Range.of(10, 19);

        assertThat(builder.getConf().getKeyHashRanges()).containsExactly(Range.of(0, 9), Range.of(20, 29));
    }

    @Test
    public void testReaderKeyHashRangeUpperBound() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.keyHashRange(Range.of(0, 65535));
        assertThatIllegalArgumentException().isThrownBy(() -> builder.keyHashRange(Range.of(0, 65536)));
        assertThatIllegalArgumentException().isThrownBy(() -> builder.keyHashRange(Range.of(65536, 65536)));
    }

    @DataProvider
    public static Object[][] invalidKeyHashRangeConfigs() {
        return new Object[][] {
                {List.of(Map.of("start", -5, "end", 10))},
                {List.of(Map.of("start", 0, "end", 65536))},
                {List.of(Map.of("start", 65536, "end", 65536))},
                {List.of(Map.of("start", 70000, "end", 80000))},
                {List.of(Map.of("start", 0, "end", 10), Map.of("start", 5, "end", 20))},
                {List.of()}
        };
    }

    @Test(dataProvider = "invalidKeyHashRangeConfigs")
    public void testReaderRejectsInvalidKeyHashRangesFromLoadConf(List<?> ranges) {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageId(MessageId.earliest);
        builder.loadConf(Map.of("keyHashRanges", ranges));
        ReaderConfigurationData<byte[]> readerConfiguration = builder.getConf();

        assertThatIllegalArgumentException().isThrownBy(() -> new ReaderImpl<>(client, readerConfiguration,
                ClientTestFixtures.createMockedExecutorProvider(), new CompletableFuture<>(), Schema.BYTES));
        assertThatIllegalArgumentException().isThrownBy(() -> new MultiTopicsReaderImpl<>(client, readerConfiguration,
                ClientTestFixtures.createMockedExecutorProvider(), new CompletableFuture<>(), Schema.BYTES));
    }

    @Test
    public void testReaderAcceptsValidKeyHashRangesFromLoadConf() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageId(MessageId.earliest);
        builder.loadConf(Map.of("keyHashRanges", List.of(
                Map.of("start", 0, "end", 10),
                Map.of("start", 11, "end", 65535))));
        List<Range> expectedRanges = List.of(Range.of(0, 10), Range.of(11, 65535));

        ReaderImpl<byte[]> reader = new ReaderImpl<>(client, builder.getConf(),
                ClientTestFixtures.createMockedExecutorProvider(), new CompletableFuture<>(), Schema.BYTES);
        assertEquals(((KeySharedPolicySticky) reader.getConsumer().conf.getKeySharedPolicy()).getRanges(),
                expectedRanges);

        MultiTopicsReaderImpl<byte[]> multiTopicsReader = new MultiTopicsReaderImpl<>(client, builder.getConf(),
                ClientTestFixtures.createMockedExecutorProvider(), new CompletableFuture<>(), Schema.BYTES);
        assertEquals(((KeySharedPolicySticky) multiTopicsReader.getMultiTopicsConsumer().conf.getKeySharedPolicy())
                .getRanges(), expectedRanges);
    }

    @Test
    public void testReaderBuilderWhenMessageCryptoSet() throws PulsarClientException {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName");
        builder.startMessageFromRollbackDuration(1, TimeUnit.SECONDS);
        builder.messageCrypto(new MessageCryptoBc("ctx1", true));
        assertNotNull(builder.create());
        assertNotNull(builder.getConf().getMessageCrypto());
    }

    @DataProvider
    public static Object[][] positiveRollbackDurations() {
        return new Object[][] {
                {1, TimeUnit.NANOSECONDS, 1L},
                {500, TimeUnit.MILLISECONDS, 1L},
                {1500, TimeUnit.MILLISECONDS, 1L},
                {2, TimeUnit.HOURS, 7200L}
        };
    }

    @Test(dataProvider = "positiveRollbackDurations")
    public void testPositiveRollbackDurationIsUsedAsStartPosition(long duration, TimeUnit unit, long expectedSeconds)
            throws PulsarClientException {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageFromRollbackDuration(duration, unit);
        assertNotNull(builder.create());
        assertEquals(builder.getConf().getStartMessageFromRollbackDurationInSec(), expectedSeconds);
    }

    @Test
    public void testCreatingAReaderLeavesTheBuilderUnchanged() throws PulsarClientException {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageFromRollbackDuration(1, TimeUnit.HOURS);
        ReaderConfigurationData<byte[]> before = builder.getConf().clone();
        assertNotNull(builder.create());
        assertEquals(builder.getConf(), before);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReaderInterceptorsAreIndependentOfInputArray() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        ReaderInterceptor<byte[]> first = mock(ReaderInterceptor.class);
        ReaderInterceptor<byte[]> second = mock(ReaderInterceptor.class);
        ReaderInterceptor<byte[]>[] interceptors = new ReaderInterceptor[] {first, second};
        builder.intercept(interceptors);

        interceptors[0] = second;

        assertThat(builder.getConf().getReaderInterceptorList()).containsExactly(first, second);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReaderKeepsItsRangesAndInterceptors() {
        PulsarClientImpl recordingClient = mock(PulsarClientImpl.class);
        ArgumentCaptor<ReaderConfigurationData<byte[]>> created =
                ArgumentCaptor.forClass(ReaderConfigurationData.class);
        when(recordingClient.createReaderAsync(created.capture(), any())).thenReturn(new CompletableFuture<>());
        Range[] ranges = {Range.of(0, 99)};
        ReaderInterceptor<byte[]> interceptor = mock(ReaderInterceptor.class);
        ReaderInterceptor<byte[]>[] interceptors = new ReaderInterceptor[] {interceptor};
        new ReaderBuilderImpl<>(recordingClient, Schema.BYTES).topic("topic").startMessageId(MessageId.earliest)
                .keyHashRange(ranges).intercept(interceptors).createAsync();

        ranges[0] = Range.of(100, 199);
        interceptors[0] = mock(ReaderInterceptor.class);

        assertThat(created.getValue().getKeyHashRanges()).containsExactly(Range.of(0, 99));
        assertThat(created.getValue().getReaderInterceptorList()).containsExactly(interceptor);
    }

    @Test
    public void testSubSecondRollbackDurationConflictsWithStartMessageId() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageId(MessageId.latest)
                .startMessageFromRollbackDuration(500, TimeUnit.MILLISECONDS);
        assertThatThrownBy(builder::create).hasMessageContaining("cannot be specified at the same time");
    }

    @Test
    public void testZeroRollbackDurationIsNotAStartPosition() {
        ReaderBuilderImpl<byte[]> builder = new ReaderBuilderImpl<>(client, Schema.BYTES);
        builder.topic("testTopicName").startMessageFromRollbackDuration(0, TimeUnit.MILLISECONDS);
        assertThatThrownBy(builder::create).hasMessageContaining("must be specified");
    }

    @Test
    public void testReaderPropertiesReachConsumerConfiguration() {
        ReaderConfigurationData<byte[]> readerConfiguration = new ReaderConfigurationData<>();
        readerConfiguration.setTopicName("topicName");
        readerConfiguration.getProperties().put("key1", "value1");
        readerConfiguration.getProperties().put("key2", "value2");
        ReaderImpl<byte[]> reader = new ReaderImpl<>(
                client,
                readerConfiguration,
                ClientTestFixtures.createMockedExecutorProvider(),
                new CompletableFuture<>(),
                Schema.BYTES);

        assertEquals(reader.getConsumer().conf.getProperties(), Map.of("key1", "value1", "key2", "value2"));
    }

    @Test
    public void testMultiTopicsReaderPropertiesReachConsumerConfiguration() {
        ReaderConfigurationData<byte[]> readerConfiguration = new ReaderConfigurationData<>();
        readerConfiguration.getTopicNames().add("topicName1");
        readerConfiguration.getTopicNames().add("topicName2");
        readerConfiguration.getProperties().put("key1", "value1");
        readerConfiguration.getProperties().put("key2", "value2");
        MultiTopicsReaderImpl<byte[]> reader = new MultiTopicsReaderImpl<>(
                client,
                readerConfiguration,
                ClientTestFixtures.createMockedExecutorProvider(),
                new CompletableFuture<>(),
                Schema.BYTES);

        assertEquals(reader.getMultiTopicsConsumer().conf.getProperties(),
                Map.of("key1", "value1", "key2", "value2"));
    }

    @Test
    public void testReaderConfigurationCloneCopiesProperties() {
        ReaderConfigurationData<byte[]> readerConfiguration = new ReaderConfigurationData<>();
        readerConfiguration.getProperties().put("key1", "value1");

        ReaderConfigurationData<byte[]> clone = readerConfiguration.clone();
        clone.getProperties().put("key2", "value2");

        assertEquals(readerConfiguration.getProperties(), Map.of("key1", "value1"));
        assertEquals(clone.getProperties(), Map.of("key1", "value1", "key2", "value2"));
    }
}
