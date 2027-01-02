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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.fasterxml.jackson.annotation.JsonIgnoreType;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessagePayload;
import org.apache.pulsar.client.api.MessagePayloadContext;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.RegexSubscriptionMode;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicConsumerBuilder;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.TopicConsumerConfigurationData;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests of {@link ConsumerBuilderImpl}.
 */
public class ConsumerBuilderImplTest {

    private static final String TOPIC_NAME = "testTopicName";
    private ConsumerBuilderImpl<byte[]> consumerBuilderImpl;

    @SuppressWarnings("unchecked")
    @BeforeMethod(alwaysRun = true)
    public void setup() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        ConsumerConfigurationData<byte[]> consumerConfigurationData = mock(ConsumerConfigurationData.class);
        when(consumerConfigurationData.getTopicsPattern()).thenReturn(Pattern.compile("\\w+"));
        when(consumerConfigurationData.getSubscriptionName()).thenReturn("testSubscriptionName");
        consumerBuilderImpl = new ConsumerBuilderImpl<>(client, consumerConfigurationData, Schema.BYTES);
    }

    @Test
    public void testPositiveSubMillisecondChunkExpirationStaysEnabled() {
        ConsumerBuilderImpl<byte[]> consumer = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        ReaderBuilderImpl<byte[]> reader = new ReaderBuilderImpl<>(null, Schema.BYTES);
        consumer.expireTimeOfIncompleteChunkedMessage(0, TimeUnit.MICROSECONDS);
        reader.expireTimeOfIncompleteChunkedMessage(0, TimeUnit.MICROSECONDS);
        assertEquals(consumer.getConf().getExpireTimeOfIncompleteChunkedMessageMillis(), 0L);
        assertEquals(reader.getConf().getExpireTimeOfIncompleteChunkedMessageMillis(), 0L);

        consumer.expireTimeOfIncompleteChunkedMessage(1, TimeUnit.MICROSECONDS);
        reader.expireTimeOfIncompleteChunkedMessage(1, TimeUnit.MICROSECONDS);
        assertThat(List.of(consumer.getConf().getExpireTimeOfIncompleteChunkedMessageMillis(),
                reader.getConf().getExpireTimeOfIncompleteChunkedMessageMillis()))
                .as("consumer and reader chunk expiration in milliseconds")
                .containsExactly(1L, 1L);
    }

    @Test
    public void testMaxAcknowledgmentGroupSizeInvalid() {
        try {
            consumerBuilderImpl.maxAcknowledgmentGroupSize(0);
            fail("Should throw exception");
        } catch (IllegalArgumentException e) {
            // expect exception
            assertEquals(e.getMessage(), "acknowledgementsGroupSize needs to be > 0");
        }
    }

    @Test
    public void testConsumerBuilderImpl() throws PulsarClientException {
        Consumer consumer = mock(Consumer.class);
        ConsumerBuilderImpl<byte[]> spyBuilder = spy(consumerBuilderImpl);
        doReturn(CompletableFuture.completedFuture(consumer)).when(spyBuilder).subscribeAsync();
        assertNotNull(spyBuilder.topic(TOPIC_NAME).subscribe());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenSchemaIsNull() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        ConsumerConfigurationData consumerConfigurationData = mock(ConsumerConfigurationData.class);
        new ConsumerBuilderImpl<>(client, consumerConfigurationData, null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenTopicNamesVarargsIsNull() {
        consumerBuilderImpl.topic((String[]) null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenTopicNamesVarargsHasNullTopic() {
        consumerBuilderImpl.topic("my-topic", null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenTopicNamesVarargsHasBlankTopic() {
        consumerBuilderImpl.topic("my-topic", "  ");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenTopicNamesIsNull() {
        consumerBuilderImpl.topics(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenTopicNamesIsEmpty() {
        consumerBuilderImpl.topics(Arrays.asList());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenTopicNamesHasBlankTopic() {
        List<String> topicNames = Arrays.asList("my-topic", " ");
        consumerBuilderImpl.topics(topicNames);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenTopicNamesHasNullTopic() {
        List<String> topicNames = Arrays.asList("my-topic", null);
        consumerBuilderImpl.topics(topicNames);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenSubscriptionNameIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenSubscriptionNameIsBlank() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName(" ");
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testConsumerBuilderImplWhenConsumerEventListenerIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME)
                .subscriptionName("subscriptionName")
                .consumerEventListener(null);
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testConsumerBuilderImplWhenCryptoKeyReaderIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME)
                .subscriptionName("subscriptionName")
                .cryptoKeyReader(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenDefaultCryptoKeyReaderIsNullString() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName("subscriptionName")
                .defaultCryptoKeyReader((String) null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenDefaultCryptoKeyReaderIsEmptyString() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName("subscriptionName").defaultCryptoKeyReader("");
    }

    @Test(expectedExceptions = NullPointerException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenDefaultCryptoKeyReaderIsNullMap() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName("subscriptionName")
                .defaultCryptoKeyReader((Map<String, String>) null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenDefaultCryptoKeyReaderIsEmptyMap() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionName("subscriptionName")
                .defaultCryptoKeyReader(new HashMap<String, String>());
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testConsumerBuilderImplWhenCryptoFailureActionIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME)
                .subscriptionName("subscriptionName")
                .cryptoFailureAction(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenConsumerNameIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).consumerName(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenConsumerNameIsBlank() {
        consumerBuilderImpl.topic(TOPIC_NAME).consumerName(" ");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPropertyKeyIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).property(null, "Test-Value");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPropertyKeyIsBlank() {
        consumerBuilderImpl.topic(TOPIC_NAME).property("   ", "Test-Value");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPropertyValueIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).property("Test-Key", null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPropertyValueIsBlank() {
        consumerBuilderImpl.topic(TOPIC_NAME).property("Test-Key", "   ");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesAreCorrect() {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key", "Test-Value");
        properties.put("Test-Key2", "Test-Value2");

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesKeyIsNull() {
        Map<String, String> properties = new HashMap<>();
        properties.put(null, "Test-Value");

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesKeyIsBlank() {
        Map<String, String> properties = new HashMap<>();
        properties.put("  ", "Test-Value");

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesValueIsNull() {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key", null);

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesValueIsBlank() {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key", "   ");

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesIsEmpty() {
        Map<String, String> properties = new HashMap<>();

        consumerBuilderImpl.topic(TOPIC_NAME).properties(properties);
    }

    @Test(expectedExceptions = NullPointerException.class)
    @SuppressWarnings("unchecked")
    public void testConsumerBuilderImplWhenPropertiesIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).properties(null);
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testConsumerBuilderImplWhenSubscriptionInitialPositionIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionInitialPosition(null);
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testConsumerBuilderImplWhenSubscriptionTopicsModeIsNull() {
        consumerBuilderImpl.topic(TOPIC_NAME).subscriptionTopicsMode(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenNegativeAckRedeliveryDelayPropertyIsNegative() {
        consumerBuilderImpl.negativeAckRedeliveryDelay(-1, TimeUnit.MILLISECONDS);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPriorityLevelPropertyIsNegative() {
        consumerBuilderImpl.priorityLevel(-1);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenMaxTotalReceiverQueueSizeAcrossPartitionsPropertyIsNegative() {
        consumerBuilderImpl.maxTotalReceiverQueueSizeAcrossPartitions(-1);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPatternAutoDiscoveryPeriodPeriodInMinutesIsNegative() {
        consumerBuilderImpl.patternAutoDiscoveryPeriod(-1);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenPatternAutoDiscoveryPeriodPeriodIsNegative() {
        consumerBuilderImpl.patternAutoDiscoveryPeriod(-1, TimeUnit.MINUTES);
    }

    @Test
    public void testPatternAutoDiscoveryPeriodDoesNotOverflow() {
        ConsumerBuilderImpl<byte[]> builder = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        int maxWholeMinutes = Integer.MAX_VALUE / 60;
        builder.patternAutoDiscoveryPeriod(maxWholeMinutes);
        assertThat(builder.getConf().getPatternAutoDiscoveryPeriod()).isEqualTo(maxWholeMinutes * 60);

        builder.patternAutoDiscoveryPeriod(maxWholeMinutes + 1);
        assertThat(builder.getConf().getPatternAutoDiscoveryPeriod()).isEqualTo(Integer.MAX_VALUE);

        // Narrowing directly to int would wrap this interval to a positive value.
        builder.patternAutoDiscoveryPeriod(50_000, TimeUnit.DAYS);
        assertThat(builder.getConf().getPatternAutoDiscoveryPeriod()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenBatchReceivePolicyIsNull() {
        consumerBuilderImpl.batchReceivePolicy(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testConsumerBuilderImplWhenBatchReceivePolicyIsNotValid() {
        consumerBuilderImpl.batchReceivePolicy(BatchReceivePolicy.builder()
                .maxNumMessages(0)
                .maxNumBytes(0)
                .timeout(0, TimeUnit.MILLISECONDS)
                .build());
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testRedeliverCountOfDeadLetterPolicy() {
        consumerBuilderImpl.deadLetterPolicy(DeadLetterPolicy.builder()
                .maxRedeliverCount(0)
                .deadLetterTopic("test-dead-letter-topic")
                .retryLetterTopic("test-retry-letter-topic")
                .build());
    }

    @Test
    public void testNullDeadLetterPolicy() {
        consumerBuilderImpl.deadLetterPolicy(null);
        verify(consumerBuilderImpl.getConf()).setDeadLetterPolicy(null);
    }

    @Test
    public void testConsumerBuilderImplWhenNumericPropertiesAreValid() {
        consumerBuilderImpl.negativeAckRedeliveryDelay(1, TimeUnit.MILLISECONDS);
        consumerBuilderImpl.priorityLevel(1);
        consumerBuilderImpl.maxTotalReceiverQueueSizeAcrossPartitions(1);
        consumerBuilderImpl.patternAutoDiscoveryPeriod(1);
        consumerBuilderImpl.patternAutoDiscoveryPeriod(1, TimeUnit.SECONDS);
    }

    @Test
    public void testConsumerMode() {
        consumerBuilderImpl.subscriptionMode(SubscriptionMode.NonDurable)
            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest);
    }

    @Test
    public void testNegativeAckRedeliveryBackoff() {
        consumerBuilderImpl.negativeAckRedeliveryBackoff(MultiplierRedeliveryBackoff.builder()
                .minDelayMs(1000)
                .maxDelayMs(10 * 1000)
                .build());
    }

    @Test
    public void testStartPaused() {
        consumerBuilderImpl.startPaused(true);
        verify(consumerBuilderImpl.getConf()).setStartPaused(true);
    }

    @Test
    public void testTopicConsumerBuilder() {
        List<TopicConsumerConfigurationData> topicConsumerConfigurationDataList = new ArrayList<>();
        when(consumerBuilderImpl.getConf().getTopicConfigurations()).thenReturn(topicConsumerConfigurationDataList);

        ConsumerBuilder<?> consumerBuilder = consumerBuilderImpl.topicConfiguration(Pattern
                .compile("foo")).priorityLevel(1).build();

        assertThat(consumerBuilder).isSameAs(consumerBuilderImpl);
        assertThat(topicConsumerConfigurationDataList).hasSize(1);
        TopicConsumerConfigurationData topicConsumerConfigurationData = topicConsumerConfigurationDataList.get(0);
        assertThat(topicConsumerConfigurationData.getTopicNameMatcher().matches("foo")).isTrue();
        assertThat(topicConsumerConfigurationData.getPriorityLevel()).isEqualTo(1);
    }

    @DataProvider
    public Object[][] invalidConsumerSettings() {
        return new Object[][] {
                {"acknowledgementsGroupTimeMicros", -1},
                {"receiverQueueSize", -1},
                {"ackTimeoutMillis", -1},
                {"ackTimeoutMillis", 1},
                {"ackTimeoutMillis", 999},
                {"tickDurationMillis", 0},
                {"tickDurationMillis", 99},
                {"negativeAckPrecisionBitCnt", -1}
        };
    }

    @Test(dataProvider = "invalidConsumerSettings")
    public void testLoadConfRejectsInvalidConsumerSetting(String property, int value) {
        ConsumerBuilderImpl<byte[]> builder = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        builder.consumerName("original");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> builder.loadConf(Map.of(property, value, "consumerName", "updated")));
        assertThat(builder.getConf().getConsumerName()).isEqualTo("original");
    }

    @Test
    public void testLoadConfRejectsNegativeReaderQueueSize() {
        ReaderBuilderImpl<byte[]> reader = new ReaderBuilderImpl<>(null, Schema.BYTES);
        reader.loadConf(Map.of("receiverQueueSize", 0));
        assertThatIllegalArgumentException().isThrownBy(() -> reader.loadConf(Map.of("receiverQueueSize", -1)));
        assertThat(reader.getConf().getReceiverQueueSize()).isZero();
    }

    @Test
    public void testLoadConfAcceptsZeroConsumerSettings() {
        ConsumerBuilderImpl<byte[]> builder = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        builder.ackTimeout(1, TimeUnit.SECONDS);
        builder.loadConf(Map.of("acknowledgementsGroupTimeMicros", 0, "receiverQueueSize", 0,
                "ackTimeoutMillis", 0, "negativeAckPrecisionBitCnt", 0));
        assertThat(builder.getConf().getAcknowledgementsGroupTimeMicros()).isZero();
        assertThat(builder.getConf().getReceiverQueueSize()).isZero();
        assertThat(builder.getConf().getAckTimeoutMillis()).isZero();
        assertThat(builder.getConf().getNegativeAckPrecisionBitCnt()).isZero();
    }

    @Test
    public void testLoadConf() throws Exception {
        ConsumerBuilderImpl<byte[]> consumerBuilder = createConsumerBuilder();

        String jsonConf = ("{\n"
            + "    'topicNames' : [ 'new-topic' ],\n"
            + "    'topicsPattern' : 'new-topics-pattern',\n"
            + "    'subscriptionName' : 'new-subscription',\n"
            + "    'subscriptionType' : 'Key_Shared',\n"
            + "    'subscriptionProperties' : {\n"
            + "      'new-sub-prop' : 'new-sub-prop-value'\n"
            + "    },\n"
            + "    'subscriptionMode' : 'NonDurable',\n"
            + "    'receiverQueueSize' : 2,\n"
            + "    'acknowledgementsGroupTimeMicros' : 2,\n"
            + "    'maxAcknowledgmentGroupSize' : 2,\n"
            + "    'negativeAckRedeliveryDelayMicros' : 2,\n"
            + "    'maxTotalReceiverQueueSizeAcrossPartitions' : 2,\n"
            + "    'consumerName' : 'new-consumer',\n"
            + "    'ackTimeoutMillis' : 1000,\n"
            + "    'tickDurationMillis' : 100,\n"
            + "    'priorityLevel' : 2,\n"
            + "    'maxPendingChunkedMessage' : 2,\n"
            + "    'autoAckOldestChunkedMessageOnQueueFull' : true,\n"
            + "    'expireTimeOfIncompleteChunkedMessageMillis' : 2,\n"
            + "    'cryptoFailureAction' : 'DISCARD',\n"
            + "    'properties' : {\n"
            + "      'new-prop' : 'new-prop-value'\n"
            + "    },\n"
            + "    'readCompacted' : true,\n"
            + "    'subscriptionInitialPosition' : 'Earliest',\n"
            + "    'patternAutoDiscoveryPeriod' : 2,\n"
            + "    'regexSubscriptionMode' : 'AllTopics',\n"
            + "    'deadLetterPolicy' : {\n"
            + "      'retryLetterTopic' : 'new-retry',\n"
            + "      'initialSubscriptionName' : 'new-dlq-sub',\n"
            + "      'deadLetterTopic' : 'new-dlq',\n"
            + "      'maxRedeliverCount' : 2\n"
            + "    },\n"
            + "    'retryEnable' : true,\n"
            + "    'autoUpdatePartitions' : false,\n"
            + "    'autoUpdatePartitionsIntervalSeconds' : 2,\n"
            + "    'replicateSubscriptionState' : true,\n"
            + "    'resetIncludeHead' : true,\n"
            + "    'batchIndexAckEnabled' : true,\n"
            + "    'ackReceiptEnabled' : true,\n"
            + "    'poolMessages' : true,\n"
            + "    'startPaused' : true,\n"
            + "    'autoScaledReceiverQueueSizeEnabled' : true\n"
            + "  }").replace("'", "\"");

        Map<String, Object> conf = new ObjectMapper().readValue(jsonConf,
                new TypeReference<HashMap<String, Object>>() {});

        MessageListener<byte[]> messageListener = (consumer, message) -> {};
        conf.put("messageListener", messageListener);
        ConsumerEventListener consumerEventListener = createMockConsumerEventListener();
        conf.put("consumerEventListener", consumerEventListener);
        RedeliveryBackoff negativeAckRedeliveryBackoff = MultiplierRedeliveryBackoff.builder().build();
        conf.put("negativeAckRedeliveryBackoff", negativeAckRedeliveryBackoff);
        RedeliveryBackoff ackTimeoutRedeliveryBackoff = MultiplierRedeliveryBackoff.builder().build();
        conf.put("ackTimeoutRedeliveryBackoff", ackTimeoutRedeliveryBackoff);
        CryptoKeyReader cryptoKeyReader = DefaultCryptoKeyReader.builder().build();
        conf.put("cryptoKeyReader", cryptoKeyReader);
        MessageCrypto messageCrypto = new MessageCryptoBc("ctx2", true);
        conf.put("messageCrypto", messageCrypto);
        BatchReceivePolicy batchReceivePolicy = BatchReceivePolicy.builder().maxNumBytes(2).build();
        conf.put("batchReceivePolicy", batchReceivePolicy);
        KeySharedPolicy keySharedPolicy = KeySharedPolicy.stickyHashRange();
        conf.put("keySharedPolicy", keySharedPolicy);
        MessagePayloadProcessor payloadProcessor = createMockMessagePayloadProcessor();
        conf.put("payloadProcessor", payloadProcessor);

        ConsumerConfigurationData<byte[]> original = consumerBuilder.getConf().clone();
        consumerBuilder.loadConf(conf);

        ConsumerConfigurationData<byte[]> configurationData = consumerBuilder.getConf();
        assertEquals(configurationData.getTopicNames(), new HashSet<>(Collections.singletonList("new-topic")));
        assertEquals(configurationData.getTopicsPattern().pattern(), "new-topics-pattern");
        assertEquals(configurationData.getSubscriptionName(), "new-subscription");
        assertEquals(configurationData.getSubscriptionType(), SubscriptionType.Key_Shared);
        assertThat(configurationData.getSubscriptionProperties()).hasSize(1)
            .hasFieldOrPropertyWithValue("new-sub-prop", "new-sub-prop-value");
        assertEquals(configurationData.getSubscriptionMode(), SubscriptionMode.NonDurable);
        assertEquals(configurationData.getReceiverQueueSize(), 2);
        assertEquals(configurationData.getAcknowledgementsGroupTimeMicros(), 2);
        assertEquals(configurationData.getMaxAcknowledgmentGroupSize(), 2);
        assertEquals(configurationData.getNegativeAckRedeliveryDelayMicros(), 2);
        assertEquals(configurationData.getMaxTotalReceiverQueueSizeAcrossPartitions(), 2);
        assertEquals(configurationData.getConsumerName(), "new-consumer");
        assertEquals(configurationData.getAckTimeoutMillis(), 1000);
        assertEquals(configurationData.getTickDurationMillis(), 100);
        assertEquals(configurationData.getPriorityLevel(), 2);
        assertEquals(configurationData.getMaxPendingChunkedMessage(), 2);
        assertTrue(configurationData.isAutoAckOldestChunkedMessageOnQueueFull());
        assertEquals(configurationData.getExpireTimeOfIncompleteChunkedMessageMillis(), 2);
        assertEquals(configurationData.getCryptoFailureAction(), ConsumerCryptoFailureAction.DISCARD);
        assertThat(configurationData.getProperties()).hasSize(1)
            .hasFieldOrPropertyWithValue("new-prop", "new-prop-value");
        assertTrue(configurationData.isReadCompacted());
        assertEquals(configurationData.getSubscriptionInitialPosition(), SubscriptionInitialPosition.Earliest);
        assertEquals(configurationData.getPatternAutoDiscoveryPeriod(), 2);
        assertEquals(configurationData.getRegexSubscriptionMode(), RegexSubscriptionMode.AllTopics);
        assertEquals(configurationData.getDeadLetterPolicy().getDeadLetterTopic(), "new-dlq");
        assertEquals(configurationData.getDeadLetterPolicy().getRetryLetterTopic(), "new-retry");
        assertEquals(configurationData.getDeadLetterPolicy().getInitialSubscriptionName(), "new-dlq-sub");
        assertEquals(configurationData.getDeadLetterPolicy().getMaxRedeliverCount(), 2);
        assertTrue(configurationData.isRetryEnable());
        assertFalse(configurationData.isAutoUpdatePartitions());
        assertEquals(configurationData.getAutoUpdatePartitionsIntervalSeconds(), 2);
        assertEquals(configurationData.getReplicateSubscriptionState(), Boolean.TRUE);
        assertTrue(configurationData.isResetIncludeHead());
        assertTrue(configurationData.isBatchIndexAckEnabled());
        assertTrue(configurationData.isAckReceiptEnabled());
        assertTrue(configurationData.isPoolMessages());
        assertTrue(configurationData.isStartPaused());
        assertTrue(configurationData.isAutoScaledReceiverQueueSizeEnabled());

        // Properties that are not serialized can't be set from the map, and keep the values set on the builder
        assertSame(configurationData.getMessageListener(), original.getMessageListener());
        assertSame(configurationData.getConsumerEventListener(), original.getConsumerEventListener());
        assertSame(configurationData.getNegativeAckRedeliveryBackoff(), original.getNegativeAckRedeliveryBackoff());
        assertSame(configurationData.getAckTimeoutRedeliveryBackoff(), original.getAckTimeoutRedeliveryBackoff());
        assertSame(configurationData.getMessageCrypto(), original.getMessageCrypto());
        assertSame(configurationData.getCryptoKeyReader(), original.getCryptoKeyReader());
        assertSame(configurationData.getBatchReceivePolicy(), original.getBatchReceivePolicy());
        assertSame(configurationData.getKeySharedPolicy(), original.getKeySharedPolicy());
        assertSame(configurationData.getPayloadProcessor(), original.getPayloadProcessor());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLoadConfKeepsDeadLetterPolicyOfClonesIndependent() throws Exception {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(client.getPartitionedTopicMetadata(anyString(), anyBoolean(), anyBoolean())).thenReturn(
                CompletableFuture.failedFuture(new PulsarClientException.NotFoundException("not found")));
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        when(client.subscribeAsync(any(ConsumerConfigurationData.class), any(), any())).thenAnswer(invocation -> {
            subscribed.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(mock(Consumer.class));
        });

        ConsumerBuilder<byte[]> template = new ConsumerBuilderImpl<>(client, Schema.BYTES)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(3).build());
        template.clone()
                .loadConf(Map.of("topicNames", List.of("persistent://public/default/topic-a"),
                        "subscriptionName", "sub-a"))
                .subscribeAsync().get();
        template.clone()
                .loadConf(Map.of("topicNames", List.of("persistent://public/default/topic-b"),
                        "subscriptionName", "sub-b"))
                .subscribeAsync().get();

        assertEquals(subscribed.size(), 2);
        assertEquals(subscribed.get(0).getDeadLetterPolicy().getDeadLetterTopic(),
                "persistent://public/default/topic-a-sub-a-DLQ");
        assertEquals(subscribed.get(1).getDeadLetterPolicy().getDeadLetterTopic(),
                "persistent://public/default/topic-b-sub-b-DLQ");
        assertEquals(subscribed.get(1).getDeadLetterPolicy().getRetryLetterTopic(),
                "persistent://public/default/topic-b-sub-b-RETRY");
        assertNull(((ConsumerBuilderImpl<byte[]>) template).getConf().getDeadLetterPolicy().getDeadLetterTopic());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConsumerGetsItsOwnConfiguration() throws Exception {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        when(client.getPartitionedTopicMetadata(anyString(), anyBoolean(), anyBoolean())).thenReturn(lookup);
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        when(client.subscribeAsync(any(ConsumerConfigurationData.class), any(), any())).thenAnswer(invocation -> {
            subscribed.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(mock(Consumer.class));
        });
        DeadLetterPolicy policy = DeadLetterPolicy.builder().maxRedeliverCount(3).build();
        ConsumerBuilderImpl<byte[]> builder = new ConsumerBuilderImpl<>(client, Schema.BYTES);
        TopicConsumerBuilder<byte[]> topicBuilder = builder.topic("persistent://public/default/topic-a")
                .subscriptionName("sub").enableRetry(true).deadLetterPolicy(policy)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(5000).build())
                .topicConfiguration("persistent://public/default/topic-a").priorityLevel(1);
        ConsumerConfigurationData<byte[]> before = builder.getConf().clone();

        CompletableFuture<Consumer<byte[]>> future = builder.subscribeAsync();
        before.setReceiverQueueSize(5000);
        assertEquals(builder.getConf(), before);
        // Subscribing waits for the lookup of the retry and dead letter topics
        builder.topic("persistent://public/default/topic-b").subscriptionName("other").receiverQueueSize(1);
        topicBuilder.priorityLevel(9);
        lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
        future.get();

        ConsumerConfigurationData<byte[]> conf = subscribed.get(0);
        // The default topics are named after the builder's subscription at the end of the lookup
        assertEquals(conf.getTopicNames(), Set.of("persistent://public/default/topic-a",
                "persistent://public/default/topic-a-other-RETRY"));
        assertEquals(conf.getSubscriptionName(), "sub");
        assertEquals(conf.getReceiverQueueSize(), 5000);
        assertEquals(conf.getMatchingTopicConfiguration("persistent://public/default/topic-a").getPriorityLevel(), 1);
    }

    @SuppressWarnings("unchecked")
    private static ConsumerBuilderImpl<byte[]> builderRecording(List<ConsumerConfigurationData<byte[]>> subscribed,
            CompletableFuture<PartitionedTopicMetadata> lookup) {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(client.getPartitionedTopicMetadata(anyString(), anyBoolean(), anyBoolean())).thenReturn(lookup);
        when(client.subscribeAsync(any(ConsumerConfigurationData.class), any(), any())).thenAnswer(invocation -> {
            subscribed.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(mock(Consumer.class));
        });
        return new ConsumerBuilderImpl<>(client, Schema.BYTES);
    }

    private static ConsumerBuilderImpl<byte[]> builderRecording(List<ConsumerConfigurationData<byte[]>> subscribed) {
        return builderRecording(subscribed,
                CompletableFuture.failedFuture(new PulsarClientException.NotFoundException("not found")));
    }

    /**
     * The next consumers share the default topics of the first one, unless they get another policy. These names mustn't
     * change, or a consumer no longer gets its waiting retries, and dead letters go to a topic without a subscription.
     */
    @Test
    public void testDefaultRetryTopicsOfNextConsumers() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.topic("persistent://public/default/b").subscriptionName("sub").enableRetry(true).subscribe();
        builder.subscriptionName("sub2").topic("persistent://public/default/a").subscribe();
        builder.clone().subscriptionName("sub3").subscribe();
        for (ConsumerConfigurationData<byte[]> conf : subscribed) {
            assertDefaultTopics(conf, "persistent://public/default/b");
        }
        assertThat(subscribed.get(2).getTopicNames()).containsExactlyInAnyOrder("persistent://public/default/a",
                "persistent://public/default/b", "persistent://public/default/b-sub-RETRY");

        builder.subscriptionName("sub").deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(3).build())
                .subscribe();
        assertDefaultTopics(subscribed.get(3), "persistent://public/default/a");
    }

    /**
     * Without a policy to share, each consumer has the retry and dead letter topics of its own subscription. The
     * builder keeps those of the last one, whichever lookup ends last.
     */
    @Test
    public void testDefaultRetryTopicsOfSubscriptionsCreatedAtTheSameTime() throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed, lookup);
        builder.topic("persistent://public/default/a").enableRetry(true);
        CompletableFuture<Consumer<byte[]>> first = builder.subscriptionName("sub1").subscribeAsync();
        CompletableFuture<Consumer<byte[]>> second = builder.subscriptionName("sub2").subscribeAsync();
        lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
        first.get();
        second.get();
        assertThat(subscribed).hasSize(2);
        assertThat(subscribed).extracting(ConsumerConfigurationData::getSubscriptionName)
                .containsExactlyInAnyOrder("sub1", "sub2");
        for (ConsumerConfigurationData<byte[]> conf : subscribed) {
            String prefix = "persistent://public/default/a-" + conf.getSubscriptionName();
            assertThat(conf.getTopicNames())
                    .containsExactlyInAnyOrder("persistent://public/default/a", prefix + "-RETRY");
            assertThat(conf.getDeadLetterPolicy().getRetryLetterTopic()).isEqualTo(prefix + "-RETRY");
            assertThat(conf.getDeadLetterPolicy().getDeadLetterTopic()).isEqualTo(prefix + "-DLQ");
        }
        builder.subscribe();
        assertRetryTopicsOfSecondSubscription(subscribed.get(2));
    }

    /** Retries that wait in the topic of the second subscription must not lose their consumer. */
    @Test
    public void testDefaultRetryTopicsOfSubscriptionStartedAfterTheLookupOfAnother() throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed, lookup);
        builder.topic("persistent://public/default/a").enableRetry(true);
        CompletableFuture<Consumer<byte[]>> first = builder.subscriptionName("sub1").subscribeAsync();
        builder.subscriptionName("sub2");
        lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
        first.get();
        builder.subscribe();
        assertThat(subscribed.get(0).getTopicNames()).containsExactlyInAnyOrder("persistent://public/default/a",
                "persistent://public/default/a-sub1-RETRY");
        assertRetryTopicsOfSecondSubscription(subscribed.get(1));
    }

    private static void assertRetryTopicsOfSecondSubscription(ConsumerConfigurationData<byte[]> conf) {
        assertThat(conf.getTopicNames()).containsExactlyInAnyOrder("persistent://public/default/a",
                "persistent://public/default/a-sub2-RETRY");
        assertThat(conf.getDeadLetterPolicy().getRetryLetterTopic())
                .isEqualTo("persistent://public/default/a-sub2-RETRY");
        assertThat(conf.getDeadLetterPolicy().getDeadLetterTopic())
                .isEqualTo("persistent://public/default/a-sub2-DLQ");
    }

    /** With a smaller queue, a policy without a timeout that only limits the bytes could wait forever. */
    @Test
    public void testReceiverQueueSizeOfNextConsumerWithAnotherBatchReceivePolicy() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.topic("persistent://public/default/a").subscriptionName("sub").receiverQueueSize(1)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(10).build()).subscribe();
        builder.batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(100).build())
                .subscribe();
        assertThat(subscribed).extracting(ConsumerConfigurationData::getReceiverQueueSize).containsExactly(10, 10);
    }

    @Test(timeOut = 60_000)
    public void testSubscriptionPropertiesChangeWhileSubscribing() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        Map<String, String> properties = Collections.synchronizedMap(new HashMap<>(Map.of("key", "value")));
        builder.topic("persistent://public/default/a").subscriptionName("sub").subscriptionProperties(properties);
        AtomicBoolean stop = new AtomicBoolean();
        CompletableFuture<Void> changes = CompletableFuture.runAsync(() -> {
            while (!stop.get()) {
                properties.put("other", "value");
                properties.remove("other");
            }
        });
        try {
            for (int i = 0; i < 20_000; i++) {
                builder.subscribeAsync().get();
            }
        } finally {
            stop.set(true);
        }
        changes.get();
        assertThat(subscribed).allSatisfy(conf ->
                assertThat(conf.getSubscriptionProperties()).containsEntry("key", "value"));
    }

    /** The second consumer's own default names would apply later, when it is created. */
    @Test
    public void testDefaultDeadLetterTopicOfSharedPolicy() throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        DeadLetterPolicy policy = DeadLetterPolicy.builder().maxRedeliverCount(3).build();
        CompletableFuture<Consumer<byte[]>> first = builderRecording(subscribed, lookup)
                .topic("persistent://public/default/a").subscriptionName("sub").enableRetry(true)
                .deadLetterPolicy(policy).subscribeAsync();
        builderRecording(subscribed).topic("persistent://public/default/b").subscriptionName("sub")
                .deadLetterPolicy(policy).subscribe();
        assertThat(subscribed.get(0).getDeadLetterPolicy().getDeadLetterTopic()).isNull();
        lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
        first.get();
        for (ConsumerConfigurationData<byte[]> conf : subscribed) {
            assertDefaultTopics(conf, "persistent://public/default/a");
        }
    }

    /** The lookup of the first consumer ends just before or after the second one copies the DeadLetterPolicy. */
    @Test(dataProvider = "beforeCopy")
    @SuppressWarnings("unchecked")
    public void testDefaultRetryTopicsWrittenWhileSubscribing(boolean beforeCopy) throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        PulsarClientImpl client = builderRecording(subscribed, lookup).getClient();
        ConsumerConfigurationData<byte[]> builderConf = spy(new ConsumerConfigurationData<>());
        ConsumerBuilderImpl<byte[]> builder = new ConsumerBuilderImpl<>(client, builderConf, Schema.BYTES);
        builder.topic("persistent://public/default/a").subscriptionName("sub").enableRetry(true);
        CompletableFuture<Consumer<byte[]>> first = builder.subscribeAsync();
        doAnswer(invocation -> {
            if (beforeCopy) {
                lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
            }
            ConsumerConfigurationData<byte[]> copy =
                    (ConsumerConfigurationData<byte[]>) invocation.callRealMethod();
            lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found"));
            return copy;
        }).when(builderConf).cloneForSubscribe(any());
        CompletableFuture<Consumer<byte[]>> second = builder.subscribeAsync();
        assertThat(first).isCompleted();
        assertThat(second).isCompleted();
        assertThat(subscribed).hasSize(2);
        for (ConsumerConfigurationData<byte[]> conf : subscribed) {
            assertDefaultTopics(conf, "persistent://public/default/a");
            assertThat(conf.getTopicNames()).containsExactlyInAnyOrder("persistent://public/default/a",
                    "persistent://public/default/a-sub-RETRY");
        }
    }

    @DataProvider
    public Object[][] beforeCopy() {
        return new Object[][] {{true}, {false}};
    }

    /** The client thread that ends the lookup must not need the builder's monitor. */
    @Test(timeOut = 30_000)
    public void testSubscribeWithRetryWhileHoldingTheBuildersMonitor() throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(new ArrayList<>(), lookup);
        builder.topic("persistent://public/default/a").subscriptionName("sub").enableRetry(true);
        synchronized (builder) {
            CompletableFuture<Consumer<byte[]>> subscribing = builder.subscribeAsync();
            CompletableFuture.runAsync(() ->
                    lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found")));
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(10));
        }
    }

    /** Nor may it wait for a thread that waits for an object of the application. */
    @Test(timeOut = 60_000)
    public void testSubscribeWithRetryWhileHoldingTheMonitorOfSubscriptionProperties() throws Exception {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(new ArrayList<>(), lookup);
        builder.topic("persistent://public/default/a").subscriptionName("sub").enableRetry(true);
        CompletableFuture<Consumer<byte[]>> first = builder.subscribeAsync();
        Map<String, String> properties = Collections.synchronizedMap(new HashMap<>(Map.of("key", "value")));
        builder.subscriptionProperties(properties);
        CompletableFuture<Consumer<byte[]>> second = new CompletableFuture<>();
        Thread otherThread = new Thread(() -> FutureUtil.completeAfter(second, builder.subscribeAsync()));
        otherThread.setDaemon(true);
        synchronized (properties) {
            otherThread.start();
            // It copies the properties
            Awaitility.await().until(() -> otherThread.getState() == Thread.State.BLOCKED);
            CompletableFuture.runAsync(() ->
                    lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found")));
            assertThat(first).succeedsWithin(Duration.ofSeconds(10));
        }
        assertThat(second).succeedsWithin(Duration.ofSeconds(10));
    }

    @Test
    public void testCloneWhileRetryTopicIsAdded() {
        assertThat(copyWhileRetryTopicIsAdded(builder -> (ConsumerBuilderImpl<byte[]>) builder.clone()))
                .containsExactly("persistent://public/default/a");
    }

    @Test
    public void testLoadConfWhileRetryTopicIsAdded() {
        // The retry topic is added to the configuration that the builder has at that moment, the old or the new one
        assertThat(copyWhileRetryTopicIsAdded(builder ->
                (ConsumerBuilderImpl<byte[]>) builder.loadConf(Map.of("priorityLevel", 1))))
                .contains("persistent://public/default/a")
                .isSubsetOf("persistent://public/default/a", "persistent://public/default/a-sub-RETRY");
    }

    /**
     * The lookup of a consumer ends while the builder's topic names are copied.
     *
     * @return the topic names of the copy, after the retry topic was added
     */
    private static Set<String> copyWhileRetryTopicIsAdded(UnaryOperator<ConsumerBuilderImpl<byte[]>> copyBuilder) {
        CompletableFuture<PartitionedTopicMetadata> lookup = new CompletableFuture<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(new ArrayList<>(), lookup);
        Thread clientThread = new Thread(() ->
                lookup.completeExceptionally(new PulsarClientException.NotFoundException("not found")));
        AtomicBoolean subscribing = new AtomicBoolean();
        builder.getConf().setTopicNames(new LinkedHashSet<>(List.of("persistent://public/default/a")) {
            @Override
            public Iterator<String> iterator() {
                Iterator<String> iterator = super.iterator();
                if (subscribing.compareAndSet(true, false)) {
                    clientThread.start();
                    // It waits for the copy, or it has added the topic
                    Awaitility.await().until(() -> clientThread.getState() == Thread.State.BLOCKED
                            || !clientThread.isAlive());
                }
                return iterator;
            }
        });
        CompletableFuture<Consumer<byte[]>> consumer =
                builder.subscriptionName("sub").enableRetry(true).subscribeAsync();
        subscribing.set(true);
        ConsumerBuilderImpl<byte[]> copy = copyBuilder.apply(builder);
        assertThat(consumer).succeedsWithin(Duration.ofSeconds(10));
        return copy.getConf().getTopicNames();
    }

    @Test
    public void testDefaultRetryTopicWithTopicNamesFromLoadConf() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.loadConf(Map.of("topicNames",
                        List.of("persistent://public/default/a", "persistent://public/default/b")))
                .subscriptionName("sub").enableRetry(true);
        // The set that loadConf creates has no defined order
        String first = builder.getConf().getTopicNames().iterator().next();
        builder.subscribe();
        assertDefaultTopics(subscribed.get(0), first);
    }

    @Test
    public void testDefaultRetryTopicWithUnsortedTopicNames() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.getConf().setTopicNames(new LinkedHashSet<>(
                List.of("persistent://public/default/b", "persistent://public/default/a")));
        builder.subscriptionName("sub").enableRetry(true).subscribe();
        assertDefaultTopics(subscribed.get(0), "persistent://public/default/b");
    }

    private static void assertDefaultTopics(ConsumerConfigurationData<byte[]> conf, String firstTopic) {
        DeadLetterPolicy policy = conf.getDeadLetterPolicy();
        assertEquals(policy.getRetryLetterTopic(), firstTopic + "-sub-RETRY");
        assertEquals(policy.getDeadLetterTopic(), firstTopic + "-sub-DLQ");
    }

    @Test
    public void testSubscribeWithNullTopicConfigurationFromLoadConf() {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.topic("topic").loadConf(Map.of("topicConfigurations", Collections.singletonList(null)))
                .subscriptionName("sub");
        // The client reads the entries and fails the returned future
        assertThat(builder.subscribeAsync()).isCompleted();
        assertThat(subscribed.get(0).getTopicConfigurations()).containsOnlyNulls();
    }

    @Test
    public void testSubscribeWithNullTopicFromLoadConf() {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        builder.loadConf(Map.of("topicNames", Collections.singletonList(null))).subscriptionName("sub");
        // The client checks the names and fails the returned future
        assertThat(builder.subscribeAsync()).isCompleted();
        assertThat(subscribed.get(0).getTopicNames()).containsOnlyNulls();
    }

    @Test
    public void testTopicConsumerBuilderStaysValidAfterLoadConf() throws Exception {
        String topic = "persistent://public/default/topic";
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        ConsumerBuilderImpl<byte[]> builder = builderRecording(subscribed);
        TopicConsumerBuilder<byte[]> topicBuilder = builder.topic(topic).subscriptionName("sub")
                .topicConfiguration(topic);
        builder.loadConf(Map.of("receiverQueueSize", 100));
        topicBuilder.priorityLevel(9);

        builder.subscribe();

        assertEquals(subscribed.get(0).getMatchingTopicConfiguration(topic).getPriorityLevel(), 9);
    }

    @Test
    public void testConsumerKeepsSubscriptionPropertiesAndKeySharedPolicy() throws Exception {
        List<ConsumerConfigurationData<byte[]>> subscribed = new ArrayList<>();
        Map<String, String> properties = new HashMap<>(Map.of("name", "value"));
        KeySharedPolicy.KeySharedPolicySticky sticky = KeySharedPolicy.stickyHashRange().ranges(Range.of(0, 99));
        KeySharedPolicy autoSplit = KeySharedPolicy.autoSplitHashRange().setAllowOutOfOrderDelivery(true);
        for (KeySharedPolicy policy : List.of(sticky, autoSplit)) {
            builderRecording(subscribed).topic("topic").subscriptionName("sub")
                    .subscriptionType(SubscriptionType.Key_Shared).subscriptionProperties(properties)
                    .keySharedPolicy(policy).subscribe();
        }
        properties.put("name", "other");
        sticky.ranges(Range.of(100, 199)).setAllowOutOfOrderDelivery(true);
        autoSplit.setAllowOutOfOrderDelivery(false);

        assertThat(subscribed).extracting(ConsumerConfigurationData::getSubscriptionProperties)
                .containsOnly(Map.of("name", "value"));
        KeySharedPolicy first = subscribed.get(0).getKeySharedPolicy();
        assertThat(((KeySharedPolicy.KeySharedPolicySticky) first).getRanges()).containsExactly(Range.of(0, 99));
        assertFalse(first.isAllowOutOfOrderDelivery());
        KeySharedPolicy second = subscribed.get(1).getKeySharedPolicy();
        assertThat(second).isInstanceOf(KeySharedPolicy.KeySharedPolicyAutoSplit.class);
        assertTrue(second.isAllowOutOfOrderDelivery());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testClonePreservesInterceptorsIndependently() {
        ConsumerBuilderImpl<byte[]> template = createConsumerBuilder();
        ConsumerInterceptor<byte[]> shared = mock(ConsumerInterceptor.class);
        ConsumerInterceptor<byte[]> additional = mock(ConsumerInterceptor.class);
        template.intercept(shared);

        ConsumerBuilderImpl<byte[]> copy = (ConsumerBuilderImpl<byte[]>) template.clone();
        copy.intercept(additional);

        assertThat(copy.getInterceptorList()).containsExactly(shared, additional);
        assertThat(template.getInterceptorList()).containsExactly(shared);
    }

    @Test
    public void testLoadConfKeepsTopicConfigurationsOfClonesIndependent() {
        ConsumerBuilderImpl<byte[]> template = createConsumerBuilder();
        ConsumerBuilderImpl<byte[]> first = (ConsumerBuilderImpl<byte[]>) template.clone()
                .loadConf(Map.of("consumerName", "first"))
                .topicConfiguration("topic-a").priorityLevel(1).build();
        ConsumerBuilderImpl<byte[]> second = (ConsumerBuilderImpl<byte[]>) template.clone()
                .loadConf(Map.of("consumerName", "second"))
                .topicConfiguration("topic-a").priorityLevel(9).build();

        assertEquals(first.getConf().getMatchingTopicConfiguration("topic-a").getPriorityLevel(), 1);
        assertEquals(second.getConf().getMatchingTopicConfiguration("topic-a").getPriorityLevel(), 9);
        assertTrue(template.getConf().getTopicConfigurations().isEmpty());
    }

    @Test
    public void testLoadConfNotModified() {
        ConsumerBuilderImpl<byte[]> consumerBuilder = createConsumerBuilder();

        ConsumerConfigurationData<byte[]> original = consumerBuilder.getConf().clone();
        consumerBuilder.loadConf(new HashMap<>());

        ConsumerConfigurationData<byte[]> configurationData = consumerBuilder.getConf();
        assertEquals(configurationData.getTopicNames(), new HashSet<>(Collections.singletonList("topic")));
        assertEquals(configurationData.getTopicsPattern().pattern(), "topics-pattern");
        assertEquals(configurationData.getSubscriptionName(), "subscription");
        assertEquals(configurationData.getSubscriptionType(), SubscriptionType.Exclusive);
        assertThat(configurationData.getSubscriptionProperties()).hasSize(1)
            .hasFieldOrPropertyWithValue("sub-prop", "sub-prop-value");
        assertEquals(configurationData.getSubscriptionMode(), SubscriptionMode.Durable);
        assertEquals(configurationData.getReceiverQueueSize(), 1000);
        assertEquals(configurationData.getAcknowledgementsGroupTimeMicros(), TimeUnit.MILLISECONDS.toMicros(100));
        assertEquals(configurationData.getMaxAcknowledgmentGroupSize(), 1000);
        assertEquals(configurationData.getNegativeAckRedeliveryDelayMicros(), TimeUnit.MINUTES.toMicros(1));
        assertEquals(configurationData.getMaxTotalReceiverQueueSizeAcrossPartitions(), 50000);
        assertEquals(configurationData.getConsumerName(), "consumer");
        assertEquals(configurationData.getAckTimeoutMillis(), 0);
        assertEquals(configurationData.getTickDurationMillis(), 1000);
        assertEquals(configurationData.getPriorityLevel(), 0);
        assertEquals(configurationData.getMaxPendingChunkedMessage(), 10);
        assertFalse(configurationData.isAutoAckOldestChunkedMessageOnQueueFull());
        assertEquals(configurationData.getExpireTimeOfIncompleteChunkedMessageMillis(), TimeUnit.MINUTES.toMillis(1));
        assertNull(configurationData.getCryptoFailureAction());
        assertThat(configurationData.getProperties()).hasSize(1)
            .hasFieldOrPropertyWithValue("prop", "prop-value");
        assertFalse(configurationData.isReadCompacted());
        assertEquals(configurationData.getSubscriptionInitialPosition(), SubscriptionInitialPosition.Latest);
        assertEquals(configurationData.getPatternAutoDiscoveryPeriod(), 60);
        assertEquals(configurationData.getRegexSubscriptionMode(), RegexSubscriptionMode.PersistentOnly);
        assertEquals(configurationData.getDeadLetterPolicy().getDeadLetterTopic(), "dlq");
        assertEquals(configurationData.getDeadLetterPolicy().getRetryLetterTopic(), "retry");
        assertEquals(configurationData.getDeadLetterPolicy().getInitialSubscriptionName(), "dlq-sub");
        assertEquals(configurationData.getDeadLetterPolicy().getMaxRedeliverCount(), 1);
        assertFalse(configurationData.isRetryEnable());
        assertTrue(configurationData.isAutoUpdatePartitions());
        assertEquals(configurationData.getAutoUpdatePartitionsIntervalSeconds(), 60);
        assertNull(configurationData.getReplicateSubscriptionState());
        assertFalse(configurationData.isResetIncludeHead());
        assertTrue(configurationData.isBatchIndexAckEnabled());
        assertFalse(configurationData.isAckReceiptEnabled());
        assertFalse(configurationData.isPoolMessages());
        assertFalse(configurationData.isStartPaused());
        assertFalse(configurationData.isAutoScaledReceiverQueueSizeEnabled());

        // Properties that are not serialized can't be set from the map, and keep the values set on the builder
        assertSame(configurationData.getMessageListener(), original.getMessageListener());
        assertSame(configurationData.getConsumerEventListener(), original.getConsumerEventListener());
        assertSame(configurationData.getNegativeAckRedeliveryBackoff(), original.getNegativeAckRedeliveryBackoff());
        assertSame(configurationData.getAckTimeoutRedeliveryBackoff(), original.getAckTimeoutRedeliveryBackoff());
        assertSame(configurationData.getMessageCrypto(), original.getMessageCrypto());
        assertSame(configurationData.getCryptoKeyReader(), original.getCryptoKeyReader());
        assertSame(configurationData.getBatchReceivePolicy(), original.getBatchReceivePolicy());
        assertSame(configurationData.getKeySharedPolicy(), original.getKeySharedPolicy());
        assertSame(configurationData.getPayloadProcessor(), original.getPayloadProcessor());
    }

    @Test
    public void testReplicateSubscriptionState() {
        ConsumerBuilderImpl<byte[]> consumerBuilder = createConsumerBuilder();
        assertNull(consumerBuilder.getConf().getReplicateSubscriptionState());

        consumerBuilder.replicateSubscriptionState(true);
        assertEquals(consumerBuilder.getConf().getReplicateSubscriptionState(), Boolean.TRUE);

        consumerBuilder.replicateSubscriptionState(false);
        assertEquals(consumerBuilder.getConf().getReplicateSubscriptionState(), Boolean.FALSE);

        Map<String, Object> conf = new HashMap<>();
        consumerBuilder = createConsumerBuilder();
        consumerBuilder.loadConf(conf);
        assertNull(consumerBuilder.getConf().getReplicateSubscriptionState());

        conf.put("replicateSubscriptionState", true);
        consumerBuilder = createConsumerBuilder();
        consumerBuilder.loadConf(conf);
        assertEquals(consumerBuilder.getConf().getReplicateSubscriptionState(), Boolean.TRUE);

        conf.put("replicateSubscriptionState", false);
        consumerBuilder = createConsumerBuilder();
        consumerBuilder.loadConf(conf);
        assertEquals(consumerBuilder.getConf().getReplicateSubscriptionState(), Boolean.FALSE);

        conf.put("replicateSubscriptionState", null);
        consumerBuilder = createConsumerBuilder();
        consumerBuilder.loadConf(conf);
        assertNull(consumerBuilder.getConf().getReplicateSubscriptionState());
    }

    private ConsumerBuilderImpl<byte[]> createConsumerBuilder() {
        ConsumerBuilderImpl<byte[]> consumerBuilder = new ConsumerBuilderImpl<>(null, Schema.BYTES);
        Map<String, String> properties = new HashMap<>();
        properties.put("prop", "prop-value");
        Map<String, String> subscriptionProperties = new HashMap<>();
        subscriptionProperties.put("sub-prop", "sub-prop-value");
        consumerBuilder
            .topic("topic")
            .topicsPattern("topics-pattern")
            .subscriptionName("subscription")
            .subscriptionProperties(subscriptionProperties)
            .messageListener((consumer, message) -> {})
            .consumerEventListener(createMockConsumerEventListener())
            .negativeAckRedeliveryBackoff(MultiplierRedeliveryBackoff.builder().build())
            .ackTimeoutRedeliveryBackoff(MultiplierRedeliveryBackoff.builder().build())
            .consumerName("consumer")
            .cryptoKeyReader(DefaultCryptoKeyReader.builder().build())
            .messageCrypto(new MessageCryptoBc("ctx1", true))
            .properties(properties)
            .deadLetterPolicy(DeadLetterPolicy.builder().deadLetterTopic("dlq")
                    .retryLetterTopic("retry").initialSubscriptionName("dlq-sub")
                    .maxRedeliverCount(1).build())
            .batchReceivePolicy(BatchReceivePolicy.builder().maxNumBytes(1).build())
            .keySharedPolicy(KeySharedPolicy.autoSplitHashRange())
            .messagePayloadProcessor(createMockMessagePayloadProcessor());
        return consumerBuilder;
    }

    private static ConsumerEventListener createMockConsumerEventListener() {
        return new MyConsumerEventListener();
    }

    private static MessagePayloadProcessor createMockMessagePayloadProcessor() {
        return new MyMessagePayloadProcessor();
    }

    @JsonIgnoreType
    private static class MyMessagePayloadProcessor implements MessagePayloadProcessor {
        @Override
        public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                java.util.function.Consumer<Message<T>> messageConsumer) throws Exception {

        }
    }

    @JsonIgnoreType
    private static class MyConsumerEventListener implements ConsumerEventListener {
        @Override
        public void becameActive(Consumer<?> consumer, int partitionId) {

        }

        @Override
        public void becameInactive(Consumer<?> consumer, int partitionId) {

        }
    }
}
