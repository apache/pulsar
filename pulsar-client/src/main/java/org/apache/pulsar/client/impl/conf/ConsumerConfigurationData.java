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
package org.apache.pulsar.client.impl.conf;

import static com.google.common.base.Preconditions.checkArgument;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Sets;
import io.swagger.v3.oas.annotations.media.Schema;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DecryptFailListener;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessageListenerExecutor;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.RegexSubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ConsumerConfigurationData<T> implements Serializable, Cloneable {
    private static final long serialVersionUID = 1L;

    @Schema(
            name = "topicNames",
            requiredMode = Schema.RequiredMode.REQUIRED,
            description = "Topic name"
    )
    private Set<String> topicNames = new TreeSet<>();

    @Schema(
            name = "topicsPattern",
            description = "The regexp for the topic name(not contains partition suffix)."
    )
    private Pattern topicsPattern;

    @Schema(
            name = "subscriptionName",
            description = "Subscription name"
    )
    private String subscriptionName;

    @Schema(
            name = "subscriptionType",
            description = "Subscription type.\n"
                    + "Four subscription types are available:\n"
                    + "* Exclusive\n"
                    + "* Failover\n"
                    + "* Shared\n"
                    + "* Key_Shared"
    )
    private SubscriptionType subscriptionType = SubscriptionType.Exclusive;

    private Map<String, String> subscriptionProperties;

    private SubscriptionMode subscriptionMode = SubscriptionMode.Durable;

    @JsonIgnore
    private transient MessageListenerExecutor messageListenerExecutor;
    @JsonIgnore
    private MessageListener<T> messageListener;

    @JsonIgnore
    private DecryptFailListener<T> decryptFailListener;

    @JsonIgnore
    private ConsumerEventListener consumerEventListener;

    @Schema(
            name = "negativeAckRedeliveryBackoff",
            description = "Interface for the custom message negative-acknowledgment policy. You can specify"
                    + " `RedeliveryBackoff`"
                    + " for a consumer."
    )
    @JsonIgnore
    private RedeliveryBackoff negativeAckRedeliveryBackoff;

    @Schema(
            name = "ackTimeoutRedeliveryBackoff",
            description = "Interface for the custom message ack-timeout policy. You can specify `RedeliveryBackoff`"
                    + " for a consumer."
    )
    @JsonIgnore
    private RedeliveryBackoff ackTimeoutRedeliveryBackoff;

    @Schema(
            name = "receiverQueueSize",
            description = "Size of a consumer's receiver queue.\n"
                    + "\n"
                    + "For example, the number of messages accumulated by a consumer before an application calls "
                    + "`Receive`.\n"
                    + "\n"
                    + "A value higher than the default value increases consumer throughput, though at the expense of "
                    + "more memory utilization."
    )
    private int receiverQueueSize = 1000;

    @Schema(
            name = "acknowledgementsGroupTimeMicros",
            description = "Group a consumer acknowledgment for a specified time.\n"
                    + "\n"
                    + "By default, a consumer uses 100ms grouping time to send out acknowledgments to a broker.\n"
                    + "\n"
                    + "Setting a group time of 0 sends out acknowledgments immediately.\n"
                    + "\n"
                    + "A longer ack group time is more efficient at the expense of a slight increase in message "
                    + "re-deliveries after a failure."
    )
    private long acknowledgementsGroupTimeMicros = TimeUnit.MILLISECONDS.toMicros(100);

    @Schema(
            name = "maxAcknowledgmentGroupSize",
            description = "Group a consumer acknowledgment for the number of messages."
    )
    private int maxAcknowledgmentGroupSize = 1000;

    @Schema(
            name = "negativeAckRedeliveryDelayMicros",
            description = "Delay to wait before redelivering messages that failed to be processed.\n"
                    + "\n"
                    + "When an application uses {@link Consumer#negativeAcknowledge(Message)}, failed messages are "
                    + "redelivered after a fixed timeout."
    )
    private long negativeAckRedeliveryDelayMicros = TimeUnit.MINUTES.toMicros(1);

    @Schema(
            name = "negativeAckPrecisionBitCnt",
            description = "The redelivery time precision bit count. The lower bits of the redelivery time will be"
                    + " trimmed to reduce the memory occupation.\nThe default value is 8, which means the"
                    + " redelivery time will be bucketed by 256ms, the redelivery time could be earlier (no later)"
                    + " than the expected time, but no more than 256ms. \nIf set to k, the redelivery time will be"
                    + " bucketed by 2^k ms.\nIf the value is 0, the redelivery time will be accurate to ms."
    )
    private int negativeAckPrecisionBitCnt = 8;

    @Schema(
            name = "maxTotalReceiverQueueSizeAcrossPartitions",
            description = "The max total receiver queue size across partitions.\n"
                    + "\n"
                    + "This setting reduces the receiver queue size for individual partitions if the total receiver "
                    + "queue size exceeds this value."
    )
    private int maxTotalReceiverQueueSizeAcrossPartitions = 50000;

    @Schema(
            name = "consumerName",
            description = "Consumer name"
    )
    private String consumerName = null;

    @Schema(
            name = "ackTimeoutMillis",
            description = "Timeout of unacked messages"
    )
    private long ackTimeoutMillis = 0;

    @Schema(
            name = "tickDurationMillis",
            description = "Granularity of the ack-timeout redelivery.\n"
                    + "\n"
                    + "Using an higher `tickDurationMillis` reduces the memory overhead to track messages when setting "
                    + "ack-timeout to a bigger value (for example, 1 hour)."
    )
    private long tickDurationMillis = 1000;

    @Schema(
            name = "priorityLevel",
            description = "Priority level for a consumer to which a broker gives more priority while dispatching "
                    + "messages in Shared subscription type.\n"
                    + "\n"
                    + "The broker follows descending priorities. For example, 0=max-priority, 1, 2,...\n"
                    + "\n"
                    + "In Shared subscription type, the broker **first dispatches messages to the max priority level "
                    + "consumers if they have permits**. Otherwise, the broker considers next priority level consumers."
                    + "\n\n"
                    + "**Example 1**\n"
                    + "If a subscription has consumerA with `priorityLevel` 0 and consumerB with `priorityLevel` 1,"
                    + " then the broker **only dispatches messages to consumerA until it runs out permits** and then"
                    + " starts dispatching messages to consumerB.\n"
                    + "\n"
                    + "**Example 2**\n"
                    + "Consumer Priority, Level, Permits\n"
                    + "C1, 0, 2\n"
                    + "C2, 0, 1\n"
                    + "C3, 0, 1\n"
                    + "C4, 1, 2\n"
                    + "C5, 1, 1\n"
                    + "\n"
                    + "Order in which a broker dispatches messages to consumers is: C1, C2, C3, C1, C4, C5, C4."
    )
    private int priorityLevel = 0;

    /**
     * @deprecated use {@link #setMaxPendingChunkedMessage(int)}
     */
    @Deprecated
    public void setMaxPendingChuckedMessage(int maxPendingChuckedMessage) {
        this.maxPendingChunkedMessage = maxPendingChuckedMessage;
    }

    /**
     * @deprecated use {@link #getMaxPendingChunkedMessage()}
     */
    @Deprecated
    public int getMaxPendingChuckedMessage() {
        return maxPendingChunkedMessage;
    }

    @Schema(
            name = "maxPendingChunkedMessage",
            description = "The maximum size of a queue holding pending chunked messages. When the threshold is reached,"
                    + " the consumer drops pending messages to optimize memory utilization."
    )
    // max pending chunked message to avoid sending incomplete message into the queue and memory
    private int maxPendingChunkedMessage = 10;

    @Schema(
            name = "autoAckOldestChunkedMessageOnQueueFull",
            description = "Whether to automatically acknowledge pending chunked messages when the threshold of"
                    + " `maxPendingChunkedMessage` is reached. If set to `false`, these messages will be redelivered"
                    + " by their broker."
    )
    private boolean autoAckOldestChunkedMessageOnQueueFull = false;

    @Schema(
            name = "expireTimeOfIncompleteChunkedMessageMillis",
            description = "The time interval to expire incomplete chunks if a consumer fails to receive all the chunks"
                    + " in the specified time period. The default value is 1 minute."
    )
    private long expireTimeOfIncompleteChunkedMessageMillis = TimeUnit.MINUTES.toMillis(1);

    @JsonIgnore
    private CryptoKeyReader cryptoKeyReader = null;

    @JsonIgnore
    private transient MessageCrypto<?, ?> messageCrypto = null;

    @Schema(
            name = "cryptoFailureAction",
            description = "Consumer should take action when it receives a message that can not be decrypted.\n"
                    + "* **FAIL**: this is the default option to fail messages until crypto succeeds.\n"
                    + "* **DISCARD**: silently acknowledge and not deliver message to an application.\n"
                    + "* **CONSUME**: deliver encrypted messages to applications. It is the application's"
                    + " responsibility to decrypt the message.\n"
                    + "\n"
                    + "The decompression of message fails.\n"
                    + "\n"
                    + "If messages contain batch messages, a client is not able to retrieve individual messages in"
                    + " batch.\n"
                    + "\n"
                    + "Delivered encrypted message contains {@link EncryptionContext} which contains encryption and "
                    + "compression information in it using which application can decrypt consumed message payload."
    )
    private ConsumerCryptoFailureAction cryptoFailureAction;

    @Schema(
            name = "properties",
            description = "A name or value property of this consumer.\n"
                    + "\n"
                    + "`properties` is application defined metadata attached to a consumer.\n"
                    + "\n"
                    + "When getting a topic stats, associate this metadata with the consumer stats for easier "
                    + "identification."
    )
    private SortedMap<String, String> properties = new TreeMap<>();

    @Schema(
            name = "readCompacted",
            description = "If enabling `readCompacted`, a consumer reads messages from a compacted topic rather than "
                    + "reading a full message backlog of a topic.\n"
                    + "\n"
                    + "A consumer only sees the latest value for each key in the compacted topic, up until reaching "
                    + "the point in the topic message when compacting backlog. Beyond that point, send messages as "
                    + "normal.\n"
                    + "\n"
                    + "Only enabling `readCompacted` on subscriptions to persistent topics, which have a single active "
                    + "consumer (like failure or exclusive subscriptions).\n"
                    + "\n"
                    + "Attempting to enable it on subscriptions to non-persistent topics or on shared subscriptions "
                    + "leads to a subscription call throwing a `PulsarClientException`."
    )
    private boolean readCompacted = false;

    @Schema(
            name = "subscriptionInitialPosition",
            description = "Initial position at which to set cursor when subscribing to a topic at first time."
    )
    private SubscriptionInitialPosition subscriptionInitialPosition = SubscriptionInitialPosition.Latest;

    @Schema(
            name = "patternAutoDiscoveryPeriod",
            description = "Topic auto discovery period when using a pattern for topic's consumer.\n"
                    + "\n"
                    + "The default value is 1 minute, with a minimum of 1 second."
    )
    private int patternAutoDiscoveryPeriod = 60;

    @Schema(
            name = "regexSubscriptionMode",
            description = "When subscribing to a topic using a regular expression, you can pick a certain type "
                    + "of topics.\n"
                    + "\n"
                    + "* **PersistentOnly**: only subscribe to persistent topics.\n"
                    + "* **NonPersistentOnly**: only subscribe to non-persistent topics.\n"
                    + "* **AllTopics**: subscribe to both persistent and non-persistent topics."
    )
    private RegexSubscriptionMode regexSubscriptionMode = RegexSubscriptionMode.PersistentOnly;

    @Schema(
            name = "deadLetterPolicy",
            description = "Dead letter policy for consumers.\n"
                    + "\n"
                    + "By default, some messages are probably redelivered many times, even to the extent that it "
                    + "never stops.\n"
                    + "\n"
                    + "By using the dead letter mechanism, messages have the max redelivery count. **When exceeding the"
                    + " maximum number of redeliveries, messages are sent to the Dead Letter Topic and acknowledged "
                    + "automatically**.\n"
                    + "\n"
                    + "You can enable the dead letter mechanism by setting `deadLetterPolicy`.\n"
                    + "\n"
                    + "**Example**\n"
                    + "```java\n"
                    + "client.newConsumer()\n"
                    + ".deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(10).build())\n"
                    + ".subscribe();\n"
                    + "```\n"
                    + "Default dead letter topic name is `{TopicName}-{Subscription}-DLQ`.\n"
                    + "\n"
                    + "To set a custom dead letter topic name:\n"
                    + "```java\n"
                    + "client.newConsumer()\n"
                    + ".deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(10)\n"
                    + ".deadLetterTopic(\"your-topic-name\").build())\n"
                    + ".subscribe();\n"
                    + "```\n"
                    + "When specifying the dead letter policy while not specifying `ackTimeoutMillis`, you can set the"
                    + " ack timeout to 30000 millisecond."
    )
    private DeadLetterPolicy deadLetterPolicy;

    private boolean retryEnable = false;

    @JsonIgnore
    private BatchReceivePolicy batchReceivePolicy;

    @Schema(
            name = "autoUpdatePartitions",
            description = "If `autoUpdatePartitions` is enabled, a consumer subscribes to partition increasement "
                    + "automatically.\n"
                    + "\n"
                    + "**Note**: this is only for partitioned consumers."
    )
    private boolean autoUpdatePartitions = true;

    private long autoUpdatePartitionsIntervalSeconds = 60;

    @Schema(
            name = "replicateSubscriptionState",
            description = "If `replicateSubscriptionState` is enabled, a subscription state is replicated to"
                    + " geo-replicated clusters."
    )
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Boolean replicateSubscriptionState;

    private boolean resetIncludeHead = false;

    @JsonIgnore
    private KeySharedPolicy keySharedPolicy;

    /**
     * PIP-486 (internal): the Key_Shared subscription dispatches whole entries by their
     * producer-stamped entry-bucket hash range instead of hashing each message's key. Set only by
     * the scalable-topic consumer when it shares a segment by entry-bucket.
     */
    @JsonIgnore
    private boolean entryBucketDispatch = false;

    private boolean batchIndexAckEnabled = true;

    private boolean ackReceiptEnabled = false;

    private boolean poolMessages = false;

    @JsonIgnore
    private transient MessagePayloadProcessor payloadProcessor = null;

    private boolean startPaused = false;

    private boolean autoScaledReceiverQueueSizeEnabled = false;

    private List<TopicConsumerConfigurationData> topicConfigurations = new ArrayList<>();

    public TopicConsumerConfigurationData getMatchingTopicConfiguration(String topicName) {
        String partitionedTopicName = getPartitionedTopicName(topicName);
        return topicConfigurations.stream()
                .filter(topicConf -> topicConf.getTopicNameMatcher().matches(topicName)
                        || (!partitionedTopicName.equals(topicName)
                                && topicConf.getTopicNameMatcher().matches(partitionedTopicName)))
                .findFirst()
                .orElseGet(() -> TopicConsumerConfigurationData.ofTopicName(topicName, this));
    }

    private static String getPartitionedTopicName(String topicName) {
        try {
            return TopicName.get(topicName).getPartitionedTopicName();
        } catch (IllegalArgumentException e) {
            return topicName;
        }
    }

    public void setTopicConfigurations(List<TopicConsumerConfigurationData> topicConfigurations) {
        checkArgument(topicConfigurations != null, "topicConfigurations should not be null.");
        this.topicConfigurations = topicConfigurations;
    }

    public void setAutoUpdatePartitionsIntervalSeconds(int interval, TimeUnit timeUnit) {
        checkArgument(interval > 0, "interval needs to be > 0");
        this.autoUpdatePartitionsIntervalSeconds = timeUnit.toSeconds(interval);
    }

    @JsonIgnore
    public String getSingleTopic() {
        checkArgument(topicNames.size() == 1, "topicNames needs to be = 1");
        return topicNames.iterator().next();
    }

    public ConsumerConfigurationData<T> clone() {
        return clone(topicNames);
    }

    /** Like {@link #clone()}, with these topic names, for a caller that has to guard reading its own ones. */
    public ConsumerConfigurationData<T> clone(Set<String> topicNames) {
        ConsumerConfigurationData<T> c = shallowClone();
        c.topicNames = Sets.newTreeSet(topicNames);
        return c;
    }

    /**
     * Clones the configuration of a builder for a new consumer, which must not change when the builder or the
     * objects that were passed to it are used again. The dead letter policy stays shared, since the default retry
     * and dead letter topics are written into it for the next consumers too.
     *
     * @param topicNames the clone's topic names, which are used as they are
     */
    public ConsumerConfigurationData<T> cloneForSubscribe(Set<String> topicNames) {
        ConsumerConfigurationData<T> c = shallowClone();
        c.topicNames = topicNames;
        // Not a copy: a consumer without names of its own uses the topics that another one writes into the policy
        c.deadLetterPolicy = this.deadLetterPolicy;
        // The TopicConsumerBuilder of an entry changes it in place. loadConf can bring in null, which mustn't make
        // subscribeAsync throw.
        c.topicConfigurations.replaceAll(topicConf -> topicConf == null ? null : new TopicConsumerConfigurationData(
                topicConf.getTopicNameMatcher(), topicConf.getPriorityLevel()));
        if (subscriptionProperties != null) {
            // forEach, because it holds the lock of a synchronized map
            Map<String, String> properties = new HashMap<>();
            subscriptionProperties.forEach(properties::put);
            c.subscriptionProperties = properties;
        }
        c.keySharedPolicy = copyOf(keySharedPolicy);
        return c;
    }

    private static KeySharedPolicy copyOf(KeySharedPolicy policy) {
        KeySharedPolicy copy;
        if (policy instanceof KeySharedPolicy.KeySharedPolicySticky sticky) {
            copy = KeySharedPolicy.stickyHashRange().ranges(sticky.getRanges());
        } else if (policy instanceof KeySharedPolicy.KeySharedPolicyAutoSplit) {
            copy = KeySharedPolicy.autoSplitHashRange();
        } else {
            return policy;
        }
        return copy.setAllowOutOfOrderDelivery(policy.isAllowOutOfOrderDelivery());
    }

    /**
     * Clones the configuration for one topic: the clone's topic names are only {@code topicName}. A multi-topic
     * consumer creates a consumer of each of its topics with such a clone, without copying the names of all the
     * other topics into each of them.
     */
    public ConsumerConfigurationData<T> cloneForTopic(String topicName) {
        ConsumerConfigurationData<T> c = shallowClone();
        c.topicNames = new TreeSet<>();
        c.topicNames.add(topicName);
        return c;
    }

    private ConsumerConfigurationData<T> shallowClone() {
        try {
            @SuppressWarnings("unchecked")
            ConsumerConfigurationData<T> c = (ConsumerConfigurationData<T>) super.clone();
            c.properties = new TreeMap<>(this.properties);
            // topicConfiguration(...) adds to the list in place
            c.topicConfigurations = new ArrayList<>(this.topicConfigurations);
            // subscribeAsync fills the default retry and dead letter topics into the policy, so a clone needs its
            // own copy, or a consumer would get the topics of another one subscribed from the same template
            DeadLetterPolicy policy = this.deadLetterPolicy;
            if (policy != null) {
                c.deadLetterPolicy = DeadLetterPolicy.builder()
                        .maxRedeliverCount(policy.getMaxRedeliverCount())
                        .retryLetterTopic(policy.getRetryLetterTopic())
                        .deadLetterTopic(policy.getDeadLetterTopic())
                        .initialSubscriptionName(policy.getInitialSubscriptionName())
                        .retryLetterProducerBuilderCustomizer(policy.getRetryLetterProducerBuilderCustomizer())
                        .deadLetterProducerBuilderCustomizer(policy.getDeadLetterProducerBuilderCustomizer())
                        .build();
            }
            return c;
        } catch (CloneNotSupportedException e) {
            throw new RuntimeException("Failed to clone ConsumerConfigurationData");
        }
    }

    /**
     * Backward compatibility with the old `replicateSubscriptionState` field.
     * @deprecated Using {@link #getReplicateSubscriptionState()} instead.
     */
    @JsonIgnore
    @Deprecated
    public boolean isReplicateSubscriptionState() {
        return replicateSubscriptionState != null && replicateSubscriptionState;
    }
}
