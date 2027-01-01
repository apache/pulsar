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
package org.apache.pulsar.tests.performance.tools;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;

/**
 * Configuration selected from the {@code workloads.iotTelemetry} scenario subtree.
 *
 * @param serviceUrl the broker's service URL, which the launcher sets
 * @param timeoutSeconds the longest the workload may run: the applications stop waiting for messages, and the
 *                       gateways for the warmup and the measurement's start, after it
 * @param tlsTrustCertsFilePath the CA certificate that the clients trust when the service URL is a TLS one, which the
 *                              launcher sets with {@code cluster.tls}; null without TLS
 * @param authTokenFilePath the file of the JSON Web Token that the clients authenticate with, which the launcher sets
 *                          with {@code cluster.jwt}; null without authentication
 */
public record IotScenario(String serviceUrl, Warmup warmup, Measurement measurement, int rate, Payload payload,
                          Devices devices, Gateways gateways, Topics topics,
                          Applications applications, Behaviors behaviors, int timeoutSeconds,
                          String tlsTrustCertsFilePath, String authTokenFilePath) {
    // The least time from the last scheduled round of pod restarts to the measurement's end
    private static final int MIN_RESTART_ROUND_SECONDS = 5;

    /**
     * The traffic before the measurement, which the applications receive and check but which the measurement leaves
     * out: {@code rounds} rounds of {@code seconds} at the rate, or of {@code messages} messages, each received by
     * every application before the next starts, {@code roundDelaySeconds} apart.
     */
    public record Warmup(int seconds, long messages, int rounds, int roundDelaySeconds) {
        static final Warmup NONE = new Warmup(0, 0, 1, 0);

        public Warmup {
            // A single round unless set
            rounds = rounds == 0 ? 1 : rounds;
        }
    }

    /**
     * The measured traffic after the warmup: {@code seconds} at the rate, or {@code messages} messages when set, as
     * a workload without a rate limit needs.
     */
    public record Measurement(int seconds, long messages) {
    }

    /** The telemetry messages' payload: {@code size} bytes, the device's ID, sequence and send time included. */
    public record Payload(int size) {
    }

    /**
     * The devices whose telemetry the gateways publish, each with its own key and sequence.
     *
     * @param keyType the messages' key: {@code bytes}, the default, the device's ID as 8 big-endian bytes, which the
     *                broker receives base64-encoded, or {@code string}, {@code device-<ID>} as a plain string key,
     *                which Key_Shared hashes as a string
     */
    public record Devices(int count, String keyType) {
        /** The {@code keyType} of binary keys, the default. */
        public static final String BYTES_KEYS = "bytes";
        /** The {@code keyType} of string keys. */
        public static final String STRING_KEYS = "string";
        static final List<String> KEY_TYPES = List.of(BYTES_KEYS, STRING_KEYS);

        public Devices {
            if (keyType == null) {
                keyType = BYTES_KEYS;
            }
        }

        public Devices(int count) {
            this(count, null);
        }
    }

    /**
     * The gateways, each a Pulsar client with a producer per topic, in one container.
     *
     * @param env the environment variables of the gateways' container, which the launcher sets, such as
     *            {@code PULSAR_MEM}
     * @param clientCount the Pulsar clients that the gateways share, each with event loop and listener threads of its
     *                    own, as many as the producer settings say; null for a client per gateway, which all share
     *                    one set of threads. Scalable topics need it, since their clients can't share threads
     */
    public record Gateways(int count, Producer producer, Map<String, String> env, Integer clientCount) {
        /** Gateways with a client each, which share their threads. */
        public Gateways(int count, Producer producer, Map<String, String> env) {
            this(count, producer, env, null);
        }
    }

    /**
     * The gateways' producer settings.
     *
     * @param maxOutstanding the most messages in flight across the gateways
     * @param precreate open every gateway's producer of every topic before the first message
     * @param precreateConcurrency with {@code precreate}, the most producers that the gateways create at the same
     *                             time, in a random order of the gateways and topics; 1 creates them one at a time in
     *                             order
     * @param batchingMaxPublishDelayMillis with {@code batchingEnabled}, how long a producer's open batch waits for
     *                                      more messages, in milliseconds; null for the client's default, 1 ms. A
     *                                      producer receives a message every {@code gateways.count * topics.count /
     *                                      rate} seconds on average, so a batch has more than one message only when
     *                                      the delay is longer than that
     * @param chunkMaxMessageSizeBytes chunk the messages larger than this into chunks of this size, which the
     *                                 consumers put together again; null for no chunking. It needs
     *                                 {@code batchingEnabled: false}
     * @param memoryLimitMb with {@code gateways.clientCount}, each client's memory limit in MiB; null for the client's
     *                      default, 64
     * @param keyRouting with partitioned topics and string keys, {@code segmentRanges} routes each key to the partition
     *                   with the index of the segment that a scalable topic with as many segments routes it to, by the
     *                   Murmur3 hash; null for the client's default, the Java string hash modulo the partitions
     * @param sendThreads the threads that generate and send the messages, which share the gateways evenly. The rate,
     *                    the numbers of messages and {@code maxOutstanding} are for all of them together; 1, the
     *                    default, for one thread
     * @param transactions with scalable topics and {@code stream} consumers, sends the messages in transactions, or in
     *                     the same groups without them; null to send each on its own
     */
    public record Producer(int ioThreads, int listenerThreads, int maxOutstanding, boolean batchingEnabled,
                           boolean precreate, Integer precreateConcurrency, Integer batchingMaxPublishDelayMillis,
                           Integer chunkMaxMessageSizeBytes, Integer memoryLimitMb, String keyRouting,
                           Integer sendThreads, SendTransactions transactions) {
        /** Routes the keys as a scalable topic with as many segments as the partitions does. */
        public static final String SEGMENT_RANGES = "segmentRanges";
        /** The default of {@code precreateConcurrency}, for scenarios written before it existed. */
        public static final int DEFAULT_PRECREATE_CONCURRENCY = 32;

        public Producer {
            if (precreateConcurrency == null) {
                precreateConcurrency = DEFAULT_PRECREATE_CONCURRENCY;
            }
            if (sendThreads == null) {
                sendThreads = 1;
            }
        }

        public Producer(int ioThreads, int listenerThreads, int maxOutstanding, boolean batchingEnabled,
                        boolean precreate, Integer precreateConcurrency, Integer batchingMaxPublishDelayMillis,
                        Integer chunkMaxMessageSizeBytes) {
            this(ioThreads, listenerThreads, maxOutstanding, batchingEnabled, precreate, precreateConcurrency,
                    batchingMaxPublishDelayMillis, chunkMaxMessageSizeBytes, null, null, null, null);
        }

        public Producer(int ioThreads, int listenerThreads, int maxOutstanding, boolean batchingEnabled,
                        boolean precreate, Integer precreateConcurrency, Integer batchingMaxPublishDelayMillis) {
            this(ioThreads, listenerThreads, maxOutstanding, batchingEnabled, precreate, precreateConcurrency,
                    batchingMaxPublishDelayMillis, null);
        }

        /** Settings with the client's default batching delay. */
        public Producer(int ioThreads, int listenerThreads, int maxOutstanding, boolean batchingEnabled,
                        boolean precreate, Integer precreateConcurrency) {
            this(ioThreads, listenerThreads, maxOutstanding, batchingEnabled, precreate, precreateConcurrency, null);
        }
    }

    /**
     * How the gateways send groups of messages: a sending thread sends a group's messages one after another with the
     * client's blocking call, through one gateway, and ends the group before it starts the next. So
     * {@code sendThreads} is the most transactions at the same time. The rate and the numbers of messages count the
     * committed messages.
     *
     * @param mode {@code transaction} sends each group in a transaction and commits it; {@code plain} sends the same
     *             messages in the same way without one
     * @param messages the messages of a group; each warmup round and the measurement have whole groups
     * @param sameDevice whether a group's messages are of one device, and so of one segment; false, the default, for a
     *                   different device for each message
     * @param abortEvery every how many groups one is sent twice: first in a transaction that is aborted, and then in
     *                   one that is committed; 0, the default, for none
     * @param timeoutSeconds the longest that creating a transaction, sending its messages and ending it may take
     *                       together, 60 by default, which is also the transactions' timeout; the run fails after it
     */
    public record SendTransactions(String mode, int messages, boolean sameDevice, int abortEvery,
                                   Integer timeoutSeconds) {
        /** The {@code mode} that sends in transactions. */
        public static final String TRANSACTION_MODE = "transaction";
        /** The {@code mode} that sends without transactions. */
        public static final String PLAIN_MODE = "plain";
        static final List<String> MODES = List.of(TRANSACTION_MODE, PLAIN_MODE);

        public SendTransactions {
            if (timeoutSeconds == null) {
                timeoutSeconds = 60;
            }
        }

        public boolean transactional() {
            return TRANSACTION_MODE.equals(mode);
        }
    }

    /**
     * The telemetry topics, named {@code <prefix><index>}.
     *
     * @param partitions the partitions of each topic, which the launcher creates as a partitioned topic before the
     *                   workloads start; 0, the default, for non-partitioned topics, which the gateways' producers
     *                   create. A producer routes a device's messages by its key to one partition
     * @param patternDiscoverySeconds the applications subscribe to the topics by a pattern, the prefix followed by
     *                                the index, rather than by their names, so they discover the topics as the
     *                                gateways' producers create them: through the broker's topic list watcher, and
     *                                every this many seconds by comparing the list; null to subscribe by the names. The
     *                                launcher creates partitioned topics before the workloads start
     * @param scalable makes each topic a scalable topic, {@code topic://}, which the launcher creates before the
     *                 workloads start and the workloads use through the V5 client; null for other topics
     * @param namespaceBundles has the launcher create the prefix's namespace with this many bundles; null for a
     *                         namespace that exists, such as {@code public/default}
     */
    public record Topics(int count, String prefix, Integer partitions, Integer patternDiscoverySeconds,
                         Scalable scalable, Integer namespaceBundles) {
        /** The values of the 16-bit hash that segments divide, and so the most segments. */
        static final int MAX_SEGMENTS = 65_536;
        /** The prefix of the scalable topics' names. */
        static final String SCALABLE_DOMAIN = "topic://";

        public Topics {
            if (partitions == null) {
                partitions = 0;
            }
        }

        public Topics(int count, String prefix, Integer partitions, Integer patternDiscoverySeconds,
                      Scalable scalable) {
            this(count, prefix, partitions, patternDiscoverySeconds, scalable, null);
        }

        public Topics(int count, String prefix, Integer partitions, Integer patternDiscoverySeconds) {
            this(count, prefix, partitions, patternDiscoverySeconds, null);
        }

        public Topics(int count, String prefix, Integer partitions) {
            this(count, prefix, partitions, null);
        }

        public Topics(int count, String prefix) {
            this(count, prefix, null);
        }

        /** Whether the applications subscribe to the topics by a pattern. */
        public boolean subscribedByPattern() {
            return patternDiscoverySeconds != null;
        }

        /**
         * The pattern of the topics' names: the prefix as it is, since the client finds the namespace in the
         * pattern's text, and the index.
         */
        public Pattern pattern() {
            return Pattern.compile(prefix + "\\d+");
        }

        /** Whether the topics are partitioned. */
        public boolean partitioned() {
            return partitions > 0;
        }
    }

    /**
     * The scalable topics' settings.
     *
     * @param initialSegments the segments that the launcher creates each topic with, which divide its keys' hash range
     *                        evenly
     * @param autoScale let the broker split and merge the segments during the run, as its auto-scale policy decides.
     *                  Without it, the default, the launcher turns the policy off for each topic, and a run whose
     *                  segments changed fails, since it measured another topic than the scenario says
     * @param splits the splits that the launcher makes during the measurement, without {@code autoScale}; null for none
     * @param byNamespace whether each pod subscribes to the topics' namespace with one queue consumer, rather than to
     *                    each topic by its name. The namespace may only have the scenario's topics
     */
    public record Scalable(int initialSegments, boolean autoScale, Splits splits, boolean byNamespace) {
        public Scalable(int initialSegments, boolean autoScale, Splits splits) {
            this(initialSegments, autoScale, splits, false);
        }

        public Scalable(int initialSegments, boolean autoScale) {
            this(initialSegments, autoScale, null);
        }

        public Scalable(int initialSegments) {
            this(initialSegments, false);
        }
    }

    /**
     * Splits of segments at set times. A split seals the segment, whose messages stay to be read, and creates two
     * active ones for its keys. Stream consumers get those once every message of the old one is acknowledged.
     *
     * @param startSeconds when the first round starts, in seconds after the measurement starts
     * @param segmentsPerTopic how many active segments of each topic a round splits, those with the lowest IDs; null
     *                         for all of them
     * @param rounds how many rounds there are, 1 by default
     * @param intervalSeconds the time from a round's start to the next one's; needed with more than one round
     * @param mergeAfterSeconds how long after a round's start the two new segments of each of its splits are merged
     *                          into one; null for not at all
     */
    public record Splits(int startSeconds, Integer segmentsPerTopic, Integer rounds, int intervalSeconds,
                         Integer mergeAfterSeconds) {
        public Splits {
            if (rounds == null) {
                rounds = 1;
            }
        }

        public Splits(int startSeconds, Integer segmentsPerTopic, Integer rounds, int intervalSeconds) {
            this(startSeconds, segmentsPerTopic, rounds, intervalSeconds, null);
        }

        /** When the last round starts, or its merges, in seconds after the measurement starts. */
        public long lastSeconds() {
            return roundSeconds(rounds - 1) + (mergeAfterSeconds != null ? mergeAfterSeconds : 0);
        }

        /** When a round starts, in seconds after the measurement starts. */
        public long roundSeconds(int round) {
            return startSeconds + (long) round * intervalSeconds;
        }

        /** How many of a topic's segments a round splits, of those that are active then. */
        public int segments(int active) {
            return segmentsPerTopic != null ? Math.min(segmentsPerTopic, active) : active;
        }
    }

    /**
     * The applications, in one container, as the gateways are. Each application is a subscription of its own on every
     * topic, named {@code <subscriptionPrefix><index>}, consumed through {@code podsPerApplication} pods, each a Pulsar
     * client with a consumer of the subscription; the applications differ only in their subscription.
     *
     * @param client the client resources that every pod's client shares
     * @param env the environment variables of the applications' container, which the launcher sets, such as
     *            {@code PULSAR_MEM}
     * @param joinSeconds when each application opens its pods, in seconds after the measurement starts, 0 for at the
     *                    start; empty for every application at the start. An application that joins later has its
     *                    subscription from the start, so it catches up on the backlog that builds up until it joins
     * @param caughtUpLatencyMillis an application that joined later has caught up when each topic, partition or segment
     *                              has delivered a measured message within this time of its publishing
     * @param skipMessages how many messages of each topic each application that joins later skips before it joins:
     *                     the launcher moves its subscription's position forward by that many entries, which are
     *                     messages since the gateways mustn't batch then, so that the applications read the backlog
     *                     from staggered positions; empty for none. An application that skips messages expects every
     *                     message but those, each device's from the first one that it receives
     * @param unloadBeforeJoin the launcher unloads every topic before the applications that join later join, after
     *                         it has skipped their messages, so that they read the backlog from a topic loaded anew
     * @param resetToMillis where each application that joins later resets its subscription to before it joins: the
     *                      publish time this many milliseconds after the measurement's start, which the launcher
     *                      resets the subscription to by timestamp on every topic once the gateways have finished;
     *                      -1 for none, and empty for none at all. An application that resets its subscription
     *                      expects as many messages as its backlog then has, each device's from the first one that it
     *                      receives
     * @param subscriptionType the subscriptions' type: {@code Key_Shared}, the default, {@code Shared} or
     *                         {@code Failover}. A Shared subscription doesn't keep a device's messages in order, so
     *                         the applications check it for lost and duplicated messages only
     * @param mode how each pod reads the topics: {@code subscription}, the default, with a consumer of the
     *             application's subscription, which receives every message; or {@code compactedReaders}, with a
     *             reader of each topic that reads it compacted from the start, as a digital twin service rebuilds the
     *             devices' latest state, which receives each device's latest message that compaction kept and then
     *             every later one. A pod that reads compacted keeps each device's latest sequence, which must never
     *             fall, and has its state when it has each device's last message. With {@code latestState}, the pods
     *             consume the application's subscription, which keeps a device's messages in order, and the
     *             application keeps each device's latest sequence as a pod that reads compacted does: the messages
     *             that the broker expires or evicts, by a message TTL or a backlog quota, are gaps, which are allowed
     * @param clientCount the Pulsar clients that the pods of all the applications share, each with event loop and
     *                    listener threads of its own, as many as the client settings say; null for a client per pod,
     *                    which all share one set of threads. Scalable topics need it, since their clients can't share
     *                    threads
     * @param acknowledgment how the pods acknowledge: {@code individual}, the default, each message, or
     *                       {@code cumulative}, each message with all those before it in its topic or partition, which
     *                       needs {@code Failover}. With scalable topics the consumer type decides it instead
     * @param scalableConsumer with scalable topics, the pods' type of consumer: {@code queue}, which spreads a
     *                         segment's messages over the consumers and acknowledges each, as a Shared subscription, or
     *                         {@code stream}, which has one consumer per segment, keeps each device's order and
     *                         acknowledges cumulatively, as a Failover subscription of a partitioned topic
     * @param receiveThreads the threads that receive from each {@code queue} consumer and process its messages, 1 by
     *                       default. A {@code stream} consumer has one, which keeps the messages in order.
     *                       With more than 64 in a pod, over all its topics, the pod receives asynchronously, on
     *                       {@code client.listenerThreads} threads, except with an acknowledgmentBatch, or in an
     *                       application that joins later with a lateReceiveRate, whose threads wait
     * @param acknowledgmentBatch with {@code stream} consumers, one acknowledgment after a number of messages, plain
     *                            or in a transaction; null to acknowledge after every message
     * @param drainCheckSeconds how long the subscriptions' backlog may take to reach 0 after the applications have
     *                          received every message, which the launcher checks while the pods are still open; the
     *                          run fails after it. Null for no check: each application then closes its pods as soon
     *                          as it has received every message, so that later duplicates and messages that stay
     *                          unacknowledged go unnoticed
     * @param failOnRepublishedDuplicates whether a message that the broker persisted twice fails the run, rather than
     *                                    only being reported
     * @param deliveryGapMillis records, for each application and each topic, partition or segment, every time without a
     *                          measured message of at least this many milliseconds, and when its first and last one
     *                          arrived; null to record none
     * @param lateReceiveRate the messages per second that each application that joins later receives at most, divided
     *                        evenly over its receiving threads, as one whose processing limits it. With partitioned
     *                        topics, each of its pods then receives on a thread of its own. It has to be above the
     *                        rate for the application to catch up. Null for no limit
     * @param slowMessageMillis lists, for each application, the measured messages whose end-to-end latency was at least
     *                          this many milliseconds, with their topic, partition or segment; null to list none
     * @param lateReceiverQueueSize the {@code client.receiverQueueSize} of the applications that join later; null for
     *                              the same as the others'
     */
    public record Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                               Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                               List<Long> skipMessages, boolean unloadBeforeJoin, List<Long> resetToMillis,
                               String subscriptionType, String mode, Integer clientCount, String acknowledgment,
                               String scalableConsumer, Integer receiveThreads,
                               AcknowledgmentBatch acknowledgmentBatch, Integer drainCheckSeconds,
                               boolean failOnRepublishedDuplicates,
                               Integer deliveryGapMillis, Integer lateReceiveRate, Integer slowMessageMillis,
                               Integer lateReceiverQueueSize) {
        /** The default of {@code caughtUpLatencyMillis}. */
        public static final int DEFAULT_CAUGHT_UP_LATENCY_MILLIS = 1000;
        /** The subscription types that the applications support. */
        static final List<SubscriptionType> SUBSCRIPTION_TYPES =
                List.of(SubscriptionType.Key_Shared, SubscriptionType.Shared, SubscriptionType.Failover);
        /** The {@code mode} of pods with a consumer of the subscription, the default. */
        public static final String SUBSCRIPTION_MODE = "subscription";
        /** The {@code mode} of pods with a reader of each topic, which reads it compacted. */
        public static final String COMPACTED_READERS_MODE = "compactedReaders";
        /** The {@code mode} of pods that consume the subscription, with each device's latest state checked. */
        public static final String LATEST_STATE_MODE = "latestState";
        static final List<String> MODES = List.of(SUBSCRIPTION_MODE, COMPACTED_READERS_MODE, LATEST_STATE_MODE);
        /** The {@code acknowledgment} of each message, the default. */
        public static final String INDIVIDUAL_ACKNOWLEDGMENT = "individual";
        /** The {@code acknowledgment} of a message with all those before it. */
        public static final String CUMULATIVE_ACKNOWLEDGMENT = "cumulative";
        static final List<String> ACKNOWLEDGMENTS = List.of(INDIVIDUAL_ACKNOWLEDGMENT, CUMULATIVE_ACKNOWLEDGMENT);
        /** The {@code scalableConsumer} that shares a segment's messages between consumers. */
        public static final String QUEUE_CONSUMER = "queue";
        /** The {@code scalableConsumer} that keeps the order of each key's messages. */
        public static final String STREAM_CONSUMER = "stream";
        static final List<String> SCALABLE_CONSUMERS = List.of(QUEUE_CONSUMER, STREAM_CONSUMER);

        public Applications {
            // kept with any nulls, which the scenario's validation rejects with its message
            joinSeconds = joinSeconds != null ? Collections.unmodifiableList(new ArrayList<>(joinSeconds)) : List.of();
            skipMessages = skipMessages != null ? Collections.unmodifiableList(new ArrayList<>(skipMessages))
                    : List.of();
            resetToMillis = resetToMillis != null ? Collections.unmodifiableList(new ArrayList<>(resetToMillis))
                    : List.of();
            if (caughtUpLatencyMillis == null) {
                caughtUpLatencyMillis = DEFAULT_CAUGHT_UP_LATENCY_MILLIS;
            }
            // A scalable topic's consumers have a type of their own, so a subscription type set with it stays an error
            if (subscriptionType == null && scalableConsumer == null) {
                subscriptionType = SubscriptionType.Key_Shared.name();
            }
            if (mode == null) {
                mode = SUBSCRIPTION_MODE;
            }
            if (receiveThreads == null) {
                receiveThreads = 1;
            }
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                            List<Long> skipMessages, boolean unloadBeforeJoin, List<Long> resetToMillis,
                            String subscriptionType, String mode, Integer clientCount, String acknowledgment,
                            String scalableConsumer, Integer receiveThreads) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    skipMessages, unloadBeforeJoin, resetToMillis, subscriptionType, mode, clientCount,
                    acknowledgment, scalableConsumer, receiveThreads, null, null, false, null, null, null,
                    null);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                            List<Long> skipMessages, boolean unloadBeforeJoin, List<Long> resetToMillis,
                            String subscriptionType, String mode) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    skipMessages, unloadBeforeJoin, resetToMillis, subscriptionType, mode, null, null, null, null);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                            List<Long> skipMessages, boolean unloadBeforeJoin, List<Long> resetToMillis,
                            String subscriptionType) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    skipMessages, unloadBeforeJoin, resetToMillis, subscriptionType, null);
        }

        /** Whether each pod reads the topics compacted with readers rather than consuming the subscription. */
        public boolean readsCompacted() {
            return COMPACTED_READERS_MODE.equals(mode);
        }

        /** Whether the pods acknowledge a message with all those before it, on a subscription that isn't scalable. */
        public boolean acknowledgesCumulatively() {
            return CUMULATIVE_ACKNOWLEDGMENT.equals(acknowledgment);
        }

        /**
         * Whether the application checks each device's latest state, which may skip messages, rather than every
         * message: when its pods read compacted, or with {@code latestState}.
         */
        public boolean keepsLatestState() {
            return readsCompacted() || LATEST_STATE_MODE.equals(mode);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    null, false);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                            List<Long> skipMessages, boolean unloadBeforeJoin) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    skipMessages, unloadBeforeJoin, null);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env, List<Integer> joinSeconds, Integer caughtUpLatencyMillis,
                            List<Long> skipMessages, boolean unloadBeforeJoin, List<Long> resetToMillis) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, joinSeconds, caughtUpLatencyMillis,
                    skipMessages, unloadBeforeJoin, resetToMillis, null);
        }

        public Applications(int count, int podsPerApplication, String subscriptionPrefix, Client client,
                            Map<String, String> env) {
            this(count, podsPerApplication, subscriptionPrefix, client, env, null, null);
        }
    }

    /**
     * How a pod acknowledges a batch: its thread receives messages until it has {@code messages} of them or until
     * {@code maxMillis} after it received the first, acknowledges the last one cumulatively, and continues when the
     * acknowledgment is committed. A warmup round and the run are complete when every message is committed.
     *
     * @param mode {@code transaction} acknowledges in a transaction of its own and waits for its commit;
     *             {@code plain} makes the same acknowledgment without a transaction, which counts as committed when
     *             the client has taken it
     * @param messages the most messages of a batch
     * @param maxMillis how long after its first message a batch is acknowledged with fewer messages, 1,000 by default
     * @param timeoutSeconds the longest that creating a transaction, committing it, closing the pods, and the
     *                       subscriptions' backlog reaching 0 after the last commit may each take, 60 by
     *                       default; the run fails after it
     * @param transactionClient whether the applications' clients connect to the transaction coordinators, true by
     *                          default in both modes, so that the clients are the same. Only {@code plain} works
     *                          without it, as it has to when the brokers have no transaction coordinator
     */
    public record AcknowledgmentBatch(String mode, int messages, Integer maxMillis, Integer timeoutSeconds,
                                      Boolean transactionClient) {
        /** The {@code mode} that acknowledges in a transaction. */
        public static final String TRANSACTION_MODE = "transaction";
        /** The {@code mode} that acknowledges without a transaction. */
        public static final String PLAIN_MODE = "plain";
        static final List<String> MODES = List.of(TRANSACTION_MODE, PLAIN_MODE);

        public AcknowledgmentBatch {
            if (maxMillis == null) {
                maxMillis = 1000;
            }
            if (timeoutSeconds == null) {
                timeoutSeconds = 60;
            }
            if (transactionClient == null) {
                transactionClient = true;
            }
        }

        public boolean transactional() {
            return TRANSACTION_MODE.equals(mode);
        }
    }

    /**
     * The applications' client resources: the event loop's and the listener thread pool's threads.
     *
     * @param receiverQueueSize each pod's consumer's receiver queue, in messages; null for the client's default,
     *                          1,000, which is too many for messages of megabytes. A {@code queue} consumer of
     *                          scalable topics takes it too; the API of a {@code stream} consumer doesn't have it
     * @param memoryLimitMb with {@code applications.clientCount}, each client's memory limit in MiB; null for the
     *                      client's default, 64
     * @param acknowledgmentGroupMillis how long a consumer groups its acknowledgments, in milliseconds; null for the
     *                                  client's default, 100
     * @param maxTotalReceiverQueueSize the most messages in the receiver queues of a consumer's partitions together;
     *                                  null for the client's default, 50,000, which leaves less than the receiver
     *                                  queue's 1,000 to each partition with more than 50. A scalable topic's consumers
     *                                  have no such limit
     */
    public record Client(int ioThreads, int listenerThreads, Integer receiverQueueSize, Integer memoryLimitMb,
                         Integer acknowledgmentGroupMillis, Integer maxTotalReceiverQueueSize) {
        /** The v4 client's default of {@code maxTotalReceiverQueueSize}. */
        static final int DEFAULT_MAX_TOTAL_RECEIVER_QUEUE_SIZE = 50_000;

        public Client(int ioThreads, int listenerThreads, Integer receiverQueueSize) {
            this(ioThreads, listenerThreads, receiverQueueSize, null, null, null);
        }

        public Client(int ioThreads, int listenerThreads) {
            this(ioThreads, listenerThreads, null);
        }
    }

    /** What happens to the simulated system during the run, beyond the traffic. */
    public record Behaviors(PodRestarts podRestarts, PodPauses podPauses, ProcessingFailures processingFailures,
                            ScheduledDelivery scheduledDelivery, PodCrash podCrash,
                            BrokerRestarts brokerRestarts, PodStall podStall) {
        static final Behaviors NONE = new Behaviors(PodRestarts.NONE, PodPauses.NONE, ProcessingFailures.NONE,
                ScheduledDelivery.NONE, null, null, null);

        public Behaviors {
            podRestarts = podRestarts != null ? podRestarts : PodRestarts.NONE;
            podPauses = podPauses != null ? podPauses : PodPauses.NONE;
            processingFailures = processingFailures != null ? processingFailures : ProcessingFailures.NONE;
            scheduledDelivery = scheduledDelivery != null ? scheduledDelivery : ScheduledDelivery.NONE;
        }

        public Behaviors(PodRestarts podRestarts, PodPauses podPauses, ProcessingFailures processingFailures,
                         ScheduledDelivery scheduledDelivery, PodCrash podCrash, BrokerRestarts brokerRestarts) {
            this(podRestarts, podPauses, processingFailures, scheduledDelivery, podCrash, brokerRestarts, null);
        }

        public Behaviors(PodRestarts podRestarts, PodPauses podPauses, ProcessingFailures processingFailures,
                         ScheduledDelivery scheduledDelivery, PodCrash podCrash) {
            this(podRestarts, podPauses, processingFailures, scheduledDelivery, podCrash, null);
        }

        public Behaviors(PodRestarts podRestarts, PodPauses podPauses, ProcessingFailures processingFailures) {
            this(podRestarts, podPauses, processingFailures, null, null, null);
        }

        public Behaviors(PodRestarts podRestarts, PodPauses podPauses) {
            this(podRestarts, podPauses, null);
        }

        public Behaviors(PodRestarts podRestarts) {
            this(podRestarts, null);
        }
    }

    /**
     * The launcher stops each broker once, one after the other, and starts it again, as a rolling upgrade does.
     *
     * @param startSeconds when the first broker stops, in seconds after the measurement starts
     * @param intervalSeconds the shortest time from a broker's stop to the next one's, which also waits until every
     *                        application receives from every partition or segment again, except those that join later
     * @param stopTimeoutSeconds how long a broker may take to stop before it is killed, which fails the run; 90 by
     *                           default, more than the broker's own {@code brokerShutdownTimeoutMs}
     * @param kill whether each broker's process is killed instead of stopped, as in a crash, and started again only
     *             when every application, except those that join later, receives from every partition or segment
     *             without it
     * @param newTopics whether the launcher creates an empty topic when the measurement starts, and one after each
     *                  restart, and measures how long it takes until every pod has a consumer on it. Needs applications
     *                  that subscribe by a pattern or by the namespace
     */
    public record BrokerRestarts(int startSeconds, int intervalSeconds, Integer stopTimeoutSeconds, boolean kill,
                                 boolean newTopics) {
        public BrokerRestarts {
            if (stopTimeoutSeconds == null) {
                stopTimeoutSeconds = 90;
            }
        }

        public BrokerRestarts(int startSeconds, int intervalSeconds, Integer stopTimeoutSeconds) {
            this(startSeconds, intervalSeconds, stopTimeoutSeconds, false, false);
        }
    }

    /**
     * The gateways schedule each measured message's delivery a random delay ahead, as a command service schedules
     * commands for the devices' maintenance windows: the broker keeps the messages back until then, in its delayed
     * delivery tracker. The applications record how late each measured message arrives after its delivery time,
     * instead of after its publishing, and count the messages that arrive early.
     *
     * @param minDelayMillis the shortest delay
     * @param maxDelayMillis the longest delay; 0 for none
     * @param earlyToleranceMillis how early a message may arrive without counting as early, 1,000 by default: a broker
     *                             without {@code isDelayedDeliveryDeliverAtTimeStrict} delivers messages up to its
     *                             {@code delayedDeliveryTickTimeMillis}, 1,000 by default, before their time
     */
    public record ScheduledDelivery(int minDelayMillis, int maxDelayMillis, Integer earlyToleranceMillis) {
        static final ScheduledDelivery NONE = new ScheduledDelivery(0, 0, null);
        /** The message property with the message's delivery time, in epoch milliseconds. */
        public static final String DELIVER_AT_PROPERTY = "deliverAt";

        public ScheduledDelivery {
            if (earlyToleranceMillis == null) {
                earlyToleranceMillis = 1000;
            }
        }

        public boolean enabled() {
            return maxDelayMillis > 0;
        }
    }

    /**
     * The applications fail to process some messages, as a worker does when a downstream service fails, and retry
     * them; the messages that they can never process, such as malformed ones, go to a dead letter topic after the
     * retries, which each application also consumes. Which attempts fail depends only on the message and the
     * attempt, so that a check after the run knows which messages are dead letters.
     *
     * @param fraction the fraction of the messages whose first and second attempts fail, as a downstream service
     *                 that fails now and then: such a message succeeds by its third attempt
     * @param poisonFraction the fraction of the messages that fail at every attempt, which end in the dead letter
     *                       topic
     * @param retry how a failed message is retried: {@code negativeAck}, the default, which the broker redelivers
     *              after the retry delay, or {@code retryTopic}, which the consumer republishes to the application's
     *              retry topic with a delivery delay, as {@code reconsumeLater} does
     * @param retryDelayMillis the delay before a failed message's next attempt, 1,000 by default
     * @param maxRedeliveries the redeliveries or republications after which a failed message goes to the dead letter
     *                        topic, at least 3, the default
     */
    public record ProcessingFailures(double fraction, double poisonFraction, String retry, Integer retryDelayMillis,
                                     Integer maxRedeliveries) {
        static final ProcessingFailures NONE = new ProcessingFailures(0, 0, null, null, null);
        /** The {@code retry} with negative acknowledgments, the default. */
        public static final String NEGATIVE_ACK = "negativeAck";
        /** The {@code retry} through the retry topic. */
        public static final String RETRY_TOPIC = "retryTopic";
        static final List<String> RETRIES = List.of(NEGATIVE_ACK, RETRY_TOPIC);
        // The attempts that a message of the fraction fails
        static final int TRANSIENT_FAILED_ATTEMPTS = 2;

        public ProcessingFailures {
            if (retry == null) {
                retry = NEGATIVE_ACK;
            }
            if (retryDelayMillis == null) {
                retryDelayMillis = 1000;
            }
            if (maxRedeliveries == null) {
                maxRedeliveries = 3;
            }
        }

        public boolean enabled() {
            return fraction > 0 || poisonFraction > 0;
        }

        boolean usesRetryTopic() {
            return enabled() && retriesThroughTopic();
        }

        public boolean retriesThroughTopic() {
            return RETRY_TOPIC.equals(retry);
        }

        /** Whether the message can never be processed. */
        public boolean poison(long deviceId, long sequence) {
            return poisonFraction > 0 && uniform(deviceId, sequence, -1) < poisonFraction;
        }

        /** Whether the attempt to process the message, the first being 0, fails. */
        public boolean fails(long deviceId, long sequence, int attempt) {
            return poison(deviceId, sequence) || attempt < TRANSIENT_FAILED_ATTEMPTS && fraction > 0
                    && uniform(deviceId, sequence, -2) < fraction;
        }

        // A number from 0 to 1 that depends only on its arguments: SplitMix64's finalizer of their combination
        private static double uniform(long deviceId, long sequence, int attempt) {
            long z = deviceId * 0x9E3779B97F4A7C15L + sequence * 0xC2B2AE3D27D4EB4FL + attempt * 0x165667B19E3779F9L;
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            z = z ^ (z >>> 31);
            return (z >>> 11) * 0x1.0p-53;
        }
    }

    /**
     * Each application restarts some of its pods periodically, which moves devices between the pods mid-stream.
     *
     * @param intervalSeconds how often each application restarts pods; 0 never
     * @param fraction the fraction of an application's pods that each restart replaces
     * @param startSeconds when the first restarts are, in seconds after the measurement starts, which needs a rate. The
     *                     restarts then follow a schedule until the measurement's planned end, of different pods in
     *                     each round and the same ones in every run, and an application that missed any of them fails
     *                     the run. Null to restart random pods from the applications' start on, without a check
     */
    public record PodRestarts(int intervalSeconds, double fraction, Integer startSeconds) {
        static final PodRestarts NONE = new PodRestarts(0, 0);

        public PodRestarts(int intervalSeconds, double fraction) {
            this(intervalSeconds, fraction, null);
        }

        boolean enabled() {
            return intervalSeconds > 0 && fraction > 0;
        }

        /** Whether the restarts count from the measurement's start. */
        boolean scheduled() {
            return enabled() && startSeconds != null;
        }

        /** How many of an application's pods each restart replaces. */
        int podsPerRestart(int podsPerApplication) {
            return Math.max(1, (int) Math.ceil(podsPerApplication * fraction));
        }
    }

    /**
     * One pod of each application, the same in every run, loses its connections without having closed its consumers, as
     * when its process is killed or its host is lost. The broker hears of the closed connections only.
     *
     * @param startSeconds when, in seconds after the measurement starts
     * @param reconnect whether the pod's client stays, and connects again by itself, as after a network fault. By
     *                  default the pod is gone until the end of the run
     */
    public record PodCrash(int startSeconds, boolean reconnect) {
    }

    /**
     * The first pod of the first application stops processing once, as one that hangs in a garbage collection, a
     * deadlock or a call to a slow database, and then goes on. Unlike {@link PodPauses}, its consumers aren't paused.
     *
     * @param startSeconds when it stops, in seconds after the measurement starts
     * @param seconds for how long
     */
    public record PodStall(int startSeconds, int seconds) {
    }

    /**
     * Each application pauses some of its pods periodically, as a pod stalled by a garbage collection, a slow
     * downstream or a debugger would: a paused pod's consumer stops asking for messages, so the broker holds back its
     * keys' messages, which a Key_Shared subscription keeps in its replay queue, until it resumes.
     *
     * @param intervalSeconds how often each application pauses pods; 0 never
     * @param fraction the fraction of an application's pods that each pause stops
     * @param pauseMillis how long the pods stay paused, shorter than the interval
     */
    public record PodPauses(int intervalSeconds, double fraction, int pauseMillis) {
        static final PodPauses NONE = new PodPauses(0, 0, 0);

        boolean enabled() {
            return intervalSeconds > 0 && fraction > 0 && pauseMillis > 0;
        }
    }

    /** A scenario without TLS and authentication. */
    public IotScenario(String serviceUrl, Warmup warmup, Measurement measurement, int rate, Payload payload,
                       Devices devices, Gateways gateways, Topics topics, Applications applications,
                       Behaviors behaviors, int timeoutSeconds) {
        this(serviceUrl, warmup, measurement, rate, payload, devices, gateways, topics, applications, behaviors,
                timeoutSeconds, null, null);
    }

    public IotScenario {
        warmup = warmup != null ? warmup : Warmup.NONE;
        behaviors = behaviors != null ? behaviors : Behaviors.NONE;
        if (measurement == null) {
            throw new IllegalArgumentException("The IoT scenario needs measurement");
        }
        int durationSeconds = measurement.seconds();
        long numberOfMessages = measurement.messages();
        int warmupSeconds = warmup.seconds();
        long warmupMessages = warmup.messages();
        int warmupRounds = warmup.rounds();
        int warmupRoundDelaySeconds = warmup.roundDelaySeconds();
        if (payload == null || devices == null || gateways == null || gateways.producer() == null || topics == null
                || applications == null || applications.client() == null) {
            throw new IllegalArgumentException("The IoT scenario needs payload, devices, gateways with producer, "
                    + "topics and applications with client");
        }
        if (serviceUrl == null || serviceUrl.isBlank() || topics.prefix() == null || topics.prefix().isBlank()
                || applications.subscriptionPrefix() == null || applications.subscriptionPrefix().isBlank()) {
            throw new IllegalArgumentException("Service URL, topic prefix and subscription prefix are required");
        }
        long warmupRuntimeSeconds = warmupSeconds;
        if (warmupMessages > 0 && rate > 0) {
            warmupRuntimeSeconds = Math.floorDiv(warmupMessages, rate)
                    + (warmupMessages % rate == 0 ? 0 : 1);
        }
        long minimumRuntimeSeconds = Math.addExact(durationSeconds,
                Math.addExact(Math.multiplyExact(warmupRuntimeSeconds, warmupRounds),
                        Math.multiplyExact((long) warmupRoundDelaySeconds, warmupRounds)));
        Producer producer = gateways.producer();
        Client client = applications.client();
        PodRestarts podRestarts = behaviors.podRestarts();
        PodPauses podPauses = behaviors.podPauses();
        require(durationSeconds >= 1, "measurement.seconds must be at least 1");
        require(warmupSeconds >= 0 && warmupMessages >= 0 && warmupRoundDelaySeconds >= 0,
                "warmup.seconds, warmup.messages and warmup.roundDelaySeconds must not be negative");
        require(warmupRounds >= 1, "warmup.rounds must be at least 1");
        require(warmupSeconds == 0 || warmupMessages == 0, "Set warmup.seconds or warmup.messages, not both");
        require(warmupSeconds == 0 || rate > 0, "warmup.seconds needs a rate; without one, set warmup.messages");
        require(rate >= 0 && numberOfMessages >= 0, "rate and measurement.messages must not be negative");
        require(rate > 0 || numberOfMessages > 0, "Without a rate, set measurement.messages");
        require(payload.size() >= TelemetryMessage.HEADER_BYTES,
                "payload.size must be at least " + TelemetryMessage.HEADER_BYTES + " bytes, the message header");
        require(devices.count() >= 1 && gateways.count() >= 1 && topics.count() >= 1 && applications.count() >= 1
                        && applications.podsPerApplication() >= 1,
                "devices.count, gateways.count, topics.count, applications.count and "
                        + "applications.podsPerApplication must be at least 1");
        require(Devices.KEY_TYPES.contains(devices.keyType()),
                "devices.keyType must be one of " + Devices.KEY_TYPES + ", not " + devices.keyType());
        require(producer.ioThreads() >= 1 && producer.listenerThreads() >= 1 && client.ioThreads() >= 1
                        && client.listenerThreads() >= 1,
                "The gateways' and the applications' ioThreads and listenerThreads must be at least 1");
        require(producer.maxOutstanding() >= 1, "gateways.producer.maxOutstanding must be at least 1");
        require(applications.joinSeconds().isEmpty() || applications.joinSeconds().size() == applications.count(),
                "applications.joinSeconds must have a value for each of the " + applications.count()
                        + " applications, or none");
        // the joins count from the measurement's start, after the warmup
        long warmupTotalSeconds = minimumRuntimeSeconds - durationSeconds;
        require(applications.joinSeconds().stream().allMatch(seconds -> seconds != null && seconds >= 0
                        && warmupTotalSeconds + seconds < timeoutSeconds),
                "applications.joinSeconds must be at least 0 with no null value, and the warmup ("
                        + warmupTotalSeconds + " s) and the latest join must be within timeoutSeconds");
        require(applications.caughtUpLatencyMillis() >= 1, "applications.caughtUpLatencyMillis must be at least 1");
        // as messageCount() counts them, which the fields aren't assigned for yet
        long totalMessages = (warmupMessages > 0 ? warmupMessages : (long) warmupSeconds * rate) * warmupRounds
                + (numberOfMessages > 0 ? numberOfMessages : (long) durationSeconds * rate);
        require(applications.skipMessages().isEmpty() || applications.skipMessages().size() == applications.count(),
                "applications.skipMessages must have a value for each of the " + applications.count()
                        + " applications, or none");
        for (int index = 0; index < applications.skipMessages().size(); index++) {
            Long skipped = applications.skipMessages().get(index);
            require(skipped != null && skipped >= 0, "applications.skipMessages must be at least 0 with no null value");
            // An application that receives from the start can't skip what it may already have received
            require(skipped == 0 || !applications.joinSeconds().isEmpty() && applications.joinSeconds().get(index) > 0,
                    "applications.skipMessages: only an application that joins later, with joinSeconds above 0,"
                            + " can skip messages, not application " + index);
            require(skipped == 0 || Math.multiplyExact(skipped, (long) topics.count()) < totalMessages,
                    "applications.skipMessages must leave messages to receive: application " + index + " skips "
                            + skipped + " of each of the " + topics.count()
                            + " topics");
        }
        // The launcher skips entries, which are the messages only when the gateways don't batch
        require(applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        || !producer.batchingEnabled(),
                "applications.skipMessages needs gateways.producer.batchingEnabled: false, since the launcher skips"
                        + " entries");
        require(applications.resetToMillis().isEmpty()
                        || applications.resetToMillis().size() == applications.count(),
                "applications.resetToMillis must have a value for each of the " + applications.count()
                        + " applications, or none");
        for (int index = 0; index < applications.resetToMillis().size(); index++) {
            Long resetTo = applications.resetToMillis().get(index);
            require(resetTo != null && resetTo >= -1,
                    "applications.resetToMillis must be -1 for none, or at least 0, with no null value");
            require(resetTo == -1 || !applications.joinSeconds().isEmpty() && applications.joinSeconds().get(index) > 0,
                    "applications.resetToMillis: only an application that joins later, with joinSeconds above 0,"
                            + " can reset its subscription, not application " + index);
            require(resetTo == -1 || applications.skipMessages().isEmpty()
                            || applications.skipMessages().get(index) == null
                            || applications.skipMessages().get(index) == 0,
                    "applications.resetToMillis: application " + index + " can't also skip messages");
        }
        // The applications expect as many messages as the backlog has, which counts messages only without batching
        require(applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1)
                        || !producer.batchingEnabled(),
                "applications.resetToMillis needs gateways.producer.batchingEnabled: false");
        require(!applications.unloadBeforeJoin() || applications.joinSeconds().stream()
                        .anyMatch(seconds -> seconds != null && seconds > 0),
                "applications.unloadBeforeJoin needs an application that joins later, with joinSeconds above 0");
        requireClients(topics, devices, gateways, applications);
        AcknowledgmentBatch batch = applications.acknowledgmentBatch();
        require(batch == null || batch.mode() != null && AcknowledgmentBatch.MODES.contains(batch.mode())
                        && batch.messages() >= 1 && batch.maxMillis() >= 1 && batch.timeoutSeconds() >= 1,
                "applications.acknowledgmentBatch needs a mode, one of " + AcknowledgmentBatch.MODES
                        + ", and messages, maxMillis and timeoutSeconds of at least 1");
        require(batch == null || !batch.transactional() || batch.transactionClient(),
                "applications.acknowledgmentBatch.mode transaction needs transactionClient");
        // Each pod that joins takes segments over from pods that may have a transaction open, and can get messages that
        // the transaction has acknowledged
        require(batch == null || !batch.transactional()
                        || applications.joinSeconds().stream().allMatch(seconds -> seconds == 0),
                "applications.acknowledgmentBatch.mode transaction doesn't support applications.joinSeconds above 0");
        // A pod that closes with an uncommitted batch gets its messages delivered again, which the run counts as a
        // failure
        require(batch == null || Applications.STREAM_CONSUMER.equals(applications.scalableConsumer())
                        && !podRestarts.enabled(),
                "applications.acknowledgmentBatch needs applications.scalableConsumer stream, and doesn't support"
                        + " behaviors.podRestarts");
        // The gateways wait for the other applications' commits of the warmup before they send the measured messages.
        // An application that joins later has both in its backlog, and a batch of it could too
        require(batch == null || warmupSeconds == 0 && warmupMessages == 0
                        || applications.joinSeconds().stream().allMatch(seconds -> seconds == 0),
                "applications.acknowledgmentBatch doesn't support a warmup together with applications.joinSeconds above"
                        + " 0");
        if (producer.transactions() != null) {
            requireSendTransactions(producer, topics, devices, applications, podRestarts);
            int groupMessages = producer.transactions().messages();
            long roundMessages = warmupMessages > 0 ? warmupMessages : (long) warmupSeconds * rate;
            long measuredMessages = numberOfMessages > 0 ? numberOfMessages : (long) durationSeconds * rate;
            require(roundMessages % groupMessages == 0 && measuredMessages % groupMessages == 0,
                    "gateways.producer.transactions.messages must divide the messages of a warmup round, "
                            + roundMessages + ", and of the measurement, " + measuredMessages);
        }
        require(applications.drainCheckSeconds() == null || applications.drainCheckSeconds() >= 1 && batch == null
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode())
                        && !behaviors.processingFailures().usesRetryTopic()
                        && (!topics.subscribedByPattern() || topics.partitioned()),
                "applications.drainCheckSeconds must be at least 1, needs applications.mode subscription, and doesn't"
                        + " support topics.patternDiscoverySeconds without topics.partitions,"
                        + " behaviors.processingFailures.retry retryTopic or"
                        + " applications.acknowledgmentBatch, which has a check of its own");
        require(!applications.failOnRepublishedDuplicates()
                        || Applications.SUBSCRIPTION_MODE.equals(applications.mode())
                        && !behaviors.processingFailures().usesRetryTopic(),
                "applications.failOnRepublishedDuplicates needs applications.mode subscription, and doesn't support"
                        + " behaviors.processingFailures.retry retryTopic, which publishes a message again");
        require(applications.lateReceiveRate() == null || applications.lateReceiveRate() >= 1
                        && (topics.scalable() != null || topics.partitioned()
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode())
                        && List.of("Shared", "Failover").contains(applications.subscriptionType())
                        && !podRestarts.enabled() && behaviors.podCrash() == null) && batch == null
                        && applications.joinSeconds().stream().anyMatch(seconds -> seconds > 0),
                "applications.lateReceiveRate must be at least 1, needs topics.scalable, or topics.partitions with"
                        + " Shared or Failover subscriptions and without behaviors.podRestarts and podCrash, and an"
                        + " application with applications.joinSeconds above 0, and doesn't support"
                        + " applications.acknowledgmentBatch");
        require(applications.lateReceiverQueueSize() == null || applications.lateReceiverQueueSize() >= 1
                        && !Applications.STREAM_CONSUMER.equals(applications.scalableConsumer())
                        && applications.joinSeconds().stream().anyMatch(seconds -> seconds > 0),
                "applications.lateReceiverQueueSize must be at least 1, needs an application with"
                        + " applications.joinSeconds above 0, and isn't a setting of applications.scalableConsumer"
                        + " stream");
        if (topics.scalable() != null) {
            require(gateways.clientCount() != null && applications.clientCount() != null,
                    "topics.scalable needs gateways.clientCount and applications.clientCount, since the V5 clients"
                            + " can't share threads");
            requireScalable(topics, devices, producer, applications, behaviors);
        } else {
            require(!topics.prefix().startsWith(Topics.SCALABLE_DOMAIN),
                    "topics.prefix " + topics.prefix() + " names scalable topics, which need topics.scalable");
            require(applications.scalableConsumer() == null,
                    "applications.scalableConsumer needs topics.scalable");
            require(applications.receiveThreads() == 1,
                    "applications.receiveThreads needs topics.scalable; client.listenerThreads sets the threads that"
                            + " process the messages of the other topics");
        }
        require(applications.acknowledgment() == null
                        || Applications.ACKNOWLEDGMENTS.contains(applications.acknowledgment()),
                "applications.acknowledgment must be one of " + Applications.ACKNOWLEDGMENTS + ", not "
                        + applications.acknowledgment());
        // Only a subscription with one consumer per topic can acknowledge everything before a message
        require(!applications.acknowledgesCumulatively()
                        || SubscriptionType.Failover.name().equals(applications.subscriptionType())
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode()),
                "applications.acknowledgment cumulative needs applications.subscriptionType Failover and mode"
                        + " subscription");
        require(topics.scalable() != null || Applications.SUBSCRIPTION_TYPES.stream()
                        .anyMatch(type -> type.name().equals(applications.subscriptionType())),
                "applications.subscriptionType must be one of " + Applications.SUBSCRIPTION_TYPES + ", not "
                        + applications.subscriptionType());
        // An application that skips messages or resets its subscription expects each device's messages from the first
        // one that it receives, which is the device's first one only when the subscription keeps the device's order
        require(!SubscriptionType.Shared.name().equals(applications.subscriptionType())
                        || applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        && applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1),
                "applications.skipMessages and applications.resetToMillis need a subscription type that keeps each"
                        + " device's order, not Shared");
        ScheduledDelivery scheduled = behaviors.scheduledDelivery();
        long scheduledDelaySeconds = (scheduled.maxDelayMillis() + 999L) / 1000;
        require(!scheduled.enabled() || timeoutSeconds >= minimumRuntimeSeconds + scheduledDelaySeconds,
                String.format(Locale.ROOT, "timeoutSeconds is %d, but the last scheduled message is delivered %d s"
                        + " after the warmup and the measurement, which take %d s, so set timeoutSeconds to at"
                        + " least %d", timeoutSeconds, scheduledDelaySeconds, minimumRuntimeSeconds,
                        minimumRuntimeSeconds + scheduledDelaySeconds));
        require(scheduled.minDelayMillis() >= 0 && scheduled.maxDelayMillis() >= scheduled.minDelayMillis()
                        && scheduled.earlyToleranceMillis() >= 0,
                "behaviors.scheduledDelivery needs 0 <= minDelayMillis <= maxDelayMillis and earlyToleranceMillis of"
                        + " at least 0");
        // The broker delivers delayed messages only to Shared and Key_Shared subscriptions, and the delays deliver a
        // device's messages out of order
        require(!scheduled.enabled() || SubscriptionType.Shared.name().equals(applications.subscriptionType())
                        && !applications.readsCompacted(),
                "behaviors.scheduledDelivery needs applications.subscriptionType Shared and mode subscription");
        ProcessingFailures failures = behaviors.processingFailures();
        require(failures.fraction() >= 0 && failures.fraction() < 1 && failures.poisonFraction() >= 0
                        && failures.poisonFraction() < 1,
                "behaviors.processingFailures.fraction and poisonFraction must be from 0 to below 1");
        require(ProcessingFailures.RETRIES.contains(failures.retry()),
                "behaviors.processingFailures.retry must be one of " + ProcessingFailures.RETRIES + ", not "
                        + failures.retry());
        require(failures.retryDelayMillis() >= 0
                        && failures.maxRedeliveries() > ProcessingFailures.TRANSIENT_FAILED_ATTEMPTS,
                "behaviors.processingFailures.retryDelayMillis must not be negative, and maxRedeliveries must be at"
                        + " least " + (ProcessingFailures.TRANSIENT_FAILED_ATTEMPTS + 1));
        // A redelivery for any other reason, of a restarted or paused pod's messages or of a nacked message's
        // batch, counts as an attempt for the broker, which would dead-letter a message that hasn't failed enough
        require(!failures.enabled() || failures.retriesThroughTopic()
                        || !podRestarts.enabled() && !podPauses.enabled() && !producer.batchingEnabled(),
                "behaviors.processingFailures.retry negativeAck needs no podRestarts or podPauses and"
                        + " gateways.producer.batchingEnabled: false; retryTopic counts only the retries");
        // Retries deliver a device's messages out of order, and a pod that reads compacted doesn't process them. A late
        // application's catch-up counts the topics that it receives from, which the retry topic would be one of
        require(!failures.enabled() || (topics.scalable() != null
                        || SubscriptionType.Shared.name().equals(applications.subscriptionType()))
                        && !applications.readsCompacted()
                        && applications.joinSeconds().stream().allMatch(seconds -> seconds == null || seconds == 0),
                "behaviors.processingFailures needs applications.subscriptionType Shared and mode subscription, and"
                        + " doesn't support applications.joinSeconds");
        require(Applications.MODES.contains(applications.mode()),
                "applications.mode must be one of " + Applications.MODES + ", not " + applications.mode());
        // A pod that reads compacted rebuilds the latest state from the start at any time, and has no subscription
        // to prepare or to pause
        require(!applications.readsCompacted() || applications.joinSeconds().stream()
                        .allMatch(seconds -> seconds == null || seconds == 0)
                        && applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        && applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1)
                        && !applications.unloadBeforeJoin() && !podPauses.enabled() && warmupMessages == 0,
                "applications.mode compactedReaders doesn't support joinSeconds, skipMessages, resetToMillis,"
                        + " unloadBeforeJoin, behaviors.podPauses or warmup.messages");
        // Only a device's latest sequence is checked, which a redelivery of an older message would make fall
        require(!Applications.LATEST_STATE_MODE.equals(applications.mode())
                        || !SubscriptionType.Shared.name().equals(applications.subscriptionType())
                        && !podRestarts.enabled() && !failures.enabled() && !scheduled.enabled()
                        && applications.joinSeconds().stream().allMatch(seconds -> seconds == null || seconds == 0)
                        && applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        && applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1)
                        && !applications.unloadBeforeJoin() && warmupMessages == 0,
                "applications.mode latestState needs a subscription type that keeps each device's order, and doesn't"
                        + " support behaviors.podRestarts, processingFailures or scheduledDelivery, joinSeconds,"
                        + " skipMessages, resetToMillis, unloadBeforeJoin or warmup.messages");
        // The gateways wait for the warmup's every message, which a paused pod's expired messages would never be
        require(!Applications.LATEST_STATE_MODE.equals(applications.mode()) || !podPauses.enabled()
                        || minimumRuntimeSeconds - durationSeconds
                        < podPauses.intervalSeconds() - podPauses.pauseMillis() / 1000L,
                "applications.mode latestState with behaviors.podPauses needs the warmup to end before the first"
                        + " pause, intervalSeconds - pauseMillis after the start");
        require(topics.partitions() >= 0, "topics.partitions must not be negative");
        // A pattern subscription creates its subscription on a topic when it discovers it, and the client subscribes
        // to the retry topic only with the topics' names
        require(!topics.subscribedByPattern() || topics.patternDiscoverySeconds() >= 1
                        && !applications.readsCompacted() && !behaviors.processingFailures().enabled()
                        && applications.joinSeconds().stream().allMatch(seconds -> seconds == null || seconds == 0)
                        && !topics.prefix().matches(".*[.*+?^$|()\\[\\]{}\\\\].*"),
                "topics.patternDiscoverySeconds must be at least 1, needs a topics.prefix without regular expression"
                        + " characters, and doesn't support"
                        + " applications.mode compactedReaders, applications.joinSeconds or"
                        + " behaviors.processingFailures");
        require(!topics.partitioned() || !topics.prefix().startsWith("non-persistent://")
                        || !topics.subscribedByPattern()
                        && applications.joinSeconds().stream().allMatch(seconds -> seconds == null || seconds == 0),
                "topics.partitions with applications.joinSeconds or topics.patternDiscoverySeconds needs persistent"
                        + " topics, which keep a backlog, and which a pattern finds");
        // The launcher prepares a join with each topic's stats, which a partitioned topic keeps per partition
        require(!topics.partitioned() || !applications.unloadBeforeJoin()
                        && applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        && applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1),
                "topics.partitions doesn't support applications.skipMessages, unloadBeforeJoin or resetToMillis");
        require(producer.chunkMaxMessageSizeBytes() == null
                        || producer.chunkMaxMessageSizeBytes() >= 1024 && !producer.batchingEnabled(),
                "gateways.producer.chunkMaxMessageSizeBytes must be at least 1024, and needs batchingEnabled: false");
        // Shared delivers a message's chunks to any consumer, which can't put them together
        require(producer.chunkMaxMessageSizeBytes() == null
                        || !SubscriptionType.Shared.name().equals(applications.subscriptionType()),
                "gateways.producer.chunkMaxMessageSizeBytes needs a subscription type other than Shared");
        // Compaction keeps a key's last entry, which is a chunked message's last chunk
        require(producer.chunkMaxMessageSizeBytes() == null || !applications.readsCompacted(),
                "gateways.producer.chunkMaxMessageSizeBytes doesn't support applications.mode compactedReaders");
        require(client.receiverQueueSize() == null || client.receiverQueueSize() >= 1,
                "applications.client.receiverQueueSize must be at least 1");
        require(producer.precreateConcurrency() >= 1, "gateways.producer.precreateConcurrency must be at least 1");
        // A thread without a gateway, or one that never gets a message, would only seem to send
        require(producer.sendThreads() >= 1 && producer.sendThreads() <= Math.min(gateways.count(),
                        Math.min(producer.maxOutstanding(), devices.count())),
                "gateways.producer.sendThreads must be at least 1 and at most gateways.count, devices.count and "
                        + "gateways.producer.maxOutstanding");
        require(producer.batchingMaxPublishDelayMillis() == null || producer.batchingMaxPublishDelayMillis() >= 1,
                "gateways.producer.batchingMaxPublishDelayMillis must be at least 1");
        if (timeoutSeconds < minimumRuntimeSeconds) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "Invalid IoT scenario: timeoutSeconds is %d,"
                            + " but the workload needs %d s: %d s of warmup (%d round(s) of %d s%s) and %d s of"
                            + " measurement%s. The applications stop waiting at the timeout, so set timeoutSeconds to"
                            + " at least %d, and better about %d, which leaves room for startup and for the"
                            + " applications to catch up.",
                    timeoutSeconds, minimumRuntimeSeconds, warmupTotalSeconds, warmupRounds, warmupRuntimeSeconds,
                    warmupRoundDelaySeconds > 0 ? String.format(Locale.ROOT, " and a %d s delay after each",
                            warmupRoundDelaySeconds) : "",
                    durationSeconds, rate > 0 ? String.format(Locale.ROOT, " at %,d msg/s", rate) : "",
                    minimumRuntimeSeconds, minimumRuntimeSeconds + Math.max(100, minimumRuntimeSeconds / 5)));
        }
        require(podRestarts.intervalSeconds() >= 0 && podRestarts.fraction() >= 0 && podRestarts.fraction() <= 1,
                "behaviors.podRestarts.intervalSeconds must not be negative, and fraction must be from 0 to 1");
        require(applications.deliveryGapMillis() == null || applications.deliveryGapMillis() >= 1
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode()),
                "applications.deliveryGapMillis must be at least 1, and needs applications.mode subscription");
        // The latency log records higher latencies as its maximum
        long maxLatencyMillis = TimeUnit.MICROSECONDS.toMillis(PerformanceTool.MAX_LATENCY_MICROS);
        require(applications.slowMessageMillis() == null || applications.slowMessageMillis() >= 1
                        && applications.slowMessageMillis() <= maxLatencyMillis
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode()),
                "applications.slowMessageMillis must be between 1 and " + maxLatencyMillis
                        + ", and needs applications.mode subscription");
        int latestJoinSeconds = applications.joinSeconds().stream().mapToInt(Integer::intValue).max().orElse(0);
        require(podRestarts.startSeconds() == null || podRestarts.enabled()
                        && podRestarts.startSeconds() >= latestJoinSeconds
                        && podRestarts.startSeconds() < plannedSeconds(measurement, rate)
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode()),
                "behaviors.podRestarts.startSeconds needs intervalSeconds and fraction, a rate, applications.mode"
                        + " subscription, and a time from the latest of applications.joinSeconds to before the"
                        + " measurement's end, " + plannedSeconds(measurement, rate) + " s");
        if (podRestarts.scheduled()) {
            // A round's pods restart one after the other, in up to about 1 s each
            long neededSeconds = Math.max(MIN_RESTART_ROUND_SECONDS,
                    podRestarts.podsPerRestart(applications.podsPerApplication()));
            require(podRestarts.intervalSeconds() >= neededSeconds, String.format(Locale.ROOT,
                    "behaviors.podRestarts.intervalSeconds is %d, but with startSeconds it must be at least %d, which"
                            + " a round needs for its pods", podRestarts.intervalSeconds(), neededSeconds));
            long lastSeconds = podRestarts.startSeconds() + (scheduledRestartRounds(podRestarts, measurement, rate)
                    - 1L) * podRestarts.intervalSeconds();
            long leftMillis = plannedMeasurementMillis(measurement, rate) - TimeUnit.SECONDS.toMillis(lastSeconds);
            require(leftMillis >= TimeUnit.SECONDS.toMillis(neededSeconds), String.format(Locale.ROOT,
                    "behaviors.podRestarts has its last round %d s after the measurement starts, %.3f s before its end,"
                            + " but the round needs %d s, so change the measurement's length, startSeconds or"
                            + " intervalSeconds", lastSeconds, leftMillis / 1000.0, neededSeconds));
        }
        require(!podRestarts.scheduled() && behaviors.podCrash() == null
                        || applications.resetToMillis().stream().noneMatch(resetTo -> resetTo != null && resetTo >= 0),
                "behaviors.podRestarts.startSeconds and podCrash don't support applications.resetToMillis, with which"
                        + " the applications join after the gateways have finished");
        PodCrash crash = behaviors.podCrash();
        // The pod's client goes down with it, which the other pods mustn't use
        require(crash == null || applications.clientCount() != null
                        && applications.clientCount() == applications.count() * applications.podsPerApplication()
                        && applications.podsPerApplication() >= 2,
                "behaviors.podCrash needs at least 2 pods for each application, and an applications.clientCount of a"
                        + " client for each pod, " + applications.count() * applications.podsPerApplication());
        require(crash == null || applications.deliveryGapMillis() != null && !podRestarts.enabled()
                        && !podPauses.enabled() && !behaviors.processingFailures().enabled() && batch == null
                        && producer.transactions() == null,
                "behaviors.podCrash needs applications.deliveryGapMillis, and doesn't support behaviors.podRestarts,"
                        + " podPauses and processingFailures, applications.acknowledgmentBatch or"
                        + " gateways.producer.transactions");
        Splits splits = topics.scalable() != null ? topics.scalable().splits() : null;
        require(splits == null || !topics.scalable().autoScale() && splits.startSeconds() >= 0 && splits.rounds() >= 1
                        && (splits.segmentsPerTopic() == null || splits.segmentsPerTopic() >= 1)
                        && (splits.rounds() == 1 || splits.intervalSeconds() >= 1)
                        && (splits.mergeAfterSeconds() == null || splits.mergeAfterSeconds() >= 1
                        && (splits.rounds() == 1 || splits.mergeAfterSeconds() < splits.intervalSeconds()))
                        && splits.lastSeconds() < plannedSeconds(measurement, rate)
                        && producer.transactions() == null && batch == null,
                "topics.scalable.splits needs autoScale false, a rate, segmentsPerTopic and rounds of at least 1, an"
                        + " intervalSeconds of at least 1 with several rounds, a mergeAfterSeconds, if set, of at"
                        + " least 1 and below intervalSeconds, and a last round, with its merges, before the"
                        + " measurement's end, " + plannedSeconds(measurement, rate) + " s. It doesn't support"
                        + " applications.acknowledgmentBatch or gateways.producer.transactions");
        require(crash == null || crash.startSeconds() >= latestJoinSeconds
                        && crash.startSeconds() < plannedSeconds(measurement, rate),
                "behaviors.podCrash.startSeconds needs a rate, and a time from the latest of applications.joinSeconds"
                        + " to before the measurement's end, " + plannedSeconds(measurement, rate) + " s");
        PodStall podStall = behaviors.podStall();
        require(podStall == null || podStall.startSeconds() >= 1 && podStall.seconds() >= 1
                        && (long) podStall.startSeconds() + podStall.seconds() < plannedSeconds(measurement, rate)
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode()) && latestJoinSeconds == 0
                        && applications.clientCount() != null && applications.clientCount()
                        == applications.count() * applications.podsPerApplication()
                        && !podRestarts.enabled() && !podPauses.enabled() && crash == null
                        && behaviors.brokerRestarts() == null && !behaviors.scheduledDelivery().enabled()
                        && !behaviors.processingFailures().enabled() && batch == null
                        && producer.transactions() == null,
                "behaviors.podStall needs a rate, startSeconds and seconds of at least 1 that end before the"
                        + " measurement, " + plannedSeconds(measurement, rate) + " s, and an applications.clientCount"
                        + " of a client for each pod, "
                        + applications.count() * applications.podsPerApplication() + ". It doesn't support other"
                        + " modes than subscription, applications.joinSeconds and acknowledgmentBatch,"
                        + " gateways.producer.transactions, or other behaviors");
        BrokerRestarts brokerRestarts = behaviors.brokerRestarts();
        require(brokerRestarts == null || brokerRestarts.startSeconds() >= 1 && brokerRestarts.intervalSeconds() >= 1
                        && brokerRestarts.stopTimeoutSeconds() >= 1
                        && brokerRestarts.startSeconds() < plannedSeconds(measurement, rate),
                "behaviors.brokerRestarts needs a rate, an intervalSeconds and stopTimeoutSeconds of at least 1, and a"
                        + " startSeconds from 1 to before the measurement's end, " + plannedSeconds(measurement, rate)
                        + " s");
        require(brokerRestarts == null || (topics.partitioned() || topics.scalable() != null
                        && !topics.scalable().autoScale() && splits == null)
                        && applications.drainCheckSeconds() != null
                        && Applications.SUBSCRIPTION_MODE.equals(applications.mode())
                        && (topics.scalable() != null
                        || List.of("Shared", "Failover").contains(applications.subscriptionType()))
                        && !podRestarts.enabled()
                        && crash == null && !podPauses.enabled() && !behaviors.processingFailures().enabled()
                        && !behaviors.scheduledDelivery().enabled() && producer.transactions() == null
                        && batch == null,
                "behaviors.brokerRestarts needs topics.partitions with Shared or Failover subscriptions, or"
                        + " topics.scalable without autoScale and splits, and applications.drainCheckSeconds. It"
                        + " doesn't support"
                        + " acknowledgmentBatch, other modes than subscription, gateways.producer.transactions or"
                        + " other behaviors");
        require(brokerRestarts == null || latestJoinSeconds == 0 || latestJoinSeconds < brokerRestarts.startSeconds()
                        && applications.joinSeconds().stream().anyMatch(seconds -> seconds == 0),
                "behaviors.brokerRestarts with applications.joinSeconds needs an application that is there from the"
                        + " start, which tells when a restart is over, and a startSeconds after the last one joins");
        // A broker that doesn't lead a topic's controller can refuse a stream consumer's first subscribe. The client
        // doesn't repeat it, which ends the application at its start
        require(brokerRestarts == null || !Applications.STREAM_CONSUMER.equals(applications.scalableConsumer())
                        || IntStream.range(0, applications.count()).filter(i -> applications.joinSeconds().isEmpty()
                        || applications.joinSeconds().get(i) == 0).count() <= 1,
                "behaviors.brokerRestarts supports only one application of stream consumers from the start:"
                        + " several that subscribe to new topics at once can be refused");
        require(brokerRestarts == null || !brokerRestarts.newTopics() || topics.subscribedByPattern()
                        || topics.scalable() != null && topics.scalable().byNamespace() && latestJoinSeconds == 0,
                "behaviors.brokerRestarts.newTopics needs topics.patternDiscoverySeconds or"
                        + " topics.scalable.byNamespace, and doesn't support applications.joinSeconds");
        // The new topics are like the others, and the stats have one time for all of a consumer's segments
        require(brokerRestarts == null || !brokerRestarts.newTopics()
                        || (topics.scalable() != null ? topics.scalable().initialSegments() : topics.partitions()) == 1,
                "behaviors.brokerRestarts.newTopics needs topics of one segment or partition");
        require(topics.namespaceBundles() == null || topics.namespaceBundles() >= 1,
                "topics.namespaceBundles must be at least 1");
        require(podPauses.intervalSeconds() >= 0 && podPauses.fraction() >= 0 && podPauses.fraction() <= 1
                        && podPauses.pauseMillis() >= 0,
                "behaviors.podPauses.intervalSeconds and pauseMillis must not be negative, and fraction must be from 0"
                        + " to 1");
        require(!podPauses.enabled()
                        || podPauses.pauseMillis() < TimeUnit.SECONDS.toMillis(podPauses.intervalSeconds()),
                "behaviors.podPauses.pauseMillis must be shorter than intervalSeconds");
    }

    // The settings of clients that the gateways or the pods share, each with threads and a memory limit of its own
    private static void requireClients(Topics topics, Devices devices, Gateways gateways,
                                       Applications applications) {
        require(gateways.clientCount() == null
                        || gateways.clientCount() >= 1 && gateways.clientCount() <= gateways.count(),
                "gateways.clientCount must be from 1 to gateways.count, " + gateways.count());
        long pods = (long) applications.count() * applications.podsPerApplication();
        require(applications.clientCount() == null
                        || applications.clientCount() >= 1 && applications.clientCount() <= pods,
                "applications.clientCount must be from 1 to the number of pods of all the applications, " + pods);
        // The clients that share their threads share a memory limit too, which has none
        Integer gatewayMemory = gateways.producer().memoryLimitMb();
        require(gatewayMemory == null || gatewayMemory >= 1 && gateways.clientCount() != null,
                "gateways.producer.memoryLimitMb must be at least 1, and needs gateways.clientCount");
        Client client = applications.client();
        require(client.memoryLimitMb() == null || client.memoryLimitMb() >= 1 && applications.clientCount() != null,
                "applications.client.memoryLimitMb must be at least 1, and needs applications.clientCount");
        require(client.acknowledgmentGroupMillis() == null || client.acknowledgmentGroupMillis() >= 0,
                "applications.client.acknowledgmentGroupMillis must not be negative");
        require(client.maxTotalReceiverQueueSize() == null || client.maxTotalReceiverQueueSize() >= 1,
                "applications.client.maxTotalReceiverQueueSize must be at least 1");
        // The client divides it by the partitions, and a partition's consumer without a queue receives nothing
        int maxTotalReceiverQueueSize = client.maxTotalReceiverQueueSize() != null
                ? client.maxTotalReceiverQueueSize() : Client.DEFAULT_MAX_TOTAL_RECEIVER_QUEUE_SIZE;
        require(!topics.partitioned() || maxTotalReceiverQueueSize >= topics.partitions(),
                "applications.client.maxTotalReceiverQueueSize must be at least topics.partitions, "
                        + topics.partitions() + ", not " + maxTotalReceiverQueueSize);
        String keyRouting = gateways.producer().keyRouting();
        require(keyRouting == null || Producer.SEGMENT_RANGES.equals(keyRouting),
                "gateways.producer.keyRouting must be " + Producer.SEGMENT_RANGES + " or unset, not " + keyRouting);
        require(keyRouting == null || topics.partitioned() && topics.partitions() <= Topics.MAX_SEGMENTS
                        && Devices.STRING_KEYS.equals(devices.keyType()),
                "gateways.producer.keyRouting needs topics.partitions, at most " + Topics.MAX_SEGMENTS
                        + ", and devices.keyType string");
    }

    private static void requireSendTransactions(Producer producer, Topics topics, Devices devices,
                                                Applications applications, PodRestarts podRestarts) {
        SendTransactions transactions = producer.transactions();
        require(transactions.mode() != null && SendTransactions.MODES.contains(transactions.mode())
                        && transactions.messages() >= 1 && transactions.timeoutSeconds() >= 1,
                "gateways.producer.transactions needs a mode, one of " + SendTransactions.MODES
                        + ", and messages and timeoutSeconds of at least 1");
        require(transactions.abortEvery() == 0 || transactions.abortEvery() > 0 && transactions.transactional(),
                "gateways.producer.transactions.abortEvery must be at least 0, and 0 in mode plain");
        // The applications know that they have every message by a marker at the end of each segment, which needs the
        // segments' order and the same segments during the whole run
        require(topics.scalable() != null && !topics.scalable().autoScale() && topics.count() == 1
                        && Applications.STREAM_CONSUMER.equals(applications.scalableConsumer()),
                "gateways.producer.transactions needs topics.count 1, topics.scalable without autoScale, and"
                        + " applications.scalableConsumer stream");
        require(applications.acknowledgmentBatch() == null && !podRestarts.enabled(),
                "gateways.producer.transactions doesn't support applications.acknowledgmentBatch and"
                        + " behaviors.podRestarts");
        // With more pods than segments, pods can share a segment, and one gets the marker before another its messages
        require(applications.podsPerApplication() <= topics.scalable().initialSegments(),
                "gateways.producer.transactions needs an applications.podsPerApplication of at most"
                        + " topics.scalable.initialSegments");
        // The threads draw free devices at random, so many of them have to be free
        long devicesInFlight = (long) producer.sendThreads()
                * (transactions.sameDevice() ? 1 : transactions.messages());
        require(devices.count() >= 2 * devicesInFlight,
                "gateways.producer.transactions needs a devices.count of at least " + 2 * devicesInFlight
                        + ", twice the devices of the groups that are sent at the same time");
    }

    // What the V5 client and the launcher support with scalable topics; the rest fails here rather than being ignored
    private static void requireScalable(Topics topics, Devices devices, Producer producer, Applications applications,
                                        Behaviors behaviors) {
        require(topics.scalable().initialSegments() >= 1
                        && topics.scalable().initialSegments() <= Topics.MAX_SEGMENTS,
                "topics.scalable.initialSegments must be at least 1 and at most " + Topics.MAX_SEGMENTS
                        + ", the size of the hash space that the segments divide");
        require(!topics.partitioned(), "Set topics.scalable or topics.partitions, not both");
        require(topics.prefix().startsWith(Topics.SCALABLE_DOMAIN),
                "topics.scalable needs a topics.prefix that starts with " + Topics.SCALABLE_DOMAIN + ", not "
                        + topics.prefix());
        // The broker takes such a name for a partition's
        require(!TopicName.get(topics.prefix() + "0").isPartitioned(),
                "topics.scalable doesn't support a topics.prefix whose topics are named as partitions, "
                        + topics.prefix() + "0");
        require(!topics.subscribedByPattern(), "topics.scalable doesn't support topics.patternDiscoverySeconds");
        require(applications.scalableConsumer() != null
                        && Applications.SCALABLE_CONSUMERS.contains(applications.scalableConsumer()),
                "topics.scalable needs applications.scalableConsumer, one of " + Applications.SCALABLE_CONSUMERS
                        + ", not " + applications.scalableConsumer());
        // The dead letter topics would be in the namespace too, and public/default can have other topics
        require(!topics.scalable().byNamespace() || Applications.QUEUE_CONSUMER.equals(applications.scalableConsumer())
                        && topics.namespaceBundles() != null && !behaviors.processingFailures().enabled(),
                "topics.scalable.byNamespace needs applications.scalableConsumer queue and topics.namespaceBundles,"
                        + " and doesn't support behaviors.processingFailures");
        require(applications.subscriptionType() == null && applications.acknowledgment() == null,
                "topics.scalable doesn't support applications.subscriptionType and acknowledgment, which"
                        + " applications.scalableConsumer decides");
        require(Devices.STRING_KEYS.equals(devices.keyType()),
                "topics.scalable needs devices.keyType string, the only keys of the V5 client");
        require(applications.skipMessages().stream().allMatch(skipped -> skipped == null || skipped == 0)
                        && applications.resetToMillis().stream().allMatch(resetTo -> resetTo == null || resetTo == -1)
                        && !applications.unloadBeforeJoin(),
                "topics.scalable doesn't support applications.skipMessages, unloadBeforeJoin or resetToMillis");
        require(!topics.scalable().autoScale()
                        || applications.joinSeconds().stream().allMatch(seconds -> seconds == null || seconds == 0),
                "applications.joinSeconds needs topics.scalable.autoScale false, since an application has caught up"
                        + " with a known number of segments");
        require(Applications.SUBSCRIPTION_MODE.equals(applications.mode()),
                "topics.scalable needs applications.mode subscription, not " + applications.mode());
        require(!behaviors.podPauses().enabled() && !behaviors.scheduledDelivery().enabled(),
                "topics.scalable doesn't support behaviors.podPauses or scheduledDelivery");
        // The V5 client ignores a retry topic, and a stream consumer has no negative acknowledgment
        require(!behaviors.processingFailures().enabled() || !behaviors.processingFailures().usesRetryTopic()
                        && topics.scalable().splits() == null
                        && !Applications.STREAM_CONSUMER.equals(applications.scalableConsumer()),
                "behaviors.processingFailures with topics.scalable needs retry negativeAck and"
                        + " applications.scalableConsumer queue, and doesn't support topics.scalable.splits");
        require(producer.chunkMaxMessageSizeBytes() == null,
                "topics.scalable doesn't support gateways.producer.chunkMaxMessageSizeBytes");
        boolean stream = Applications.STREAM_CONSUMER.equals(applications.scalableConsumer());
        require(!stream || applications.client().receiverQueueSize() == null,
                "applications.client.receiverQueueSize isn't a setting of applications.scalableConsumer stream");
        require(applications.client().maxTotalReceiverQueueSize() == null,
                "topics.scalable doesn't support applications.client.maxTotalReceiverQueueSize, which limits the"
                        + " partitions of partitioned topics");
        require(applications.receiveThreads() >= 1 && (!stream || applications.receiveThreads() == 1),
                "applications.receiveThreads must be at least 1, and 1 with applications.scalableConsumer stream, whose"
                        + " messages one thread keeps in order");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException("Invalid IoT scenario: " + message);
        }
    }

    public int warmupSeconds() {
        return warmup.seconds();
    }

    public long warmupMessages() {
        return warmup.messages();
    }

    public int warmupRounds() {
        return warmup.rounds();
    }

    public int warmupRoundDelaySeconds() {
        return warmup.roundDelaySeconds();
    }

    public int payloadBytes() {
        return payload.size();
    }

    public int deviceCount() {
        return devices.count();
    }

    /** Whether the gateways key the messages with strings rather than with bytes. */
    public boolean stringKeys() {
        return Devices.STRING_KEYS.equals(devices.keyType());
    }

    public int gatewayCount() {
        return gateways.count();
    }

    public int topicCount() {
        return topics.count();
    }

    public int applicationCount() {
        return applications.count();
    }

    public int podsPerApplication() {
        return applications.podsPerApplication();
    }

    /** Whether the topics are scalable topics, which the workloads use through the V5 client. */
    public boolean scalable() {
        return topics.scalable() != null;
    }

    /** Whether the applications consume scalable topics with stream consumers rather than queue consumers. */
    public boolean streamConsumers() {
        return Applications.STREAM_CONSUMER.equals(applications.scalableConsumer());
    }

    /** The V5 consumers of a pod: one for each topic, or a single one for the namespace. */
    int scalableConsumersPerPod() {
        return topics.scalable().byNamespace() ? 1 : topics.count();
    }

    /** The subscription type of the applications' consumers, on topics that aren't scalable. */
    public SubscriptionType subscriptionType() {
        return SubscriptionType.valueOf(applications.subscriptionType());
    }

    /**
     * Whether the subscription type, or the scalable topics' type of consumer, keeps each device's messages in order,
     * which the applications then check.
     */
    public boolean keepsDeviceOrder() {
        return scalable() ? streamConsumers() : subscriptionType() != SubscriptionType.Shared;
    }

    /** The receiver queue of the application's consumers, in messages; null for the client's default. */
    public Integer receiverQueueSize(int applicationIndex) {
        return joinSeconds(applicationIndex) > 0 && applications.lateReceiverQueueSize() != null
                ? applications.lateReceiverQueueSize() : applications.client().receiverQueueSize();
    }

    /** When the application opens its pods, in seconds after the measurement starts; 0 for at the start. */
    public int joinSeconds(int applicationIndex) {
        return applications.joinSeconds().isEmpty() ? 0 : applications.joinSeconds().get(applicationIndex);
    }

    /** Whether the applications count from the measurement's start, which the gateways then tell them. */
    boolean awaitsMeasurementStart() {
        return hasLateApplications() || behaviors.podRestarts().scheduled() || behaviors.podCrash() != null
                || splits() != null || behaviors.brokerRestarts() != null || behaviors.podStall() != null;
    }

    /** The topics' namespace, as {@code tenant/namespace}. */
    public String topicNamespace() {
        return TopicName.get(topicNames().get(0)).getNamespace();
    }

    /** The splits that the launcher makes, or null for none. */
    public Splits splits() {
        return scalable() ? topics.scalable().splits() : null;
    }

    /**
     * How many topics have to deliver a recent message for an application to have caught up, each partition or segment
     * counted; 0 when it isn't known, as with splits.
     */
    int catchUpSources() {
        if (!scalable()) {
            // A message's topic is its partition
            return topics.count() * Math.max(1, topics.partitions());
        }
        return splits() != null ? 0 : topics.count() * topics.scalable().initialSegments();
    }

    /** With scheduled restarts, how many times each application restarts pods. */
    int scheduledRestartRounds() {
        PodRestarts restarts = behaviors.podRestarts();
        return restarts.scheduled() ? scheduledRestartRounds(restarts, measurement, rate) : 0;
    }

    private static int scheduledRestartRounds(PodRestarts restarts, Measurement measurement, int rate) {
        return (int) Math.ceilDiv(plannedSeconds(measurement, rate) - restarts.startSeconds(),
                (long) restarts.intervalSeconds());
    }

    /** When a round of the scheduled restarts is due, in milliseconds after the measurement starts. */
    long restartRoundMillis(int round) {
        return TimeUnit.SECONDS.toMillis(behaviors.podRestarts().startSeconds()
                + (long) round * behaviors.podRestarts().intervalSeconds());
    }

    /**
     * Until when a round's restarts have to begin, in milliseconds after the measurement starts: one in the next
     * round's time, or after the load, isn't the one that the scenario describes.
     */
    long restartRoundEndMillis(int round) {
        return Math.min(restartRoundMillis(round + 1), plannedMeasurementMillis());
    }

    /** How long the measurement takes at the rate, in milliseconds; needs a rate. */
    public long plannedMeasurementMillis() {
        return plannedMeasurementMillis(measurement, rate);
    }

    private static long plannedMeasurementMillis(Measurement measurement, int rate) {
        return measurement.messages() > 0 ? Math.ceilDiv(TimeUnit.SECONDS.toMillis(measurement.messages()), rate)
                : TimeUnit.SECONDS.toMillis(measurement.seconds());
    }

    // How long the measurement takes at the rate, in seconds, rounded up; 0 when it isn't known without one
    private static long plannedSeconds(Measurement measurement, int rate) {
        if (rate == 0) {
            return 0;
        }
        return measurement.messages() > 0 ? Math.ceilDiv(measurement.messages(), rate) : measurement.seconds();
    }

    /**
     * How long the subscriptions' backlog may take to reach 0 once the applications have received, or with
     * {@code acknowledgmentBatch} committed, every message; null when the launcher doesn't check it.
     */
    public Integer backlogCheckSeconds() {
        return applications.acknowledgmentBatch() != null ? applications.acknowledgmentBatch().timeoutSeconds()
                : applications.drainCheckSeconds();
    }

    /** Whether any application joins after the measurement starts. */
    public boolean hasLateApplications() {
        return applications.joinSeconds().stream().anyMatch(seconds -> seconds > 0);
    }

    /** How many messages of each topic the application skips before it joins; 0 for none. */
    public long skipMessages(int applicationIndex) {
        return applications.skipMessages().isEmpty() ? 0 : applications.skipMessages().get(applicationIndex);
    }

    /** Where the application resets its subscription to, in milliseconds after the measurement's start; -1 for none. */
    public long resetToMillis(int applicationIndex) {
        return applications.resetToMillis().isEmpty() ? -1 : applications.resetToMillis().get(applicationIndex);
    }

    /**
     * Whether the application receives each device's messages from the first one that it receives, since it skips
     * messages or resets its subscription.
     */
    public boolean startsAtFirstSequence(int applicationIndex) {
        return skipMessages(applicationIndex) > 0 || resetToMillis(applicationIndex) >= 0;
    }

    /**
     * The messages that the application receives: every message but those it skips. For an application that resets
     * its subscription, the backlog after the reset, which the launcher tells it.
     */
    public long expectedMessageCount(int applicationIndex) {
        return messageCount() - Math.multiplyExact(skipMessages(applicationIndex), (long) topics.count());
    }

    /**
     * Whether the launcher prepares the late applications' join, by skipping messages or unloading the topics, which
     * they wait for.
     */
    public boolean preparesJoin() {
        return applications.unloadBeforeJoin() || applications.skipMessages().stream().anyMatch(skipped -> skipped > 0)
                || resetsSubscriptions();
    }

    /** Whether an application resets its subscription by timestamp before it joins. */
    public boolean resetsSubscriptions() {
        return applications.resetToMillis().stream().anyMatch(resetTo -> resetTo >= 0);
    }

    /** When the earliest application that joins later joins, in seconds after the measurement starts. */
    public int earliestLateJoinSeconds() {
        return applications.joinSeconds().stream().filter(seconds -> seconds > 0).mapToInt(Integer::intValue).min()
                .orElseThrow(() -> new IllegalStateException("No application joins later"));
    }

    public long messageCount() {
        return Math.addExact(warmupMessageCount(), measurementMessageCount());
    }

    public long warmupMessageCount() {
        return Math.multiplyExact(warmupMessageCountPerRound(), warmup.rounds());
    }

    public long warmupMessageCountPerRound() {
        return warmup.messages() > 0
                ? warmup.messages()
                : Math.multiplyExact((long) warmup.seconds(), rate);
    }

    public long measurementMessageCount() {
        return measurement.messages() > 0 ? measurement.messages()
                : Math.multiplyExact((long) measurement.seconds(), rate);
    }

    public List<String> topicNames() {
        List<String> result = new ArrayList<>(topics.count());
        for (int i = 0; i < topics.count(); i++) {
            result.add(topicName(i));
        }
        return result;
    }

    /**
     * The topics whose stats the brokers keep: the topics, or each partition of the partitioned topics, named
     * {@code <topic>-partition-<index>}. The segments of scalable topics aren't among them: only the topics' layout,
     * which the launcher reads from the broker, has their names.
     */
    public List<String> statsTopicNames() {
        if (scalable()) {
            throw new IllegalStateException("The segments of scalable topics are named by their layout");
        }
        if (!topics.partitioned()) {
            return topicNames();
        }
        List<String> result = new ArrayList<>(topics.count() * topics.partitions());
        for (String topic : topicNames()) {
            for (int partition = 0; partition < topics.partitions(); partition++) {
                result.add(topic + "-partition-" + partition);
            }
        }
        return result;
    }

    /** The dead letter topic of the application's subscription, which its failed messages go to. */
    public String deadLetterTopicName(int applicationIndex) {
        return topics.prefix() + subscriptionName(applicationIndex) + "-DLQ";
    }

    /** The retry topic of the application's subscription. */
    public String retryTopicName(int applicationIndex) {
        return topics.prefix() + subscriptionName(applicationIndex) + "-RETRY";
    }

    /** Whether the gateways hand each device's last sequence to the applications, which check against it. */
    public boolean handsOverFinalSequences() {
        return applications.keepsLatestState() || behaviors.processingFailures().enabled();
    }

    /** The topic with the index, from 0 to {@code topics.count} - 1. */
    public String topicName(int topicIndex) {
        return topics.prefix() + topicIndex;
    }

    /** The name of a pod's consumers. A V5 consumer of a namespace adds each topic's name to it. */
    public static String podName(int applicationIndex, int podIndex) {
        return "iot-application-" + applicationIndex + "-pod-" + podIndex;
    }

    public String subscriptionName(int applicationIndex) {
        if (applicationIndex < 0 || applicationIndex >= applications.count()) {
            throw new IllegalArgumentException("Application index out of range: " + applicationIndex);
        }
        return applications.subscriptionPrefix() + applicationIndex;
    }
}
