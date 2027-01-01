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
package org.apache.pulsar.tests.performance.launcher;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The stats of the topics that the brokers have loaded: the published messages, and each subscription's stats. Also the
 * brokers' operations on their metadata stores.
 */
final class BrokerMetrics {
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(10);
    private static final String BACKLOG = "pulsar_subscription_back_log";
    private static final String MESSAGES_IN = "pulsar_in_messages_total";
    private static final String MESSAGES_OUT = "pulsar_out_messages_total";
    private static final String IN_REPLAY = "pulsar_subscription_in_replay";
    private static final String METADATA_OPERATIONS = "pulsar_metadata_store_ops_latency_ms_count";
    // A sample of one of the metrics with its labels and its value, which a timestamp may follow
    private static final Pattern SAMPLE = Pattern.compile("^(" + BACKLOG + "|" + MESSAGES_IN + "|" + MESSAGES_OUT + "|"
            + IN_REPLAY + "|" + METADATA_OPERATIONS + ")\\{(.*)} (\\S+)(?: \\d+)?$");
    private static final Pattern LABEL = Pattern.compile("(\\w+)=\"([^\"]*)\"");

    private long bytes;
    private final Map<String, Long> messagesIn = new HashMap<>();
    // By topic and subscription, then by metric
    private final Map<List<String>, Map<String, Long>> subscriptions = new HashMap<>();

    // By type and status, of all the brokers and their stores
    private final Map<String, Long> metadataOperations = new HashMap<>();

    /** Reads a line of the metrics, unless it is another metric or that of a single consumer. */
    void add(String line) {
        bytes += line.length() + 1;
        // Most lines are other metrics, which needn't be matched
        if (!line.startsWith("pulsar_in_m") && !line.startsWith("pulsar_out_m")
                && !line.startsWith("pulsar_subscription_") && !line.startsWith(METADATA_OPERATIONS)) {
            return;
        }
        Matcher sample = SAMPLE.matcher(line);
        if (!sample.matches()) {
            return;
        }
        Map<String, String> labels = new HashMap<>();
        Matcher label = LABEL.matcher(sample.group(2));
        while (label.find()) {
            labels.put(label.group(1), label.group(2));
        }
        if (sample.group(1).equals(METADATA_OPERATIONS)) {
            // Of the metadata store and the configuration store, whose operations are different ones
            metadataOperations.merge(labels.get("type") + " " + labels.get("status"),
                    (long) Double.parseDouble(sample.group(3)), Long::sum);
            return;
        }
        String topic = labels.get("topic");
        if (topic == null || labels.containsKey("consumer_name") || labels.containsKey("producer_name")) {
            return;
        }
        double value = Double.parseDouble(sample.group(3));
        if (Double.isNaN(value)) {
            return;
        }
        String subscription = labels.get("subscription");
        if (sample.group(1).equals(MESSAGES_IN)) {
            messagesIn.put(topic, (long) value);
        } else if (subscription != null) {
            subscriptions.computeIfAbsent(List.of(topic, subscription), key -> new HashMap<>())
                    .put(sample.group(1), (long) value);
        }
    }

    Long backlog(String topic, String subscription) {
        return subscriptions.getOrDefault(List.of(topic, subscription), Map.of()).get(BACKLOG);
    }

    /** The columns of a segment and a subscription, without the time; what the metrics don't have is empty. */
    String row(String segment, String subscription) {
        Map<String, Long> stats = subscriptions.getOrDefault(List.of(segment, subscription), Map.of());
        return String.join(",", segment, subscription, column(stats.get(BACKLOG)),
                column(messagesIn.get(segment)), column(stats.get(MESSAGES_OUT)), column(stats.get(IN_REPLAY)));
    }

    private static String column(Long value) {
        return value != null ? value.toString() : "";
    }

    /** The messages published to a topic since its broker loaded it, or null when no broker has it. */
    Long messagesIn(String topic) {
        return messagesIn.get(topic);
    }

    /**
     * The columns of the brokers' metadata operations since they started, without the times: the gets, the puts and
     * the deletes, and the puts and the deletes that failed, such as by a version conflict. The metric has no other
     * operations, such as range scans, listing children and checking for existence. Null when there are none.
     */
    String metadataOperations() {
        return metadataOperations.isEmpty() ? null
                : (operations("get success") + operations("get fail")) + ","
                + operations("put success") + "," + operations("del success") + ","
                + operations("put fail") + "," + operations("del fail");
    }

    private long operations(String typeAndStatus) {
        return metadataOperations.getOrDefault(typeAndStatus, 0L);
    }

    /** The topics that a broker has loaded, segments and partitions included. */
    Set<String> topics() {
        return messagesIn.keySet();
    }

    /** The bytes of the responses. */
    long bytes() {
        return bytes;
    }

    static HttpClient httpClient() {
        return HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NORMAL).build();
    }

    /**
     * Adds the metrics of the broker with the HTTP service, which generates them for the request. Fails, without
     * adding any, when the broker hasn't sent the whole response within the timeout.
     */
    void read(HttpClient http, String brokerHttpUrl) throws IOException, InterruptedException {
        read(http, brokerHttpUrl, RESPONSE_TIMEOUT);
    }

    void read(HttpClient http, String brokerHttpUrl, Duration timeout) throws IOException, InterruptedException {
        // The request's own timeout would end with the response's headers
        CompletableFuture<HttpResponse<String>> request = http.sendAsync(
                HttpRequest.newBuilder(URI.create(brokerHttpUrl.replaceFirst("/$", "") + "/metrics/")).build(),
                HttpResponse.BodyHandlers.ofString());
        HttpResponse<String> response;
        try {
            response = request.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new IOException("The metrics request to " + brokerHttpUrl + " failed", e.getCause());
        } catch (TimeoutException e) {
            throw new IOException("No complete metrics from " + brokerHttpUrl + " within " + timeout.toMillis()
                    + " ms", e);
        } finally {
            // Ends the request when it hasn't completed
            request.cancel(true);
        }
        if (response.statusCode() != 200) {
            throw new IOException("HTTP status " + response.statusCode());
        }
        response.body().lines().forEach(this::add);
    }
}
