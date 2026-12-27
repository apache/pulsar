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
package org.apache.pulsar.client.admin.internal;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ScalableTopicsEncodingCompatibilityTest {
    @DataProvider
    public Object[][] topicPaths() {
        return new Object[][] {{"orders:eu", "orders:eu"}, {"k=v", "k=v"}, {"a+b", "a+b"},
                {"a b", "a%20b"}, {"café", "caf%C3%A9"}, {"a[1]", "a%5B1%5D"}, {"a%zz", "a%25zz"},
                {"x%20y", "x%2520y"}, {"nested/topic", "nested%2Ftopic"}, {"orders;eu", "orders%3Beu"},
                {"{id}", "%7Bid%7D"}};
    }

    @Test(dataProvider = "topicPaths")
    public void testTopicAndSegmentWirePaths(String localName, String expectedPath) throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        try {
            server.stubFor(put(urlPathEqualTo("/admin/v2/scalable/t/ns/" + expectedPath))
                    .willReturn(aResponse().withStatus(204)));
            server.stubFor(put(urlPathEqualTo("/admin/v2/segments/t/ns/" + expectedPath + "/0000-ffff-0"))
                    .willReturn(aResponse().withStatus(204)));
            @Cleanup
            PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(server.baseUrl()).build();
            admin.scalableTopics().createScalableTopic("topic://t/ns/" + localName, 1);
            admin.scalableTopics().createSegment("segment://t/ns/" + localName + "/0000-ffff-0", null);
        } finally {
            server.stop();
        }
    }

    @Test(dataProvider = "topicPaths")
    public void testEveryTopicOperationEncodesTheLocalName(String localName, String expectedPath) throws Exception {
        String topic = "topic://t/ns/" + localName;
        String segment = "segment://t/ns/" + localName + "/0000-ffff-0";
        String topicPath = "/admin/v2/scalable/t/ns/" + expectedPath;
        String segmentPath = "/admin/v2/segments/t/ns/" + expectedPath + "/0000-ffff-0";
        List<Function<ScalableTopics, CompletableFuture<?>>> calls = new ArrayList<>();
        List<String> expectedPaths = new ArrayList<>();
        // Topic operations
        calls.add(a -> a.createScalableTopicAsync(topic, 1));
        expectedPaths.add(topicPath);
        calls.add(a -> a.createScalableTopicAsync(topic, 1, Map.of("k", "v")));
        expectedPaths.add(topicPath);
        calls.add(a -> a.migrateToScalableAsync(topic, false));
        expectedPaths.add(topicPath + "/migrate");
        calls.add(a -> a.getMetadataAsync(topic));
        expectedPaths.add(topicPath);
        calls.add(a -> a.setAutoScalePolicyAsync(topic, AutoScalePolicyOverride.builder().enabled(false).build()));
        expectedPaths.add(topicPath + "/autoScalePolicy");
        calls.add(a -> a.getAutoScalePolicyAsync(topic));
        expectedPaths.add(topicPath + "/autoScalePolicy");
        calls.add(a -> a.removeAutoScalePolicyAsync(topic));
        expectedPaths.add(topicPath + "/autoScalePolicy");
        calls.add(a -> a.getPermissionsAsync(topic));
        expectedPaths.add(topicPath + "/permissions");
        calls.add(a -> a.grantPermissionAsync(topic, "role", Set.of(AuthAction.consume)));
        expectedPaths.add(topicPath + "/permissions/role");
        calls.add(a -> a.revokePermissionsAsync(topic, "role"));
        expectedPaths.add(topicPath + "/permissions/role");
        calls.add(a -> a.deleteScalableTopicAsync(topic));
        expectedPaths.add(topicPath);
        calls.add(a -> a.deleteScalableTopicAsync(topic, true));
        expectedPaths.add(topicPath);
        calls.add(a -> a.getStatsAsync(topic));
        expectedPaths.add(topicPath + "/stats");
        calls.add(a -> a.getSegmentStatsAsync(topic, 0));
        expectedPaths.add(topicPath + "/segments/0/stats");
        calls.add(a -> a.getSegmentStatsAsync(segment));
        expectedPaths.add(topicPath + "/segments/0/stats");
        calls.add(a -> a.createSubscriptionAsync(topic, "sub", ScalableSubscriptionType.QUEUE));
        expectedPaths.add(topicPath + "/subscriptions/sub");
        calls.add(a -> a.deleteSubscriptionAsync(topic, "sub"));
        expectedPaths.add(topicPath + "/subscriptions/sub");
        calls.add(a -> a.seekSubscriptionAsync(topic, "sub", 1L));
        expectedPaths.add(topicPath + "/subscriptions/sub/seek");
        calls.add(a -> a.clearBacklogAsync(topic, "sub"));
        expectedPaths.add(topicPath + "/subscriptions/sub/skip-all");
        calls.add(a -> a.splitSegmentAsync(topic, 0));
        expectedPaths.add(topicPath + "/split/0");
        calls.add(a -> a.rebucketSegmentAsync(topic, 0, 4));
        expectedPaths.add(topicPath + "/rebucket/0");
        calls.add(a -> a.mergeSegmentsAsync(topic, 1, 2));
        expectedPaths.add(topicPath + "/merge/1/2");
        // Segment operations
        calls.add(a -> a.createSegmentAsync(segment, List.of()));
        expectedPaths.add(segmentPath);
        calls.add(a -> a.terminateSegmentAsync(segment));
        expectedPaths.add(segmentPath + "/terminate");
        calls.add(a -> a.deleteSegmentAsync(segment, true));
        expectedPaths.add(segmentPath);
        calls.add(a -> a.createSegmentSubscriptionAsync(segment, "sub"));
        expectedPaths.add(segmentPath + "/subscription/sub");
        calls.add(a -> a.createSegmentSubscriptionAsync(segment, "sub", Map.of("k", "v")));
        expectedPaths.add(segmentPath + "/subscription/sub");
        calls.add(a -> a.createSegmentSubscriptionAsync(segment, "sub", Map.of("k", "v"), true));
        expectedPaths.add(segmentPath + "/subscription/sub");
        calls.add(a -> a.deleteSegmentSubscriptionAsync(segment, "sub"));
        expectedPaths.add(segmentPath + "/subscription/sub");
        calls.add(a -> a.getSegmentSubscriptionBacklogAsync(segment, "sub"));
        expectedPaths.add(segmentPath + "/subscription/sub/backlog");
        calls.add(a -> a.seekSegmentSubscriptionAsync(segment, "sub", 1L));
        expectedPaths.add(segmentPath + "/subscription/sub/seek");
        calls.add(a -> a.clearSegmentSubscriptionBacklogAsync(segment, "sub"));
        expectedPaths.add(segmentPath + "/subscription/sub/skip-all");

        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        try {
            server.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(204)));
            @Cleanup
            PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(server.baseUrl()).build();
            assertThat(requestPaths(server, admin, calls)).containsExactlyElementsOf(expectedPaths);
        } finally {
            server.stop();
        }
    }

    @DataProvider
    public Object[][] subscriptionPaths() {
        return new Object[][] {{"sub:eu", "sub:eu"}, {"k=v", "k=v"}, {"a+b", "a+b"}, {"a b", "a%20b"},
                {"café", "caf%C3%A9"}, {"x%20y", "x%2520y"}, {"a/b", "a%2Fb"}, {"s;t", "s%3Bt"},
                {"{id}", "%7Bid%7D"}, {"a/../b", "a%2F..%2Fb"}};
    }

    @Test(dataProvider = "subscriptionPaths")
    public void testSubscriptionOperationsEncodeTheSubscriptionName(String subscription, String expectedPath)
            throws Exception {
        String topic = "topic://t/ns/orders";
        String segment = "segment://t/ns/orders/0000-ffff-0";
        String subscriptionPath = "/admin/v2/scalable/t/ns/orders/subscriptions/" + expectedPath;
        String segmentSubscriptionPath = "/admin/v2/segments/t/ns/orders/0000-ffff-0/subscription/" + expectedPath;
        List<Function<ScalableTopics, CompletableFuture<?>>> calls = List.of(
                a -> a.createSubscriptionAsync(topic, subscription, ScalableSubscriptionType.QUEUE),
                a -> a.deleteSubscriptionAsync(topic, subscription),
                a -> a.seekSubscriptionAsync(topic, subscription, 1L),
                a -> a.clearBacklogAsync(topic, subscription),
                a -> a.createSegmentSubscriptionAsync(segment, subscription),
                a -> a.createSegmentSubscriptionAsync(segment, subscription, Map.of("k", "v")),
                a -> a.createSegmentSubscriptionAsync(segment, subscription, Map.of("k", "v"), true),
                a -> a.deleteSegmentSubscriptionAsync(segment, subscription),
                a -> a.getSegmentSubscriptionBacklogAsync(segment, subscription),
                a -> a.seekSegmentSubscriptionAsync(segment, subscription, 1L),
                a -> a.clearSegmentSubscriptionBacklogAsync(segment, subscription));
        List<String> expectedPaths = List.of(subscriptionPath, subscriptionPath, subscriptionPath + "/seek",
                subscriptionPath + "/skip-all", segmentSubscriptionPath, segmentSubscriptionPath,
                segmentSubscriptionPath, segmentSubscriptionPath, segmentSubscriptionPath + "/backlog",
                segmentSubscriptionPath + "/seek", segmentSubscriptionPath + "/skip-all");

        WireMockServer server = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        server.start();
        try {
            server.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(204)));
            @Cleanup
            PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(server.baseUrl()).build();
            assertThat(requestPaths(server, admin, calls)).containsExactlyElementsOf(expectedPaths);
        } finally {
            server.stop();
        }
    }

    @Test
    public void testInvalidArgumentsFailTheFuture() throws Exception {
        String topic = "topic://t/ns/orders";
        String segment = "segment://t/ns/orders/0000-ffff-0";
        List<Function<ScalableTopics, CompletableFuture<?>>> calls = List.of(
                a -> a.listScalableTopicsAsync("not-a-namespace"),
                a -> a.getMetadataAsync("t/ns"),
                a -> a.createSubscriptionAsync(topic, null, ScalableSubscriptionType.QUEUE),
                a -> a.deleteSubscriptionAsync(topic, null),
                a -> a.seekSubscriptionAsync(topic, null, 1L),
                a -> a.createSegmentAsync("segment://t/ns", List.of()),
                a -> a.deleteSegmentSubscriptionAsync(segment, null));
        // Nothing listens on the port: a call that got as far as sending a request would fail with a
        // PulsarAdminException instead.
        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl("http://localhost:1").build();
        for (var call : calls) {
            CompletableFuture<?> future = call.apply(admin.scalableTopics());
            assertThat(future).isCompletedExceptionally();
            assertThat(future.handle((r, e) -> e).join())
                    .isInstanceOfAny(IllegalArgumentException.class, NullPointerException.class);
        }
    }

    /**
     * Makes each call and returns the path of the single request it sent. Only the request path matters, so a
     * response the client can't read is fine.
     */
    private static List<String> requestPaths(WireMockServer server, PulsarAdmin admin,
                                             List<Function<ScalableTopics, CompletableFuture<?>>> calls) {
        List<String> paths = new ArrayList<>();
        for (var call : calls) {
            server.resetRequests();
            call.apply(admin.scalableTopics()).handle((r, e) -> null).join();
            List<ServeEvent> events = server.getAllServeEvents();
            paths.add(events.size() == 1 ? events.get(0).getRequest().getUrl().split("\\?", 2)[0]
                    : events.size() + " requests");
        }
        return paths;
    }
}
