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
package org.apache.pulsar.broker.admin;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.testng.Assert.expectThrows;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.Set;
import lombok.Cleanup;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ScalableTopicOwnerCleanupTest {
    private PulsarTestContext context;
    private PulsarService pulsar;
    private PulsarAdmin admin;
    private PulsarAdmin internalAdmin;
    private WireMockServer owner;
    private ScalableTopicResources resources;

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        context = PulsarTestContext.builder().spyByDefault().build();
        pulsar = context.getPulsarService();
        admin = PulsarAdmin.builder().serviceHttpUrl(pulsar.getWebServiceAddress()).build();
        String cluster = pulsar.getConfiguration().getClusterName();
        admin.clusters().createCluster(cluster,
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant("t", TenantInfo.builder().adminRoles(Set.of()).allowedClusters(Set.of(cluster))
                .build());
        admin.namespaces().createNamespace("t/ns");
        resources = pulsar.getPulsarResources().getScalableTopicResources();
        owner = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        owner.start();
        internalAdmin = PulsarAdmin.builder().serviceHttpUrl(owner.baseUrl()).build();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        @Cleanup PulsarTestContext closingContext = context;
        @Cleanup PulsarAdmin closingAdmin = admin;
        @Cleanup PulsarAdmin closingInternal = internalAdmin;
        if (owner != null) {
            owner.stop();
        }
    }

    @Test
    public void testLegacyParentDeleteCleansLiteralSegmentOnLegacyOwner() throws Exception {
        TopicName parent = TopicName.get("topic://t/ns/orders%20eu");
        admin.scalableTopics().createScalableTopic(parent.toString(), 1);
        TopicName segment = SegmentTopicName.fromParent(parent, HashRange.full(), 0);
        assertThat(pulsar.getBrokerService().getTopicReference(segment.toString())).isPresent();
        String rawPath = "/admin/v2/segments/t/ns/orders%20eu/" + segment.getSegmentDescriptor();
        String optedInPath = rawPath.replace("%20", "%2520");
        rejectEncodedDelete(optedInPath);
        // Only the literal JSON path is accepted by the legacy handler. Forward it to the real segment.
        owner.stubFor(delete(urlPathEqualTo(rawPath))
                .withHeader(HttpHeaders.ACCEPT, equalTo(MediaType.APPLICATION_JSON))
                .willReturn(aResponse().proxiedFrom(pulsar.getWebServiceAddress())));
        doReturn(internalAdmin).when(pulsar).getAdminClient();

        @Cleanup
        Client legacy = ClientBuilder.newClient();
        try (Response response = legacy.target(pulsar.getWebServiceAddress()).path("/admin/v2/scalable/t/ns")
                .path(parent.getLocalName()).queryParam("force", true).request(MediaType.APPLICATION_JSON).delete()) {
            assertThat(response.getStatus()).isEqualTo(204);
        }
        assertThat(pulsar.getBrokerService().getTopicIfExists(segment.toString()).get()).isEmpty();
        assertThat(resources.getScalableTopicMetadataAsync(parent, true).get()).isEmpty();
        owner.verify(1, deleteRequestedFor(urlPathEqualTo(rawPath)));
        owner.verify(0, deleteRequestedFor(urlPathEqualTo(optedInPath)));
    }

    @DataProvider
    public Object[][] negotiatedNames() {
        return new Object[][] {{"orders eu", "orders%20eu"}, {"orders%20eu", "orders%2520eu"}};
    }

    @Test(dataProvider = "negotiatedNames")
    public void testRejectedChildDeleteRetainsLayoutForRetry(String name, String encoded) throws Exception {
        TopicName parent = TopicName.get("topic://t/ns/" + name);
        admin.scalableTopics().createScalableTopic(parent.toString(), 2);
        String path = "/admin/v2/segments/t/ns/" + encoded + "/";
        TopicName first = SegmentTopicName.fromParent(parent, HashRange.of(0, 0x7fff), 0);
        TopicName second = SegmentTopicName.fromParent(parent, HashRange.of(0x8000, 0xffff), 1);
        forwardDelete(path + first.getSegmentDescriptor());
        rejectEncodedDelete(path + second.getSegmentDescriptor());
        doReturn(internalAdmin).when(pulsar).getAdminClient();

        var failure = expectThrows(PulsarAdminException.class,
                () -> admin.scalableTopics().deleteScalableTopic(parent.toString(), true));
        assertThat(failure.getStatusCode()).isEqualTo(406);
        var marked = resources.getScalableTopicMetadataAsync(parent, true).get().orElseThrow();
        assertThat(marked.isDeleted()).isTrue();
        assertThat(marked.getSegments()).containsOnlyKeys(0L, 1L);
        assertThat(pulsar.getBrokerService().getTopicIfExists(first.toString()).get()).isEmpty();
        assertThat(pulsar.getBrokerService().isAllowAutoTopicCreationAsync(first).get()).isFalse();
        assertThat(pulsar.getBrokerService().getTopicIfExists(second.toString()).get()).isPresent();
        owner.verify(0, deleteRequestedFor(anyUrl())
                .withHeader(HttpHeaders.ACCEPT, equalTo(MediaType.APPLICATION_JSON)));

        owner.resetMappings();
        forwardDelete(path + first.getSegmentDescriptor());
        forwardDelete(path + second.getSegmentDescriptor());
        admin.scalableTopics().deleteScalableTopic(parent.toString(), true);
        assertThat(resources.getScalableTopicMetadataAsync(parent, true).get()).isEmpty();
        assertThat(pulsar.getBrokerService().getTopicIfExists(second.toString()).get()).isEmpty();
    }

    @Test
    public void testDeleteMigratedParentWhenLegacyBackingIsAlreadyGone() throws Exception {
        String source = "persistent://t/ns/migrated";
        TopicName parent = TopicName.get(source).toScalableTopic();
        admin.topics().createNonPartitionedTopic(source);
        admin.scalableTopics().migrateToScalable(source, false);
        admin.topics().delete(source, true);
        TopicName child = SegmentTopicName.fromParent(parent, HashRange.full(), 1);
        assertThat(pulsar.getBrokerService().getTopicIfExists(child.toString()).get()).isPresent();

        admin.scalableTopics().deleteScalableTopic(parent.toString(), true);
        assertThat(resources.getScalableTopicMetadataAsync(parent, true).get()).isEmpty();
        assertThat(pulsar.getBrokerService().getTopicIfExists(child.toString()).get()).isEmpty();
    }

    private void rejectEncodedDelete(String path) {
        owner.stubFor(delete(urlPathEqualTo(path)).withHeader(HttpHeaders.ACCEPT,
                        equalTo(ScalableTopicConstants.ENCODED_TOPIC_JSON))
                .willReturn(aResponse().withStatus(406).withHeader("Content-Type", MediaType.APPLICATION_JSON)
                        .withBody("{\"reason\":\"Legacy owner only produces application/json\"}")));
    }

    private void forwardDelete(String path) {
        owner.stubFor(delete(urlPathEqualTo(path)).willReturn(aResponse().proxiedFrom(pulsar.getWebServiceAddress())));
    }
}
