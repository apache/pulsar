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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Codec;
import org.testng.annotations.Test;

/**
 * A scalable topic whose name ends with {@code -partition-<index>} can never work: {@link TopicName}
 * parses that suffix as a partition index in every domain, so each of its {@code segment://} topics
 * would be loaded as a partition of a non-existent partitioned topic. Creation must reject such names
 * up front instead of writing the metadata and then failing to create the segments.
 */
public class ScalableTopicCreateNameValidationTest extends SharedPulsarBaseTest {

    private String scalableTopic(String localNamePrefix, String suffix) {
        return "topic://" + getNamespace() + "/" + localNamePrefix + "-"
                + UUID.randomUUID().toString().substring(0, 8) + suffix;
    }

    @Test
    public void testCreateRejectsMissingNamespace() throws Exception {
        assertCreateNotFound(getNamespace() + "-missing");
    }

    @Test
    public void testCreateRejectsMissingTenant() throws Exception {
        assertCreateNotFound("missing-" + getNamespace());
    }

    @Test
    public void testCreateRejectsNamespaceMarkedDeleted() throws Exception {
        String namespace = createNewNamespace();
        var resources = getPulsar().getPulsarResources().getNamespaceResources();
        resources.setPolicies(NamespaceName.get(namespace), policies -> {
            policies.deleted = true;
            return policies;
        });
        assertCreateNotFound(namespace);
    }

    private void assertCreateNotFound(String namespace) throws Exception {
        String path = namespace + "/topic";
        URI uri = URI.create(getWebServiceUrl() + "/admin/v2/scalable/" + path + "?numInitialSegments=2");
        HttpResponse<String> response = send(HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{}")));

        assertThat(response.statusCode()).isEqualTo(404);
        assertThat(response.body()).contains("Namespace does not exist");
        assertThat(getPulsar().getPulsarResources().getScalableTopicResources()
                .getScalableTopicMetadataAsync(TopicName.get("topic://" + path)).get()).isEmpty();
    }

    @Test
    public void testCreateRejectsPartitionSuffixedName() throws Exception {
        String topic = scalableTopic("x", "-partition-0");

        PulsarAdminException.PreconditionFailedException e = expectThrows(
                PulsarAdminException.PreconditionFailedException.class,
                () -> admin.scalableTopics().createScalableTopic(topic, 1));
        assertThat(e.getMessage()).contains("-partition-");
        // Nothing is left behind.
        assertThrows(PulsarAdminException.NotFoundException.class,
                () -> admin.scalableTopics().getMetadata(topic));
    }

    @Test
    public void testServiceCreateRejectsPartitionSuffixedName() throws Exception {
        TopicName topic = TopicName.get(scalableTopic("y", "-partition-1"));

        ExecutionException e = expectThrows(ExecutionException.class,
                () -> getPulsar().getBrokerService().getScalableTopicService()
                        .createScalableTopic(topic, 1).get());
        assertThat(e.getCause()).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("-partition-");
        assertThat(getPulsar().getPulsarResources().getScalableTopicResources()
                .getScalableTopicMetadataAsync(topic).get()).isEmpty();
    }

    @Test
    public void testCreateAllowsNameContainingPartitionWithoutIndexSuffix() throws Exception {
        // Only a trailing -partition-<index> is parsed as a partition; other uses of the word are fine.
        String topic = scalableTopic("orders-partition-archive", "");

        admin.scalableTopics().createScalableTopic(topic, 1);

        assertEquals(admin.scalableTopics().getMetadata(topic).getSegments().size(), 1);
    }

    @Test
    public void testCreateRejectsNameWithDotPart() throws Exception {
        // The admin client validates the name before sending it, so send the request directly.
        String localName = "a/../b-" + UUID.randomUUID().toString().substring(0, 8);
        HttpResponse<String> response = send(HttpRequest.newBuilder(scalableTopicUri(Codec.encode(localName)))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{}")));

        assertThat(response.statusCode()).isEqualTo(412);
        assertThat(response.body()).contains("must not be empty, '.' or '..'");
    }

    @Test
    public void testGetMetadataRejectsInvalidName() throws Exception {
        HttpResponse<String> response = send(HttpRequest.newBuilder(scalableTopicUri("..-partition-0")).GET());

        assertThat(response.statusCode()).isEqualTo(412);
        assertThat(response.body()).contains("must not be empty, '.' or '..'");
    }

    @Test
    public void testGetPermissionsRejectsInvalidName() throws Exception {
        String localName = "a/../b-" + UUID.randomUUID().toString().substring(0, 8);
        HttpResponse<String> response = send(HttpRequest.newBuilder(
                URI.create(scalableTopicUri(Codec.encode(localName)) + "/permissions")).GET());

        assertThat(response.statusCode()).isEqualTo(412);
        assertThat(response.body()).contains("must not be empty, '.' or '..'");
    }

    private URI scalableTopicUri(String encodedLocalName) {
        return URI.create(getWebServiceUrl() + "/admin/v2/scalable/" + getNamespace() + "/" + encodedLocalName);
    }

    private static HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
