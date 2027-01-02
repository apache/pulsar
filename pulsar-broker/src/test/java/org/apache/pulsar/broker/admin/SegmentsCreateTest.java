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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.List;
import java.util.UUID;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.Test;

/**
 * Creating a segment topic must not store its managed ledger when its namespace or tenant does not exist:
 * the ledger would survive and be picked up if the namespace were created later.
 */
public class SegmentsCreateTest extends SharedPulsarBaseTest {

    private static String segment(String namespace) {
        return "segment://" + namespace + "/segment-" + UUID.randomUUID().toString().substring(0, 8)
                + "/0000-7fff-1";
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
        String segment = segment(namespace);
        assertThatThrownBy(() -> admin.scalableTopics().createSegment(segment, List.of("sub")))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Namespace does not exist");
        assertThat(getPulsar().getDefaultManagedLedgerFactory()
                .asyncExists(TopicName.get(segment).getPersistenceNamingEncoding()).get())
                .as("managed ledger of a segment in a missing namespace")
                .isFalse();
    }

    @Test
    public void testCreateSucceedsForExistingNamespace() throws Exception {
        String segment = segment(getNamespace());

        admin.scalableTopics().createSegment(segment, List.of("sub"));

        assertThat(getPulsar().getDefaultManagedLedgerFactory()
                .asyncExists(TopicName.get(segment).getPersistenceNamingEncoding()).get()).isTrue();
        var topic = getPulsar().getBrokerService().getTopicIfExists(segment).get();
        assertThat(topic).isPresent();
        assertThat(topic.get().getSubscription("sub")).isNotNull();
    }
}
