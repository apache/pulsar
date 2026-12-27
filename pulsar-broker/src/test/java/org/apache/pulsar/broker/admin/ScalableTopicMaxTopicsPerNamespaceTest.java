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
import java.util.UUID;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.testng.annotations.Test;

/**
 * A namespace with {@code max_topics_per_namespace} set must still allow creating another scalable topic
 * once it already contains one, and splitting a segment, and the segments count toward the limit.
 */
public class ScalableTopicMaxTopicsPerNamespaceTest extends SharedPulsarBaseTest {

    @Test
    public void testCreateSecondScalableTopicWithMaxTopicsPerNamespaceSet() throws Exception {
        String ns = getNamespace();
        // A limit high enough that the count itself is not the obstacle: the creation below must
        // succeed even though the namespace already holds a scalable topic with its segment.
        admin.namespaces().setMaxTopicsPerNamespace(ns, 100);

        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String first = "topic://" + ns + "/max-topics-a-" + suffix;
        admin.scalableTopics().createScalableTopic(first, 1);

        String second = "topic://" + ns + "/max-topics-b-" + suffix;
        admin.scalableTopics().createScalableTopic(second, 1);

        assertThat(admin.scalableTopics().getMetadata(second).getSegments()).hasSize(1);
    }

    @Test
    public void testSplitSegmentWithMaxTopicsPerNamespaceSet() throws Exception {
        String ns = getNamespace();
        admin.namespaces().setMaxTopicsPerNamespace(ns, 100);

        String topic = "topic://" + ns + "/max-topics-split-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(topic, 1);
        admin.scalableTopics().splitSegment(topic, 0);

        assertThat(admin.scalableTopics().getMetadata(topic).getSegments()).hasSizeGreaterThan(1);
    }

    @Test
    public void testSegmentsCountTowardMaxTopicsPerNamespace() throws Exception {
        String ns = getNamespace();
        admin.namespaces().setMaxTopicsPerNamespace(ns, 2);

        String suffix = UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic("topic://" + ns + "/max-topics-c-" + suffix, 2);

        assertThatThrownBy(() -> admin.scalableTopics()
                .createScalableTopic("topic://" + ns + "/max-topics-d-" + suffix, 1))
                .isInstanceOf(PulsarAdminException.class)
                .hasMessageContaining("Exceed maximum number of topics in namespace");
    }
}
