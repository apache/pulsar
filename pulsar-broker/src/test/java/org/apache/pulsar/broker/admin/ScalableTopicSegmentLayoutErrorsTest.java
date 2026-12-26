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
import static org.testng.Assert.expectThrows;
import java.util.UUID;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.testng.annotations.Test;

/**
 * Admin error mapping for manual segment layout operations on scalable topics: an unknown
 * segment is a 404, while a sealed or non-adjacent segment is a 412.
 */
public class ScalableTopicSegmentLayoutErrorsTest extends SharedPulsarBaseTest {

    private String newTopic() throws Exception {
        String topic = "topic://" + getNamespace() + "/layout-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(topic, 2);
        return topic;
    }

    @Test
    public void testUnknownSegmentReturnsNotFound() throws Exception {
        String topic = newTopic();

        PulsarAdminException.NotFoundException split = expectThrows(
                PulsarAdminException.NotFoundException.class,
                () -> admin.scalableTopics().splitSegment(topic, 99));
        assertThat(split.getStatusCode()).isEqualTo(404);

        PulsarAdminException.NotFoundException merge = expectThrows(
                PulsarAdminException.NotFoundException.class,
                () -> admin.scalableTopics().mergeSegments(topic, 0, 99));
        assertThat(merge.getStatusCode()).isEqualTo(404);
    }

    @Test
    public void testSealedAndNonAdjacentSegmentsReturnPreconditionFailed() throws Exception {
        String topic = newTopic();

        assertPreconditionFailed(() -> admin.scalableTopics().mergeSegments(topic, 0, 0));

        // Seals segment 0 and creates active segments 2 [0000, 3fff] and 3 [4000, 7fff].
        admin.scalableTopics().splitSegment(topic, 0);

        assertPreconditionFailed(() -> admin.scalableTopics().splitSegment(topic, 0));
        assertPreconditionFailed(() -> admin.scalableTopics().mergeSegments(topic, 0, 1));
        assertPreconditionFailed(() -> admin.scalableTopics().mergeSegments(topic, 1, 2));

        // A valid merge still succeeds after the rejected operations.
        admin.scalableTopics().mergeSegments(topic, 2, 3);
    }

    @Test
    public void testRebucketUnknownSegmentStillReturnsPreconditionFailed() throws Exception {
        String topic = newTopic();

        assertPreconditionFailed(() -> admin.scalableTopics().rebucketSegment(topic, 99, 2));
    }

    private static void assertPreconditionFailed(ThrowingRunnable call) {
        PulsarAdminException.PreconditionFailedException e =
                expectThrows(PulsarAdminException.PreconditionFailedException.class, call::run);
        assertThat(e.getStatusCode()).isEqualTo(412);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
