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
import java.util.Map;
import org.apache.bookkeeper.client.BKException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class TopicPropertiesAfterFailedCreationTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
        // Load what the namespace needs, so that the failure below is for the topic itself
        admin.topics().createNonPartitionedTopic("persistent://my-property/my-ns/first");
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void propertiesAreKept() throws Exception {
        String topic = "persistent://my-property/my-ns/topic";
        // No ledger can be created for a moment. The user tries again, and learns that the topic exists
        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.NotEnoughBookiesException);
        assertThatThrownBy(() -> admin.topics().createNonPartitionedTopic(topic, Map.of("owner", "team-a")))
                .isInstanceOf(PulsarAdminException.ServerSideErrorException.class);
        try {
            admin.topics().createNonPartitionedTopic(topic, Map.of("owner", "team-a"));
        } catch (PulsarAdminException.ConflictException expected) {
            // The topic already exists
        }
        assertThat(admin.topics().getProperties(topic)).containsEntry("owner", "team-a");
    }
}
