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
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.compaction.Compactor;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class ReplicatedSubscriptionStatusTest extends ProducerConsumerBase {

    private static final String READER_SUBSCRIPTION = "my-reader";

    // branch-4.0 has no SharedPulsarBaseTest: run on the mocked broker of ProducerConsumerBase instead.
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public static Object[][] partitioned() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "partitioned")
    public void testEnableIsRejectedForCompactionSubscription(boolean partitioned) throws Exception {
        String topic = createTopic(partitioned);
        admin.topics().createSubscription(topic, Compactor.COMPACTION_SUBSCRIPTION, MessageId.earliest);

        PulsarAdminException e = catchThrowableOfType(PulsarAdminException.class, () ->
                admin.topics().setReplicatedSubscriptionStatus(topic, Compactor.COMPACTION_SUBSCRIPTION, true));
        assertThat(e).as("enabling the replicated status").isNotNull();
        assertThat(e.getStatusCode()).as("status code of: %s", e.getHttpError()).isEqualTo(405);
        assertThat(e.getHttpError()).as("reason").contains("compaction").doesNotContain("Stacktrace");

        assertThat(subscriptionStats(topic, partitioned, Compactor.COMPACTION_SUBSCRIPTION).isReplicated())
                .as("replicated status after the rejected request").isFalse();
        admin.topics().setReplicatedSubscriptionStatus(topic, Compactor.COMPACTION_SUBSCRIPTION, false);
    }

    @Test(dataProvider = "partitioned")
    public void testDisableSucceedsForReaderWithoutAcknowledgment(boolean partitioned) throws Exception {
        String topic = createTopic(partitioned);
        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(topic).subscriptionName(READER_SUBSCRIPTION)
                .startMessageId(MessageId.earliest).create();

        admin.topics().setReplicatedSubscriptionStatus(topic, READER_SUBSCRIPTION, false);

        assertThat(subscriptionStats(topic, partitioned, READER_SUBSCRIPTION).isReplicated())
                .as("replicated status after the disable request").isFalse();
    }

    private String createTopic(boolean partitioned) throws Exception {
        String topic = newTopicName();
        if (partitioned) {
            admin.topics().createPartitionedTopic(topic, 2);
        } else {
            admin.topics().createNonPartitionedTopic(topic);
        }
        return topic;
    }

    private SubscriptionStats subscriptionStats(String topic, boolean partitioned, String subscription)
            throws Exception {
        String name = partitioned ? TopicName.get(topic).getPartition(0).toString() : topic;
        return admin.topics().getStats(name).getSubscriptions().get(subscription);
    }
}
