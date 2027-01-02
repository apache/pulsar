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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import java.util.Map;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class NonPersistentPartitionNotFoundTest extends SharedPulsarBaseTest {

    @BeforeMethod(alwaysRun = true)
    public void disableAutoTopicCreation() throws Exception {
        admin.namespaces().setAutoTopicCreation(getNamespace(),
                AutoTopicCreationOverride.builder().allowAutoTopicCreation(false).build());
    }

    @DataProvider(name = "topicOperations")
    public static Object[][] topicOperations() {
        return new Object[][] {
                {"internal-stats"},
                {"stats"},
                {"subscriptions"},
                {"get-subscription-properties"},
                {"update-subscription-properties"},
                {"unload"},
                {"skip-all-messages"},
                {"expire-messages"},
                {"reset-cursor"},
                {"compaction"},
                {"offload"},
                {"offload-status"},
                {"last-message-id"},
        };
    }

    @Test(dataProvider = "topicOperations", timeOut = 30_000)
    public void testMissingPartitionAnswersNotFound(String operation) {
        String topic = "non-persistent://" + getNamespace() + "/missing-partition-0";
        assertNotFound(operation, topic, () -> runOperation(operation, topic));
    }

    @Test(timeOut = 30_000)
    public void testExistingPartitionMissingSubscriptionAnswersNotFound() throws Exception {
        String topic = "non-persistent://" + getNamespace() + "/existing";
        admin.topics().createPartitionedTopic(topic, 1);
        String partition = topic + "-partition-0";

        assertNotFound("get-subscription-properties", partition,
                () -> admin.topics().getSubscriptionProperties(partition, "missing-sub"));
        assertNotFound("update-subscription-properties", partition,
                () -> admin.topics().updateSubscriptionProperties(partition, "missing-sub", Map.of("key", "value")));
    }

    private void runOperation(String operation, String topic) throws Exception {
        switch (operation) {
            case "internal-stats":
                admin.topics().getInternalStats(topic);
                break;
            case "stats":
                admin.topics().getStats(topic);
                break;
            case "subscriptions":
                admin.topics().getSubscriptions(topic);
                break;
            case "get-subscription-properties":
                admin.topics().getSubscriptionProperties(topic, "sub");
                break;
            case "update-subscription-properties":
                admin.topics().updateSubscriptionProperties(topic, "sub", Map.of("key", "value"));
                break;
            case "unload":
                admin.topics().unload(topic);
                break;
            case "skip-all-messages":
                admin.topics().skipAllMessages(topic, "sub");
                break;
            case "expire-messages":
                admin.topics().expireMessages(topic, "sub", 1);
                break;
            case "reset-cursor":
                admin.topics().resetCursor(topic, "sub", 0L);
                break;
            case "compaction":
                admin.topics().triggerCompaction(topic);
                break;
            case "offload":
                admin.topics().triggerOffload(topic, MessageId.earliest);
                break;
            case "offload-status":
                admin.topics().offloadStatus(topic);
                break;
            case "last-message-id":
                admin.topics().getLastMessageId(topic);
                break;
            default:
                throw new IllegalArgumentException("Unknown operation: " + operation);
        }
    }

    private static void assertNotFound(String operation, String topic, ThrowingCallable call) {
        assertThatThrownBy(call)
                .as("%s on %s", operation, topic)
                .isInstanceOf(PulsarAdminException.NotFoundException.class)
                .satisfies(e -> assertEquals(((PulsarAdminException) e).getStatusCode(), 404));
    }
}
