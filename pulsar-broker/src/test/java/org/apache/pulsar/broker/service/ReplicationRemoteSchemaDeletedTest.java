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
package org.apache.pulsar.broker.service;

import static org.testng.Assert.assertEquals;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationRemoteSchemaDeletedTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    private String createTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/tp");
        admin1.topics().createNonPartitionedTopic(topic);
        waitReplicatorStarted(topic);
        return topic;
    }

    private long entriesOnRemote(String topic) throws Exception {
        return admin2.topics().getInternalStats(topic).numberOfEntries;
    }

    public static class Person {
        public String name;
    }

    @Test(timeOut = 120000)
    public void consumersCanReadTheNewTopic() throws Exception {
        String topic = createTopic();
        Person person = new Person();
        person.name = "a";
        try (Producer<Person> producer = client1.newProducer(Schema.AVRO(Person.class)).topic(topic).create()) {
            producer.send(person);
            Awaitility.await().untilAsserted(() -> assertEquals(entriesOnRemote(topic), 1));
            // Also deletes the schema. The replicator reconnects, which creates the topic again.
            admin2.topics().delete(topic, true);
            Awaitility.await().until(() -> admin2.topics().getList(replicatedNamespace).contains(topic));
            producer.send(person);
            Awaitility.await().untilAsserted(() -> assertEquals(entriesOnRemote(topic), 1));
        }
        try (Consumer<Person> consumer = client2.newConsumer(Schema.AVRO(Person.class)).topic(topic)
                .subscriptionName("s").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue().name, "a");
        }
    }
}
