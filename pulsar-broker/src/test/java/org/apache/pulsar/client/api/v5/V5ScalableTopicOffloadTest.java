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
package org.apache.pulsar.client.api.v5;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.LongRunningProcessStatus.Status;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class V5ScalableTopicOffloadTest extends V5ClientBaseTest {

    @DataProvider
    public Object[][] encodedTopicNames() {
        return new Object[][] {{"a b", "a%20b"}, {"café", "caf%C3%A9"}};
    }

    @Test(dataProvider = "encodedTopicNames")
    public void testOffloadDecodesTopicNameOnce(String localName, String encodedName) throws Exception {
        var topics = admin.scalableTopics();
        String prefix = "topic://" + getNamespace() + "/";
        String topic = prefix + localName;
        String other = prefix + encodedName;
        topics.createScalableTopic(topic, 2);
        topics.createScalableTopic(other, 2);

        // Without an appendable offloader, only the targeted segments should transition to ERROR.
        topics.triggerSegmentOffload(topic, 0);
        assertEquals(topics.segmentOffloadStatus(other, 0).getStatus(), Status.NOT_RUN);
        assertEquals(topics.segmentOffloadStatus(topic, 0).getStatus(), Status.ERROR);
        assertEquals(topics.offloadStatus(topic).get(1L).getStatus(), Status.NOT_RUN);

        topics.triggerOffload(topic);
        assertEquals(topics.offloadStatus(topic).get(1L).getStatus(), Status.ERROR);
        assertEquals(topics.offloadStatus(other).get(1L).getStatus(), Status.NOT_RUN);
    }

    @Test
    public void testOffloadAcrossSplit() throws Exception {
        String topic = newScalableTopic(1);
        var topics = admin.scalableTopics();
        topics.createSubscription(topic, "retain", ScalableSubscriptionType.QUEUE);
        try (var producer = v5Client.newProducer(Schema.string()).topic(topic).create()) {
            // Entry 0 alone would also pass with the writable ledger boundary.
            producer.newMessage().value("first").send();
            producer.newMessage().value("second").send();
        }
        String name = topics.getStats(topic).getLayout().getSegments().get(0L).getName();
        var parent = (PersistentTopic) getTopicReference(name).orElseThrow();
        var offloader = mock(LedgerOffloader.class);
        when(offloader.getOffloadDriverName()).thenReturn("mock");
        when(offloader.isAppendable()).thenReturn(true);
        var upload = new CompletableFuture<Void>();
        when(offloader.offload(any(), any(), any())).thenReturn(upload);
        parent.getManagedLedger().getConfig().setLedgerOffloader(offloader);

        assertEquals(topics.segmentOffloadStatus(topic, 0).getStatus(), Status.NOT_RUN);
        topics.triggerSegmentOffload(topic, 0);
        assertEquals(topics.segmentOffloadStatus(topic, 0).getStatus(), Status.SUCCESS);
        verify(offloader, never()).offload(any(), any(), any());

        topics.splitSegment(topic, 0);
        topics.triggerSegmentOffload(topic, 0);
        try {
            // A conflict on the parent must not prevent the children from being triggered.
            assertThrows(PulsarAdminException.ConflictException.class, () -> topics.triggerOffload(topic));
            var statuses = topics.offloadStatus(topic);
            assertEquals(statuses.keySet(), Set.of(0L, 1L, 2L));
            assertEquals(statuses.get(0L).getStatus(), Status.RUNNING);
            // The children have no appendable offloader.
            assertEquals(statuses.get(1L).getStatus(), Status.ERROR);
            assertEquals(statuses.get(2L).getStatus(), Status.ERROR);
            assertThrows(PulsarAdminException.ConflictException.class, () -> topics.triggerSegmentOffload(topic, 0));
        } finally {
            upload.complete(null);
        }
        Awaitility.await().untilAsserted(() ->
                assertEquals(topics.segmentOffloadStatus(topic, 0).getStatus(), Status.SUCCESS));
        verify(offloader).offload(any(), any(), any());
        var stats = topics.getSegmentStats(topic, 0);
        assertTrue(stats.getStorageSize() > 0);
        assertEquals(stats.getOffloadedStorageSize(), stats.getStorageSize());
        assertThrows(PulsarAdminException.NotFoundException.class, () -> topics.triggerSegmentOffload(topic, 99));
        assertThrows(PulsarAdminException.NotFoundException.class, () -> topics.offloadStatus(topic + "-missing"));
    }

    @Test
    public void testActiveSegmentWithEmptyCurrentLedger() throws Exception {
        String topic = newScalableTopic(1);
        var topics = admin.scalableTopics();
        topics.createSubscription(topic, "retain", ScalableSubscriptionType.QUEUE);
        try (var producer = v5Client.newProducer(Schema.string()).topic(topic).create()) {
            producer.newMessage().value("closed ledger").send();
        }
        String name = topics.getStats(topic).getLayout().getSegments().get(0L).getName();
        var segment = (PersistentTopic) getTopicReference(name).orElseThrow();
        var ledger = segment.getManagedLedger();
        ledger.getConfig().setMaxEntriesPerLedger(1);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ledger.rollCurrentLedgerIfFull();
        Awaitility.await().until(() -> ledger.getLedgersInfo().size() == 2);

        var offloader = mock(LedgerOffloader.class);
        when(offloader.getOffloadDriverName()).thenReturn("mock");
        when(offloader.isAppendable()).thenReturn(true);
        when(offloader.offload(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        ledger.getConfig().setLedgerOffloader(offloader);
        topics.triggerSegmentOffload(topic, 0);
        Awaitility.await().untilAsserted(() ->
                assertEquals(topics.segmentOffloadStatus(topic, 0).getStatus(), Status.SUCCESS));
        verify(offloader).offload(any(), any(), any());
        assertTrue(topics.getSegmentStats(topic, 0).getOffloadedStorageSize() > 0);
    }
}
