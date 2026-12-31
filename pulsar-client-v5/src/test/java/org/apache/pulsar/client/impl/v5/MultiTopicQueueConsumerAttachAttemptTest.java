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
package org.apache.pulsar.client.impl.v5;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.v5.MultiTopicQueueConsumer.AttachAttempt;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** The negative acks of messages that arrive while a namespace consumer is attaching the topic. */
public class MultiTopicQueueConsumerAttachAttemptTest {

    private List<MessageId> passedOn;
    private AttachAttempt<byte[]> attempt;

    @BeforeMethod
    @SuppressWarnings("unchecked")
    public void setup() {
        List<MessageId> passed = Collections.synchronizedList(new ArrayList<>());
        ScalableQueueConsumer<byte[]> consumer = mock(ScalableQueueConsumer.class);
        doAnswer(invocation -> passed.add(invocation.getArgument(0))).when(consumer).negativeAcknowledge(any());
        passedOn = passed;
        attempt = new AttachAttempt<>(consumer);
    }

    @Test
    public void passesOnTheLatestNegativeAckOfEachMessageOnceAttached() {
        MessageId latest = id(0);
        attempt.negativeAcknowledge(id(0));
        attempt.negativeAcknowledge(latest);
        attempt.negativeAcknowledge(id(1));
        assertEquals(attempt.waitingNegativeAcks(), 2);
        assertEquals(passedOn, List.of());

        attempt.succeeded();
        assertEquals(new HashSet<>(passedOn), new HashSet<>(List.of(id(0), id(1))));
        assertEquals(passedOn.size(), 2);
        assertSame(passedOn.get(passedOn.indexOf(latest)), latest);
        assertEquals(attempt.waitingNegativeAcks(), 0);

        // At once from now on.
        attempt.negativeAcknowledge(id(0));
        assertEquals(passedOn.size(), 3);
        assertEquals(attempt.waitingNegativeAcks(), 0);
    }

    @Test
    public void dropsNegativeAcksOfAFailedAttempt() {
        attempt.negativeAcknowledge(id(0));
        attempt.failed();
        attempt.negativeAcknowledge(id(1));
        assertEquals(attempt.waitingNegativeAcks(), 0);
        assertEquals(passedOn, List.of());
    }

    @Test
    public void passesOnEachNegativeAckOnceWhileTheTopicBecomesAttached() throws Exception {
        int threads = 4;
        int perThread = 200;
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        for (int round = 0; round < 100; round++) {
            setup();
            CyclicBarrier start = new CyclicBarrier(threads + 1);
            List<Future<?>> done = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int first = t * perThread;
                done.add(executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    for (int i = 0; i < perThread; i++) {
                        attempt.negativeAcknowledge(id(first + i));
                    }
                    return null;
                }));
            }
            start.await(30, TimeUnit.SECONDS);
            attempt.succeeded();
            for (Future<?> future : done) {
                future.get(30, TimeUnit.SECONDS);
            }
            assertEquals(passedOn.size(), threads * perThread);
            assertEquals(new HashSet<>(passedOn).size(), threads * perThread);
            assertEquals(attempt.waitingNegativeAcks(), 0);
        }
    }

    /** A new object each time, as for each delivery of a message. */
    private static MessageId id(int entry) {
        return new MessageIdV5(new MessageIdImpl(1, entry, -1), 0);
    }
}
