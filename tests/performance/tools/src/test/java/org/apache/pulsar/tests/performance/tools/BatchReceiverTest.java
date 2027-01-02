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
package org.apache.pulsar.tests.performance.tools;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.testng.annotations.Test;

public class BatchReceiverTest {
    /** A message, and the time that passes until it arrives. */
    private record Arrival(int message, long afterMillis) {
    }

    private final Queue<Arrival> arrivals = new ArrayDeque<>();
    private long nowNanos;

    private BatchReceiver<Integer> receiver(int maxMessages, Predicate<Integer> process) {
        return new BatchReceiver<>(new BatchReceiver.Source<>() {
            @Override
            public Integer receive() {
                Arrival arrival = arrivals.remove();
                nowNanos += TimeUnit.MILLISECONDS.toNanos(arrival.afterMillis());
                return arrival.message();
            }

            @Override
            public Integer receive(Duration timeout) {
                Arrival next = arrivals.peek();
                if (next == null || TimeUnit.MILLISECONDS.toNanos(next.afterMillis()) > timeout.toNanos()) {
                    nowNanos += timeout.toNanos();
                    return null;
                }
                return receive();
            }
        }, process, maxMessages, Duration.ofMillis(100), () -> nowNanos);
    }

    @Test
    public void endsABatchAtItsMessages() throws Exception {
        for (int i = 0; i < 5; i++) {
            arrivals.add(new Arrival(i, 1));
        }
        BatchReceiver<Integer> receiver = receiver(2, message -> true);

        assertThat(receiver.next()).containsExactly(0, 1);
        assertThat(receiver.next()).containsExactly(2, 3);
        // the last message isn't kept back
        assertThat(receiver.next()).containsExactly(4);
    }

    @Test
    public void endsWithAnEmptyBatchWhenNoMoreMessagesCome() throws Exception {
        BatchReceiver<Integer> receiver = new BatchReceiver<>(new BatchReceiver.Source<Integer>() {
            @Override
            public Integer receive() {
                return null;
            }

            @Override
            public Integer receive(Duration timeout) {
                throw new AssertionError("The first message comes from receive()");
            }
        }, message -> true, 2, Duration.ofMillis(100), System::nanoTime);
        assertThat(receiver.next()).isEmpty();
    }

    @Test
    public void countsTheTimeFromTheFirstMessage() throws Exception {
        // the wait for the first message doesn't count, and a later message doesn't extend the time
        arrivals.addAll(List.of(new Arrival(0, 5_000), new Arrival(1, 60), new Arrival(2, 60)));
        BatchReceiver<Integer> receiver = receiver(10, message -> true);

        assertThat(receiver.next()).containsExactly(0, 1);
        assertThat(TimeUnit.NANOSECONDS.toMillis(nowNanos)).isEqualTo(5_100);
        assertThat(receiver.next()).containsExactly(2);
    }

    @Test
    public void leavesOutInvalidMessages() throws Exception {
        arrivals.addAll(List.of(new Arrival(1, 0), new Arrival(2, 0), new Arrival(3, 0), new Arrival(4, 0)));

        assertThat(receiver(2, message -> message % 2 == 0).next()).containsExactly(2, 4);
    }

    @Test
    public void makesBatchesOfOneMessage() throws Exception {
        arrivals.addAll(List.of(new Arrival(1, 0), new Arrival(2, 0)));
        BatchReceiver<Integer> receiver = receiver(1, message -> true);

        assertThat(receiver.next()).containsExactly(1);
        assertThat(receiver.next()).containsExactly(2);
    }
}
