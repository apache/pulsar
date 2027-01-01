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
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class ReceivePaceTest {
    @Test
    public void keepsTheRate() {
        ReceivePace pace = new ReceivePace(1_000, 0);
        long now = 0;
        for (int i = 0; i < 10_000; i++) {
            now += pace.nextWaitNanos(now);
        }
        assertThat(now).isBetween(TimeUnit.MILLISECONDS.toNanos(9_990), TimeUnit.SECONDS.toNanos(10));
        // After a second without a message, it doesn't receive a second's messages at once
        long later = now + TimeUnit.SECONDS.toNanos(1);
        long waited = 0;
        for (int i = 0; i < 1_000; i++) {
            waited += pace.nextWaitNanos(later + waited);
        }
        assertThat(waited).isGreaterThan(TimeUnit.MILLISECONDS.toNanos(980));
    }

    @Test(timeOut = 10_000)
    public void aClosingPodEndsTheWait() {
        // a message per 100 s
        ReceivePace pace = new ReceivePace(0.01, System.nanoTime());
        pace.await(() -> false);
        pace.await(() -> true);
    }
}
