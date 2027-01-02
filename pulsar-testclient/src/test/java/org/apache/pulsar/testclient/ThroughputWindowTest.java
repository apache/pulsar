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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class ThroughputWindowTest {

    @Test
    public void usesTheEarliestStartAndLatestCompletionRegardlessOfRecordingOrder() {
        ThroughputWindow window = new ThroughputWindow();
        window.recordStart(TimeUnit.SECONDS.toNanos(2));
        window.recordStart(TimeUnit.SECONDS.toNanos(1));
        window.recordStart(TimeUnit.SECONDS.toNanos(3));
        window.recordCompletion(TimeUnit.SECONDS.toNanos(5));
        window.recordCompletion(TimeUnit.SECONDS.toNanos(4));

        assertThat(window.rate(20)).isEqualTo(5);
    }

    @Test
    public void reportsZeroWithoutAMeasurableInterval() {
        ThroughputWindow window = new ThroughputWindow();
        assertThat(window.rate(0)).isZero();
        window.recordStart(10);
        assertThat(window.rate(0)).isZero();
        window.recordCompletion(10);
        assertThat(window.rate(1)).isZero();
    }
}
