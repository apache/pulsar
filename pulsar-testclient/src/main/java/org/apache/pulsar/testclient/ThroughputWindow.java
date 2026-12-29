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

import java.util.concurrent.atomic.LongAccumulator;

/** Measures aggregate rates from the first operation to the last completion across all workers. */
final class ThroughputWindow {
    private final LongAccumulator firstStart = new LongAccumulator(Long::min, Long.MAX_VALUE);
    private final LongAccumulator lastCompletion = new LongAccumulator(Long::max, Long.MIN_VALUE);

    void recordStart(long nanos) {
        firstStart.accumulate(nanos);
    }

    void recordCompletion(long nanos) {
        lastCompletion.accumulate(nanos);
    }

    double rate(long count) {
        long start = firstStart.get();
        long end = lastCompletion.get();
        // A run can stop during setup or before any operation has completed.
        return end > start ? count * 1e9 / (end - start) : 0;
    }
}
