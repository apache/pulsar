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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SegmentRangeRouterTest {
    @DataProvider
    public static Object[][] partitions() {
        // 3 leaves a remainder of the hash space to the last range
        return new Object[][] {{1}, {3}, {4}, {16}, {64}};
    }

    @Test(dataProvider = "partitions")
    public void routesAKeyByTheSegmentsHashRangesAndSpreadsTheDevices(int partitions) {
        int rangeSize = 65_536 / partitions;
        long[] messages = new long[partitions];
        int devices = 100_000;
        for (int device = 0; device < devices; device++) {
            String key = "device-" + device;
            int partition = SegmentRangeRouter.partition(key, partitions);
            messages[partition]++;
            int start = partition * rangeSize;
            int end = partition == partitions - 1 ? 65_535 : start + rangeSize - 1;
            assertThat(ScalableTopicHashing.segmentHash(ScalableTopicHashing.murmur(
                    key.getBytes(StandardCharsets.UTF_8)))).isBetween(start, end);
        }
        double mean = devices / (double) partitions;
        assertThat(Arrays.stream(messages).max().orElseThrow()).isLessThan((long) (mean * 1.1) + 1);
        assertThat(Arrays.stream(messages).min().orElseThrow()).isGreaterThan((long) (mean * 0.9) - 1);
    }
}
