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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BatchReceivePolicyTest {

    @DataProvider
    public Object[][] batchReceiveTimeouts() {
        return new Object[][] {
                {1, TimeUnit.MICROSECONDS, 1L},
                {999_999, TimeUnit.NANOSECONDS, 1L},
                {1_000, TimeUnit.MICROSECONDS, 1L},
                {1_500, TimeUnit.MICROSECONDS, 1L},
                {2, TimeUnit.SECONDS, 2_000L},
                {0, TimeUnit.MILLISECONDS, 0L},
                {-1, TimeUnit.MILLISECONDS, 0L}
        };
    }

    @Test(dataProvider = "batchReceiveTimeouts")
    public void testBatchReceiveTimeoutMs(int timeout, TimeUnit unit, long expectedMs) {
        BatchReceivePolicy policy = BatchReceivePolicy.builder()
                .maxNumMessages(10)
                .timeout(timeout, unit)
                .build();
        policy.verify();

        assertThat(policy.getTimeoutMs()).as("timeout of %s %s", timeout, unit).isEqualTo(expectedMs);
    }
}
