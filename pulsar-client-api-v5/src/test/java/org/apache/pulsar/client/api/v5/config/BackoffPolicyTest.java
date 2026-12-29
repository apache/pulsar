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
package org.apache.pulsar.client.api.v5.config;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import java.time.Duration;
import org.testng.annotations.Test;

public class BackoffPolicyTest {

    @Test
    public void testRejectsNaNMultiplier() {
        BackoffPolicy.Builder builder = BackoffPolicy.builder()
                .initialInterval(Duration.ofSeconds(1))
                .maxInterval(Duration.ofSeconds(10))
                .multiplier(Double.NaN);

        assertThatIllegalArgumentException().isThrownBy(builder::build)
                .withMessage("multiplier must be >= 1.0");
    }

    @Test
    public void testRejectsNaNJitterPercent() {
        BackoffPolicy.Builder builder = BackoffPolicy.builder()
                .initialInterval(Duration.ofSeconds(1))
                .maxInterval(Duration.ofSeconds(10))
                .jitterPercent(Double.NaN);

        assertThatIllegalArgumentException().isThrownBy(builder::build)
                .withMessage("jitterPercent must be in [0, 100]");
    }
}
