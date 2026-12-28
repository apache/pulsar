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
package org.apache.pulsar.common.util;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Instant;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DateFormatterTest {

    @DataProvider
    public static Object[][] timestampsDuringDaylightSavingOverlap() {
        return new Object[][] {
                {"2024-11-03T01:30:00.123-04:00", Instant.parse("2024-11-03T05:30:00.123Z")},
                {"2024-11-03T01:30:00.123-05:00", Instant.parse("2024-11-03T06:30:00.123Z")}
        };
    }

    @Test(dataProvider = "timestampsDuringDaylightSavingOverlap")
    public void testExplicitOffsetDuringDaylightSavingOverlap(String timestamp, Instant expected) {
        long expectedMillis = expected.toEpochMilli();
        assertThat(DateFormatter.parse(timestamp)).as("parsing %s", timestamp).isEqualTo(expectedMillis);
        assertThat(DateFormatter.parse(DateFormatter.format(expectedMillis)))
                .as("round trip for %s", expected).isEqualTo(expectedMillis);
    }
}
