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
import org.testng.annotations.Test;

public class SizeUnitTest {

    @Test
    public void testSameUnitPreservesLargeValues() {
        assertThat(SizeUnit.GIGA_BYTES.toGigaBytes(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
        assertThat(SizeUnit.KILO_BYTES.toKiloBytes(Long.MIN_VALUE)).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    public void testConvertToSmallerUnitsWithoutOverflowingBytes() {
        long gigabytes = 1L << 34;
        assertThat(SizeUnit.GIGA_BYTES.toMegaBytes(gigabytes)).isEqualTo(1L << 44);
        assertThat(SizeUnit.GIGA_BYTES.toKiloBytes(gigabytes)).isEqualTo(1L << 54);
    }

    @Test
    public void testConvertToLargerUnitsTruncatesTowardZero() {
        assertThat(SizeUnit.KILO_BYTES.toMegaBytes(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE / 1024);
        assertThat(SizeUnit.KILO_BYTES.toMegaBytes(-Long.MAX_VALUE)).isEqualTo(-Long.MAX_VALUE / 1024);
    }
}
