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
package org.apache.pulsar.common.util.collections;

import static org.assertj.core.api.Assertions.assertThat;
import org.testng.annotations.Test;

public class ConcurrentBitSetTest {

    @Test(timeOut = 10000)
    public void testSetSingleBitWithBoolean() {
        ConcurrentBitSet bits = new ConcurrentBitSet();
        bits.set(64, true);
        assertThat(bits.get(64)).isTrue();

        bits.set(64, false);
        assertThat(bits.get(64)).isFalse();
    }

    @Test(timeOut = 10000)
    public void testSetRangeWithBooleanAcrossWordBoundary() {
        ConcurrentBitSet bits = new ConcurrentBitSet();
        bits.set(62, 66, true);
        assertThat(bits.nextSetBit(0)).isEqualTo(62);
        assertThat(bits.nextClearBit(62)).isEqualTo(66);

        bits.set(63, 65, false);
        assertThat(bits.get(62)).isTrue();
        assertThat(bits.get(65)).isTrue();
        assertThat(bits.cardinality()).isEqualTo(2);
    }
}
