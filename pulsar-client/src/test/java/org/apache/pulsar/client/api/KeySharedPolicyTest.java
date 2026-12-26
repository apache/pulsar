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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.List;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class KeySharedPolicyTest {

    @Test
    public void testAutoSplit() {

        KeySharedPolicy policy = KeySharedPolicy.autoSplitHashRange();
        Assert.assertEquals(2 << 15, policy.getHashRangeTotal());

        policy.validate();
    }

    @Test
    public void testExclusiveHashRange() {

        KeySharedPolicy.KeySharedPolicySticky policy = KeySharedPolicy.stickyHashRange();
        Assert.assertEquals(2 << 15, policy.getHashRangeTotal());

        policy.ranges(Range.of(0, 0), Range.of(1, policy.getHashRangeTotal() - 1));
        policy.validate();
        Assert.assertEquals(policy.getRanges().size(), 2);
    }

    @DataProvider
    public Object[][] invalidHashRanges() {
        return new Object[][] {
                {List.of()},
                {List.of(Range.of(0, 9), Range.of(0, 5))},
                {List.of(Range.of(0, 1), Range.of(1, 2))},
                {List.of(Range.of(-1, 0))},
                {List.of(Range.of(0, KeySharedPolicy.DEFAULT_HASH_RANGE_SIZE))}
        };
    }

    @Test(dataProvider = "invalidHashRanges")
    public void testExclusiveHashRangeInvalid(List<Range> ranges) {
        KeySharedPolicy policy = KeySharedPolicy.stickyHashRange().ranges(ranges);
        assertThatThrownBy(policy::validate)
                .as("Invalid sticky hash ranges %s", ranges)
                .isInstanceOf(IllegalArgumentException.class);
    }
}
