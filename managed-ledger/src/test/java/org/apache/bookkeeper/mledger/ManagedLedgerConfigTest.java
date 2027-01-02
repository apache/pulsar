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
package org.apache.bookkeeper.mledger;

import static org.testng.Assert.assertEquals;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class ManagedLedgerConfigTest {

    @Test
    public void testInactiveLedgerRollOverTimeLongerThanIntMaxMillis() {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setInactiveLedgerRollOverTime(30, TimeUnit.DAYS);
        assertEquals(config.getInactiveLedgerRollOverTimeMs(), TimeUnit.DAYS.toMillis(30));

        config.setInactiveLedgerRollOverTime(60, TimeUnit.DAYS);
        assertEquals(config.getInactiveLedgerRollOverTimeMs(), TimeUnit.DAYS.toMillis(60));
    }

    @Test
    public void testMinimumRolloverTimeLongerThanIntMaxMillis() {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaximumRolloverTime(60, TimeUnit.DAYS);
        config.setMinimumRolloverTime(30, TimeUnit.DAYS);
        assertEquals(config.getMinimumRolloverTimeMs(), TimeUnit.DAYS.toMillis(30));
        assertEquals(config.getMaximumRolloverTimeMs(), TimeUnit.DAYS.toMillis(60));
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testMinimumRolloverTimeExceedingMaximumIsRejected() {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMinimumRolloverTime(30, TimeUnit.DAYS);
    }
}
