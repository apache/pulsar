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
package org.apache.pulsar.broker.service;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerInterceptorLifecycleTest {

    private static final class Entity {
        volatile int state = BrokerInterceptorLifecycle.NEW;
    }

    private static final AtomicIntegerFieldUpdater<Entity> UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Entity.class, "state");

    @Test
    public void testCreateThenClose() {
        Entity entity = new Entity();
        assertTrue(BrokerInterceptorLifecycle.startCreate(UPDATER, entity));
        assertFalse(BrokerInterceptorLifecycle.startCreate(UPDATER, entity), "create runs at most once");
        assertFalse(BrokerInterceptorLifecycle.finishCreate(UPDATER, entity), "no close was requested");
        assertTrue(BrokerInterceptorLifecycle.claimClose(UPDATER, entity));
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity), "close is delivered once");
    }

    @Test
    public void testCloseBeforeCreateSkipsBoth() {
        Entity entity = new Entity();
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity), "nothing was created");
        assertFalse(BrokerInterceptorLifecycle.startCreate(UPDATER, entity), "create is skipped after close");
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity));
    }

    @Test
    public void testCreatedBitsBeyondLongMask() {
        long mask = 0;
        long[] overflow = null;
        mask |= 1L;
        mask |= 1L << 63;
        overflow = BrokerInterceptorLifecycle.setOverflowBit(overflow, 64);
        assertEquals(overflow.length, 1);
        overflow = BrokerInterceptorLifecycle.setOverflowBit(overflow, 130);
        assertEquals(overflow.length, 2, "the overflow array grows to hold index 130");

        for (int index : new int[] {0, 63, 64, 130}) {
            assertTrue(BrokerInterceptorLifecycle.isCreatedBitSet(mask, overflow, index), "index " + index);
        }
        for (int index : new int[] {1, 62, 65, 127, 128, 129, 131, 200}) {
            assertFalse(BrokerInterceptorLifecycle.isCreatedBitSet(mask, overflow, index), "index " + index);
        }
        assertFalse(BrokerInterceptorLifecycle.isCreatedBitSet(0, null, 64), "no overflow array means not set");
    }

    @Test
    public void testCloseDuringCreateIsDeferredUntilCreateFinishes() {
        Entity entity = new Entity();
        assertTrue(BrokerInterceptorLifecycle.startCreate(UPDATER, entity));
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity), "close is deferred while creating");
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity), "a repeated close stays deferred");
        assertTrue(BrokerInterceptorLifecycle.finishCreate(UPDATER, entity), "the deferred close is reported");
        assertTrue(BrokerInterceptorLifecycle.claimClose(UPDATER, entity));
        assertFalse(BrokerInterceptorLifecycle.claimClose(UPDATER, entity), "close is delivered once");
    }
}
