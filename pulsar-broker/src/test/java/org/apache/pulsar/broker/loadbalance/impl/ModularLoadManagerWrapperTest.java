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
package org.apache.pulsar.broker.loadbalance.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.LoadResourceQuotaUpdaterTask;
import org.apache.pulsar.broker.loadbalance.ModularLoadManager;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ModularLoadManagerWrapperTest {

    @Test
    public void periodicTaskStartsTheModularRoundWithoutWaiting() {
        ModularLoadManagerImpl modular = mock(ModularLoadManagerImpl.class);
        CompletableFuture<Void> round = new CompletableFuture<>();
        when(modular.writeBundleDataOnZooKeeperAsync()).thenReturn(round);
        AtomicReference<LoadManager> manager = new AtomicReference<>(new ModularLoadManagerWrapper(modular));

        new LoadResourceQuotaUpdaterTask(manager).run();

        verify(modular).writeBundleDataOnZooKeeperAsync();
        verify(modular, never()).writeBundleDataOnZooKeeper();
        assertThat(round).as("the task must return before the round completes").isNotDone();
    }

    @Test
    public void otherModularManagersKeepTheSynchronousWrite() {
        ModularLoadManager custom = mock(ModularLoadManager.class);
        AtomicReference<LoadManager> manager = new AtomicReference<>(new ModularLoadManagerWrapper(custom));

        new LoadResourceQuotaUpdaterTask(manager).run();

        verify(custom).writeBundleDataOnZooKeeper();
    }
}
