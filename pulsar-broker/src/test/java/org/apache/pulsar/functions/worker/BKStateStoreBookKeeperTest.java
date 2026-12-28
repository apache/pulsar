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
package org.apache.pulsar.functions.worker;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.pulsar.common.util.PortManager;
import org.apache.pulsar.functions.instance.state.BKStateStoreProviderImpl;
import org.apache.pulsar.functions.instance.state.DefaultStateStore;
import org.apache.pulsar.functions.instance.state.StateStoreProvider;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests {@link BKStateStoreProviderImpl} against a real BookKeeper table service, which routes each request to a
 * storage container by the headers the client sends.
 */
@Test(groups = "functions-worker")
public class BKStateStoreBookKeeperTest {

    private int streamStoragePort;
    private LocalBookkeeperEnsemble bkEnsemble;
    private StateStoreProvider provider;

    @BeforeClass
    void setup() throws Exception {
        streamStoragePort = PortManager.nextLockedFreePort();
        bkEnsemble = new LocalBookkeeperEnsemble(1, 0, 0, streamStoragePort, null, null, true, null);
        bkEnsemble.start(true);
        provider = new BKStateStoreProviderImpl();
        provider.init(Map.of(BKStateStoreProviderImpl.STATE_STORAGE_SERVICE_URL,
                "bk://127.0.0.1:" + streamStoragePort));
    }

    @AfterClass(alwaysRun = true)
    void cleanup() throws Exception {
        if (provider != null) {
            provider.close();
            provider = null;
        }
        if (bkEnsemble != null) {
            bkEnsemble.stop();
            bkEnsemble = null;
        }
        PortManager.releaseLockedPort(streamStoragePort);
    }

    @Test
    public void testStateStoreOperations() throws Exception {
        DefaultStateStore store = provider.getStateStore("public", "default", "state-store-operations");

        store.incrCounter("counter", 1);
        store.incrCounter("counter", 2);
        assertThat(store.getCounter("counter")).isEqualTo(3);

        store.put("key", ByteBuffer.wrap("value".getBytes(UTF_8)));
        assertThat(store.get("key")).isEqualTo(ByteBuffer.wrap("value".getBytes(UTF_8)));

        store.delete("key");
        assertThat(store.get("key")).isNull();
    }
}
