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
package org.apache.pulsar.metadata.impl;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.EnumSet;
import java.util.Optional;
import lombok.Cleanup;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ZKMetadataStoreSequenceNumberTest {

    @Test(timeOut = 30_000)
    public void testReadsTheNumberOfTheNextSequentialChild() throws Exception {
        @Cleanup
        TestZKServer zks = new TestZKServer();
        @Cleanup
        ZKMetadataStore store = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        store.put("/parent", new byte[0], Optional.of(-1L)).get();
        assertThat(nextSequenceNumber(store)).isZero();

        String first = createSequentialChild(store);
        createSequentialChild(store);
        store.delete(first, Optional.empty()).get();
        assertThat(nextSequenceNumber(store)).isEqualTo(2);
        assertThat(createSequentialChild(store)).isEqualTo("/parent/child-0000000002");
        assertThat(nextSequenceNumber(store)).isEqualTo(3);
    }

    @DataProvider
    public Object[][] createdChildren() {
        return new Object[][] {{0}, {1 << 30}, {Integer.MAX_VALUE - 1}, {Integer.MAX_VALUE}};
    }

    @Test(dataProvider = "createdChildren")
    public void testNumberOfTheNextSequentialChildOfAnOverflowedCversion(int created) {
        for (int numChildren : new int[] {0, 1, 1000}) {
            // as ZooKeeper's DataNode.copyStat() computes it
            int cversion = created * 2 - numChildren;
            assertThat(ZKMetadataStore.nextSequenceNumber(cversion, numChildren)).isEqualTo(created);
        }
    }

    private static int nextSequenceNumber(ZKMetadataStore store) throws Exception {
        return store.getSequencedNode("/parent").get().orElseThrow().nextSequenceNumber();
    }

    private static String createSequentialChild(ZKMetadataStore store) throws Exception {
        return store.put("/parent/child-", new byte[0], Optional.of(-1L), EnumSet.of(CreateOption.Sequential))
                .get().getPath();
    }
}
