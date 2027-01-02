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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "utils")
public class BookKeeperMetadataServiceUriUtilsTest {

    @DataProvider(name = "metadataStoreUris")
    public Object[][] metadataStoreUris() {
        return new Object[][] {
                {"metadata-store:zk:zk1:2181/ledgers", "zk+null://zk1:2181/ledgers/ledgers"},
                {"metadata-store:zk:zk1:2181;zk2:2181/ledgers",
                        "zk+null://zk1:2181,zk2:2181/ledgers/ledgers"},
                {"metadata-store:zk:zk1:2181,zk2:2181/chroot/ledgers",
                        "zk+null://zk1:2181,zk2:2181/chroot/ledgers/ledgers"},
                {"metadata-store:zk:zk1:2181", "zk+null://zk1:2181/ledgers"},
                {"metadata-store:zk:zk1:2181/", "zk+null://zk1:2181/ledgers"},
                {"metadata-store:zk:zk1:2181/ledgers?sessionTimeoutMillis=5000",
                        "zk+null://zk1:2181/ledgers/ledgers"},
                {"metadata-store:zk1:2181/ledgers", "zk+null://zk1:2181/ledgers/ledgers"},
                {"metadata-store:zk1:2181;zk2:2181", "zk+null://zk1:2181,zk2:2181/ledgers"},
                {"zk+null://zk1:2181;zk2:2181/chroot/ledgers",
                        "zk+null://zk1:2181;zk2:2181/chroot/ledgers"},
        };
    }

    @Test(dataProvider = "metadataStoreUris")
    public void testNormalizeToZooKeeperMetadataServiceUri(String metadataServiceUri, String expected) {
        assertEquals(BookKeeperMetadataServiceUriUtils.normalizeToZooKeeperMetadataServiceUri(metadataServiceUri),
                expected);
    }

    @Test
    public void testNullUriIsUnchanged() {
        assertNull(BookKeeperMetadataServiceUriUtils.normalizeToZooKeeperMetadataServiceUri(null));
    }

    @DataProvider(name = "invalidUris")
    public Object[][] invalidUris() {
        return new Object[][] {
                {"metadata-store:"},
                {"metadata-store:zk:"},
                {"metadata-store:zk:/ledgers"},
                {"metadata-store:zk://zk1:2181/ledgers"},
                {"metadata-store:zk:zk1:2181 /ledgers"},
                {"metadata-store:oxia://oxia-server:6648/bookkeeper"},
                {"metadata-store:memory:local"},
                {"metadata-store:rocksdb:/tmp/metadata"},
                {"metadata-store:etcd:localhost:2379"},
        };
    }

    @Test(dataProvider = "invalidUris")
    public void testRejectsUnsupportedOrInvalidUris(String metadataServiceUri) {
        IllegalArgumentException error = expectThrows(IllegalArgumentException.class,
                () -> BookKeeperMetadataServiceUriUtils.normalizeToZooKeeperMetadataServiceUri(metadataServiceUri));
        assertTrue(error.getMessage().contains(metadataServiceUri));
    }
}
