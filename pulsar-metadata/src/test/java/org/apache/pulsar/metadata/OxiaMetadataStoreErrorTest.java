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
package org.apache.pulsar.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.PutResult;
import io.oxia.client.api.Version;
import io.oxia.client.api.exceptions.KeyAlreadyExistsException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.impl.oxia.OxiaMetadataStore;
import org.testng.annotations.Test;

@CustomLog
public class OxiaMetadataStoreErrorTest extends BaseMetadataStoreTest {

    @Test
    public void putPreservesWrappedParentLookupFailure() throws Exception {
        var oxiaClient = mock(AsyncOxiaClient.class);
        try (var metadataStore = new OxiaMetadataStore(oxiaClient, "test-identity")) {
            // The lookup failure must pass through convertException and createParents unchanged.
            var parentLookupFailure = new CompletionException(new MetadataStoreException("parent lookup failed"));
            when(oxiaClient.get("/parent", Set.of())).thenReturn(CompletableFuture.failedFuture(parentLookupFailure));

            Throwable childWriteFailure = metadataStore.put("/parent/child", new byte[0], Optional.empty())
                    .handle((ignored, error) -> error).get(5, TimeUnit.SECONDS);
            assertThat(childWriteFailure).isSameAs(parentLookupFailure);
        }
    }

    @Test
    public void putSucceedsWhenAnotherWriterCreatesParent() throws Exception {
        var oxiaClient = mock(AsyncOxiaClient.class);
        try (var metadataStore = new OxiaMetadataStore(oxiaClient, "test-identity")) {
            String parentPath = "/parent";
            String childPath = parentPath + "/child";
            when(oxiaClient.get(parentPath, Set.of())).thenReturn(CompletableFuture.completedFuture(null));
            // Wrap the conflict so createParents must recognize KeyAlreadyExistsException through both layers.
            var parentCreationConflict = new ExecutionException(new KeyAlreadyExistsException(parentPath));
            when(oxiaClient.put(eq(parentPath), any(), anySet()))
                    .thenReturn(CompletableFuture.failedFuture(parentCreationConflict));
            var childVersion = new Version(1, 1000, 1000, 0, Optional.empty(), Optional.empty());
            when(oxiaClient.put(eq(childPath), any(), anySet()))
                    .thenReturn(CompletableFuture.completedFuture(new PutResult(childPath, childVersion)));

            var childWriteResult = metadataStore.put(childPath, new byte[0], Optional.empty()).get(5, TimeUnit.SECONDS);
            verify(oxiaClient).put(eq(parentPath), any(), anySet());
            assertThat(childWriteResult.getPath()).isEqualTo(childPath);
        }
    }

    @Test
    public void emptyStoreTest() throws Exception {
        String metadataStoreUrl = "oxia://" + getOxiaServerConnectString();
        String prefix = newKey();
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(metadataStoreUrl,
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        oxiaServer.close();
        try {
            store.exists(prefix + "/non-existing-key").join();
            fail("Expected an exception because the metadata store server has been closed.");
        } catch (Exception ex) {
            Throwable actEx = FutureUtil.unwrapCompletionException(ex);
            assertTrue(actEx instanceof MetadataStoreException);
        }
    }
}
