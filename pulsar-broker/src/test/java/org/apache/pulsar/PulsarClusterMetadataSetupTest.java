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
package org.apache.pulsar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.Test;
import picocli.CommandLine.Option;

@CustomLog
public class PulsarClusterMetadataSetupTest {
    @Test(timeOut = 10_000)
    public void testCreateMetadataNodePreservesExistingData() throws Exception {
        try (var metadataStore = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build())) {
            String nodePath = "/bookies";
            byte[] existingNodeData = {1};
            byte[] replacementNodeData = {2};
            PulsarClusterMetadataSetup.createMetadataNode(metadataStore, nodePath, existingNodeData);

            PulsarClusterMetadataSetup.createMetadataNode(metadataStore, nodePath, replacementNodeData);

            assertThat(metadataStore.get(nodePath).get(5, TimeUnit.SECONDS).orElseThrow().getValue())
                    .isEqualTo(existingNodeData);
        }
    }

    @Test(timeOut = 10_000)
    public void testCreateMetadataNodeIgnoresWrappedBadVersionException() throws Exception {
        var metadataStore = mock(MetadataStore.class);
        String nodePath = "/bookies";
        byte[] nodeData = {1};
        // Simulate forwarding a previous get() failure so createMetadataNode's get() adds a second wrapper.
        var wrappedBadVersionException =
                new ExecutionException(new MetadataStoreException.BadVersionException(nodePath));
        when(metadataStore.put(nodePath, nodeData, Optional.of(-1L)))
                .thenReturn(CompletableFuture.failedFuture(wrappedBadVersionException));

        PulsarClusterMetadataSetup.createMetadataNode(metadataStore, nodePath, nodeData);

        verify(metadataStore).put(nodePath, nodeData, Optional.of(-1L));
    }

    @Test(timeOut = 10_000)
    public void testCreateMetadataNodePropagatesInvalidPath() throws Exception {
        try (var metadataStore = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build())) {
            assertThatThrownBy(() -> PulsarClusterMetadataSetup.createMetadataNode(
                    metadataStore, "relative", new byte[0]))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(MetadataStoreException.InvalidPathException.class);
        }
    }

    @Test
    public void testMainGenerateDocs() throws Exception {
        PrintStream oldStream = System.out;
        try {
            ByteArrayOutputStream baoStream = new ByteArrayOutputStream();
            System.setOut(new PrintStream(baoStream));

            Class argumentsClass =
                    Class.forName("org.apache.pulsar.PulsarClusterMetadataSetup$Arguments");

            PulsarClusterMetadataSetup.main(new String[]{"-cs", "cs", "-uw", "uw", "-zk", "zk", "-c", "c", "-g"});

            String message = baoStream.toString();

            Field[] fields = argumentsClass.getDeclaredFields();
            for (Field field : fields) {
                boolean fieldHasAnno = field.isAnnotationPresent(Option.class);
                if (fieldHasAnno) {
                    Option fieldAnno = field.getAnnotation(Option.class);
                    String[] names = fieldAnno.names();
                    if (names.length == 0 || fieldAnno.hidden()) {
                        continue;
                    }
                    String nameStr = Arrays.asList(names).toString();
                    nameStr = nameStr.substring(1, nameStr.length() - 1);
                    assertTrue(message.indexOf(nameStr) > 0, nameStr);
                }
            }
        } finally {
            System.setOut(oldStream);
        }
    }
}
