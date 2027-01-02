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
package org.apache.pulsar.broker.tools;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import io.oxia.testcontainers.OxiaContainer;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Option;
import org.testng.annotations.Test;

public class MetadataToolTest extends BaseMetadataStoreTest {

    private static int run(StringWriter out, String... args) {
        return MetadataTool.newCommandLine().setOut(new PrintWriter(out, true)).execute(args);
    }

    @Test(dataProvider = "impl")
    public void testPutAndGet(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();

            assertThat(run(new StringWriter(), "-md", url, "put", key, "value"))
                    .as(provider + ": put exit code").isZero();
            assertThat(store.get(key).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                    .as(provider + ": stored value").containsExactly("value".getBytes(UTF_8));

            StringWriter out = new StringWriter();
            assertThat(run(out, "get", "-md", url, key)).as(provider + ": get exit code").isZero();
            assertThat(out.toString()).as(provider + ": get output").isEqualTo("value" + System.lineSeparator());
        }
    }

    @Test(dataProvider = "impl")
    public void testPutFromFile(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        Path file = Files.createTempFile("metadata-tool", ".txt");
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            Files.writeString(file, "line1\nline2\n");
            String key = newKey();

            assertThat(run(new StringWriter(), "-md", url, "put", key, "-f", file.toString()))
                    .as(provider + ": put exit code").isZero();
            assertThat(store.get(key).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                    .as(provider + ": stored value").containsExactly(Files.readAllBytes(file));
        } finally {
            Files.delete(file);
        }
    }

    @Test(dataProvider = "impl")
    public void testPutFromRelativeFile(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        Path dir = Files.createTempDirectory("metadata-tool");
        Path file = Files.writeString(dir.resolve("value.txt"), "value");
        System.setProperty(MetadataTool.WORKING_DIR_PROPERTY, dir.toString());
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();

            assertThat(run(new StringWriter(), "-md", url, "put", key, "-f", "value.txt"))
                    .as(provider + ": put exit code").isZero();
            assertThat(store.get(key).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                    .as(provider + ": stored value").containsExactly("value".getBytes(UTF_8));
        } finally {
            System.clearProperty(MetadataTool.WORKING_DIR_PROPERTY);
            Files.delete(file);
            Files.delete(dir);
        }
    }

    @Test(dataProvider = "impl")
    public void testPutValueStartingWithAt(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        Path file = Files.createTempFile("metadata-tool", ".txt");
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            Files.writeString(file, "content");
            String key = newKey();
            String value = "@" + file;

            assertThat(run(new StringWriter(), "-md", url, "put", key, value))
                    .as(provider + ": put exit code").isZero();
            assertThat(store.get(key).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                    .as(provider + ": stored value").containsExactly(value.getBytes(UTF_8));
        } finally {
            Files.delete(file);
        }
    }

    @Test
    public void testPutRequiresValueOrFile() {
        assertThat(run(new StringWriter(), "-md", "memory:local", "put", newKey()))
                .as("neither value nor file").isEqualTo(2);
        assertThat(run(new StringWriter(), "-md", "memory:local", "put", newKey(), "value", "-f", "value.txt"))
                .as("both value and file").isEqualTo(2);
    }

    @Test(dataProvider = "impl")
    public void testMissingPath(String provider, Supplier<String> urlSupplier) {
        String url = urlSupplier.get();
        String key = newKey();

        assertThat(run(new StringWriter(), "-md", url, "get", key)).as(provider + ": get exit code").isEqualTo(1);
        assertThat(run(new StringWriter(), "-md", url, "delete", key)).as(provider + ": delete exit code").isEqualTo(1);
        assertThat(run(new StringWriter(), "-md", url, "delete", "-r", key))
                .as(provider + ": recursive delete exit code").isEqualTo(1);
        assertThat(run(new StringWriter(), "-md", url, "scan", key)).as(provider + ": scan exit code").isEqualTo(1);
    }

    @Test(dataProvider = "impl")
    public void testDelete(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();
            store.put(key, "value".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            assertThat(run(new StringWriter(), "-md", url, "delete", key)).as(provider + ": delete exit code").isZero();
            assertThat(store.get(key).get(10, TimeUnit.SECONDS)).as(provider + ": deleted value").isEmpty();
        }
    }

    @Test(dataProvider = "impl")
    public void testDeleteRecursive(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();
            store.put(key + "/a", "a".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
            store.put(key + "/b/c", "c".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            assertThat(run(new StringWriter(), "-md", url, "delete", "-r", key))
                    .as(provider + ": delete exit code").isZero();
            assertThat(store.get(key + "/a").get(10, TimeUnit.SECONDS)).as(provider + ": deleted child").isEmpty();
            assertThat(store.get(key + "/b/c").get(10, TimeUnit.SECONDS))
                    .as(provider + ": deleted grandchild").isEmpty();
        }
    }

    @Test
    public void testDeleteRecursiveRoot() {
        assertThat(run(new StringWriter(), "-md", "memory:local", "delete", "-r", "/"))
                .as("delete exit code").isEqualTo(2);
    }

    @Test(dataProvider = "impl")
    public void testScan(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();
            store.put(key + "/1", "v1".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
            store.put(key + "/2", "v2".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
            store.put(key + "/3/1", "v31".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            StringWriter out = new StringWriter();
            assertThat(run(out, "-md", url, "scan", key)).as(provider + ": scan exit code").isZero();
            assertThat(out.toString().lines()).as(provider + ": scan output")
                    .containsExactly(key, key + "/1", key + "/2", key + "/3", key + "/3/1");
        }
    }

    @Test(dataProvider = "impl")
    public void testScanValues(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();
            store.put(key + "/1", "v1".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
            store.put(key + "/2", "v2".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
            store.put(key + "/3/1", "v31".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            StringWriter out = new StringWriter();
            assertThat(run(out, "-md", url, "scan", "--values", key)).as(provider + ": scan exit code").isZero();
            assertThat(out.toString().lines()).as(provider + ": scan output")
                    .containsExactly(key, "", "", key + "/1", "v1", "", key + "/2", "v2", "", key + "/3", "", "",
                            key + "/3/1", "v31", "");
        }
    }

    @Test(dataProvider = "impl")
    public void testScanRoot(String provider, Supplier<String> urlSupplier) throws Exception {
        String url = urlSupplier.get();
        try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
            String key = newKey();
            store.put(key + "/1", "v1".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            StringWriter out = new StringWriter();
            assertThat(run(out, "-md", url, "scan", "/")).as(provider + ": scan exit code").isZero();
            assertThat(out.toString().lines()).as(provider + ": scan output")
                    .startsWith("/").containsSubsequence(key, key + "/1");
        }
    }

    @Test
    public void testGenerateDocs() {
        PrintStream oldStream = System.out;
        try {
            ByteArrayOutputStream baoStream = new ByteArrayOutputStream();
            System.setOut(new PrintStream(baoStream));

            assertThat(run(new StringWriter(), "gen-doc")).as("gen-doc exit code").isZero();
            assertThat(baoStream.toString()).contains("## get", "## put", "## delete", "## scan",
                    "-md, --metadata-store", "-r, --recursive", "-f, --file", "--values");
            assertThat(run(new StringWriter(), "get", newKey())).as("get exit code without --metadata-store")
                    .isEqualTo(2);
        } finally {
            System.setOut(oldStream);
        }
    }

    @Test
    public void testPartitionKey() throws Exception {
        try (OxiaContainer oxiaServer = OxiaTestServer.start(3)) {
            String url = "oxia://" + oxiaServer.getServiceAddress();
            try (MetadataStore store = MetadataStoreFactory.create(url, MetadataStoreConfig.builder().build())) {
                String partitionKey = "pk";
                Set<Option> options = Set.of(new Option.PartitionKey(partitionKey));
                String key;
                String path;
                // Until neither the path nor its parent hashes to the shard of the partition key: only the key
                // finds the record, and a delete with the key misses the parent, which the store writes without it
                do {
                    key = newKey();
                    path = key + "/record";
                    store.put(path, "value".getBytes(UTF_8), Optional.empty(), options).get(10, TimeUnit.SECONDS);
                } while (store.get(path).get(10, TimeUnit.SECONDS).isPresent()
                        || store.get(key, options).get(10, TimeUnit.SECONDS).isPresent());

                StringWriter out = new StringWriter();
                assertThat(run(out, "-md", url, "get", "--partition-key", partitionKey, path))
                        .as("get exit code").isZero();
                assertThat(out.toString()).as("get output").isEqualTo("value" + System.lineSeparator());

                out = new StringWriter();
                assertThat(run(out, "-md", url, "scan", "--values", "--partition-key", partitionKey, key))
                        .as("scan exit code").isZero();
                assertThat(out.toString().lines()).as("scan output").containsExactly(key, "", "", path, "value", "");

                // Until the record isn't on the shard of the other key, so a delete with that key can't reach it
                String otherPartitionKey;
                do {
                    otherPartitionKey = newKey();
                } while (store.get(path, Set.of(new Option.PartitionKey(otherPartitionKey))).get(10, TimeUnit.SECONDS)
                        .isPresent());
                assertThat(run(new StringWriter(), "-md", url, "delete", "-r", "--partition-key", otherPartitionKey,
                        path)).as("recursive delete exit code with another key").isEqualTo(1);

                assertThat(run(new StringWriter(), "-md", url, "put", "--partition-key", partitionKey, path, "new"))
                        .as("put exit code").isZero();
                assertThat(store.get(path, options).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                        .as("stored value").containsExactly("new".getBytes(UTF_8));
                assertThat(store.get(path).get(10, TimeUnit.SECONDS)).as("record on the shard of the path").isEmpty();

                assertThat(run(new StringWriter(), "-md", url, "delete", "--partition-key", partitionKey, path))
                        .as("delete exit code").isZero();
                assertThat(store.get(path, options).get(10, TimeUnit.SECONDS)).as("deleted value").isEmpty();

                store.put(path, "value".getBytes(UTF_8), Optional.empty(), options).get(10, TimeUnit.SECONDS);
                assertThat(run(new StringWriter(), "-md", url, "delete", "-r", "--partition-key", partitionKey, key))
                        .as("recursive delete exit code").isZero();
                assertThat(store.get(path, options).get(10, TimeUnit.SECONDS)).as("recursively deleted value")
                        .isEmpty();
                assertThat(store.get(key).get(10, TimeUnit.SECONDS)).as("recursively deleted parent").isEmpty();

                // Until a parent is on the shard of the partition key and its child isn't: a delete with the key
                // finds no children of the parent there
                do {
                    key = newKey();
                    path = key + "/a/b/record";
                    store.put(path, "value".getBytes(UTF_8), Optional.empty(), options).get(10, TimeUnit.SECONDS);
                } while (store.get(key + "/a", options).get(10, TimeUnit.SECONDS).isEmpty()
                        || store.get(key + "/a/b", options).get(10, TimeUnit.SECONDS).isPresent());

                assertThat(run(new StringWriter(), "-md", url, "delete", "--partition-key", partitionKey, key + "/a"))
                        .as("delete exit code with a parent on the shard of the key").isEqualTo(1);
                assertThat(store.get(key + "/a", options).get(10, TimeUnit.SECONDS)).as("kept parent").isPresent();

                assertThat(run(new StringWriter(), "-md", url, "delete", "-r", "--partition-key", partitionKey, key))
                        .as("recursive delete exit code with a parent on the shard of the key").isZero();
                assertThat(store.get(path, options).get(10, TimeUnit.SECONDS)).as("recursively deleted record")
                        .isEmpty();
                assertThat(store.get(key + "/a/b").get(10, TimeUnit.SECONDS))
                        .as("recursively deleted child of the parent on the shard of the key").isEmpty();

                // Until the record, written without the partition key, isn't on the shard of the key: a read with the
                // key misses it
                do {
                    path = newKey();
                    store.put(path, "value".getBytes(UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);
                } while (store.get(path, options).get(10, TimeUnit.SECONDS).isPresent());

                assertThat(run(new StringWriter(), "-md", url, "delete", "-r", "--partition-key", partitionKey, path))
                        .as("recursive delete exit code with a record written without the key").isZero();
                assertThat(store.get(path).get(10, TimeUnit.SECONDS)).as("recursively deleted record").isEmpty();
            }
        }
    }
}
