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
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class MetadataToolTest extends BaseMetadataStoreTest {

    private static int run(StringWriter out, String... args) {
        return new CommandLine(new MetadataTool()).setOut(new PrintWriter(out, true)).execute(args);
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
                    .containsExactly(key, "", key + "/1", "v1", key + "/2", "v2", key + "/3", "", key + "/3/1", "v31");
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

            assertThat(run(new StringWriter(), "-md", "memory:local", "gen-doc")).as("gen-doc exit code").isZero();
            assertThat(baoStream.toString()).contains("## get", "## put", "## delete", "## scan",
                    "-md, --metadata-store", "-r, --recursive", "-f, --file", "--values");
        } finally {
            System.setOut(oldStream);
        }
    }
}
