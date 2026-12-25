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
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import org.apache.pulsar.docs.tools.CmdGenerateDocs;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Option.PartitionKey;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.ScopeType;
import picocli.CommandLine.Spec;

/**
 * <b>metadata</b> is used to read and modify the content of a metadata store.
 */
@Command(name = "metadata", description = "Read and modify the content of a metadata store",
        showDefaultValues = true, scope = ScopeType.INHERIT,
        subcommands = {MetadataTool.Get.class, MetadataTool.Put.class, MetadataTool.Delete.class,
                MetadataTool.Scan.class, MetadataTool.GenDoc.class})
public class MetadataTool {

    static final String WORKING_DIR_PROPERTY = "pulsar.metadata.working.dir";

    @Option(names = {"-md", "--metadata-store"}, description = "Metadata Store service url. eg: zk:my-zk:2181",
            required = true, scope = ScopeType.INHERIT)
    private String metadataStoreUrl;

    @Option(names = {"-mscp", "--metadata-store-config-path"}, description = "Metadata Store config path",
            scope = ScopeType.INHERIT)
    private String metadataStoreConfigPath;

    @Option(names = "--partition-key", description = "The partition key to use for every path that the command"
            + " reads or writes. Oxia keeps a record written with a partition key on the shard of that key and needs"
            + " the key to find it. The key selects a shard and doesn't filter the records. The other stores ignore"
            + " it", scope = ScopeType.INHERIT)
    private String partitionKey;

    @Option(names = {"-h", "--help"}, usageHelp = true, description = "Show this help message",
            scope = ScopeType.INHERIT)
    private boolean help;

    private MetadataStore createStore() throws MetadataStoreException {
        return MetadataStoreFactory.create(metadataStoreUrl,
                MetadataStoreConfig.builder().configFilePath(metadataStoreConfigPath).build());
    }

    private Set<org.apache.pulsar.metadata.api.Option> storeOptions() {
        return partitionKey == null ? Set.of() : Set.of(new PartitionKey(partitionKey));
    }

    private boolean exists(MetadataStore store, String path) throws Exception {
        return store.get(path, storeOptions()).get().isPresent()
                || !store.getChildren(path, storeOptions()).get().isEmpty();
    }

    @Command(name = "get", description = "Print the value stored at a path")
    static class Get implements Callable<Integer> {
        @ParentCommand
        private MetadataTool tool;

        @Spec
        private CommandSpec spec;

        @Parameters(description = "The path to read")
        private String path;

        @Override
        public Integer call() throws Exception {
            try (MetadataStore store = tool.createStore()) {
                GetResult result = store.get(path, tool.storeOptions()).get()
                        .orElseThrow(() -> new MetadataStoreException.NotFoundException(path));
                spec.commandLine().getOut().println(new String(result.getValue(), UTF_8));
            }
            return 0;
        }
    }

    @Command(name = "put", description = "Store a value at a path. The secondary indexes of an existing record are"
            + " not kept")
    static class Put implements Callable<Integer> {
        @ParentCommand
        private MetadataTool tool;

        @Spec
        private CommandSpec spec;

        @Parameters(index = "0", description = "The path to write")
        private String path;

        @Parameters(index = "1", arity = "0..1", description = "The value to store")
        private String value;

        @Option(names = {"-f", "--file"}, description = "Read the value from a file")
        private Path file;

        @Override
        public Integer call() throws Exception {
            if ((value == null) == (file == null)) {
                throw new ParameterException(spec.commandLine(), "Specify either a value or --file");
            }
            byte[] data = value != null ? value.getBytes(UTF_8)
                    : Files.readAllBytes(Path.of(System.getProperty(WORKING_DIR_PROPERTY, "")).resolve(file));
            try (MetadataStore store = tool.createStore()) {
                store.put(path, data, Optional.empty(), tool.storeOptions()).get();
            }
            return 0;
        }
    }

    @Command(name = "delete", description = "Delete a path")
    static class Delete implements Callable<Integer> {
        @ParentCommand
        private MetadataTool tool;

        @Spec
        private CommandSpec spec;

        @Parameters(description = "The path to delete")
        private String path;

        @Option(names = {"-r", "--recursive"}, description = "Also delete all the paths below it. With"
                + " --partition-key, it deletes the records of all the keys below the path, not only of that key, and"
                + " fails if it can't reach some of them")
        private boolean recursive;

        @Override
        public Integer call() throws Exception {
            // The store builds the child paths of / as //child, so it would delete nothing
            if (recursive && "/".equals(path)) {
                throw new ParameterException(spec.commandLine(),
                        "Can't delete / recursively, delete the paths below it instead");
            }
            try (MetadataStore store = tool.createStore()) {
                if (!recursive) {
                    // The delete with the key looks for children only on the shard of the key, getChildren on all
                    if (tool.partitionKey != null && !store.getChildren(path).get().isEmpty()) {
                        throw new MetadataStoreException.NotEmptyException(path);
                    }
                    store.delete(path, Optional.empty(), tool.storeOptions()).get();
                } else if (!tool.exists(store, path) && store.get(path).get().isEmpty()) {
                    // The walks below also delete the record written without the key
                    throw new MetadataStoreException.NotFoundException(path);
                } else if (tool.partitionKey == null) {
                    store.deleteRecursive(path).get();
                } else {
                    deleteRecursive(store, path);
                }
            }
            return 0;
        }

        // A delete with the key looks for children only on the shard of the key, so it can remove a parent whose
        // children are on other shards. The one without the key looks on all the shards and fails on such a parent,
        // and it also deletes the parents, which the store writes without the key
        private void deleteRecursive(MetadataStore store, String path) throws Exception {
            for (String child : store.getChildren(path).get()) {
                deleteRecursive(store, path + "/" + child);
            }
            store.deleteIfExists(path, Optional.empty()).get();
            store.deleteIfExists(path, Optional.empty(), tool.storeOptions()).get();
        }
    }

    @Command(name = "scan", description = "Print a path and all the paths below it")
    static class Scan implements Callable<Integer> {
        @ParentCommand
        private MetadataTool tool;

        @Spec
        private CommandSpec spec;

        @Parameters(description = "The path to scan")
        private String path;

        @Option(names = "--values", description = "Print the value of each path, followed by an empty line")
        private boolean values;

        @Override
        public Integer call() throws Exception {
            try (MetadataStore store = tool.createStore()) {
                if (!tool.exists(store, path)) {
                    throw new MetadataStoreException.NotFoundException(path);
                }
                scan(store, path, spec.commandLine().getOut());
            }
            return 0;
        }

        private void scan(MetadataStore store, String path, PrintWriter out) throws Exception {
            out.println(path);
            if (values) {
                out.println(store.get(path, tool.storeOptions()).get()
                        .map(result -> new String(result.getValue(), UTF_8)).orElse(""));
                out.println();
            }
            for (String child : store.getChildren(path, tool.storeOptions()).get()) {
                scan(store, "/".equals(path) ? "/" + child : path + "/" + child, out);
            }
        }
    }

    // A help command, so that picocli doesn't require --metadata-store, which gen-doc doesn't use
    @Command(name = "gen-doc", description = "Generate documents of metadata", helpCommand = true)
    static class GenDoc implements Callable<Integer> {
        @Spec
        private CommandSpec spec;

        @Override
        public Integer call() throws Exception {
            CmdGenerateDocs cmd = new CmdGenerateDocs("pulsar");
            cmd.addCommand("metadata", spec.parent().commandLine());
            cmd.run(null);
            return 0;
        }
    }

    static CommandLine newCommandLine() {
        return new CommandLine(new MetadataTool()).setExpandAtFiles(false);
    }

    public static void main(String[] args) {
        System.exit(newCommandLine().execute(args));
    }
}
