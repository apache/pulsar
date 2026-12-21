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
import java.util.concurrent.Callable;
import org.apache.pulsar.docs.tools.CmdGenerateDocs;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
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

    @Option(names = {"-md", "--metadata-store"}, description = "Metadata Store service url. eg: zk:my-zk:2181",
            required = true, scope = ScopeType.INHERIT)
    private String metadataStoreUrl;

    @Option(names = {"-mscp", "--metadata-store-config-path"}, description = "Metadata Store config path",
            scope = ScopeType.INHERIT)
    private String metadataStoreConfigPath;

    @Option(names = {"-h", "--help"}, usageHelp = true, description = "Show this help message",
            scope = ScopeType.INHERIT)
    private boolean help;

    private MetadataStore createStore() throws MetadataStoreException {
        return MetadataStoreFactory.create(metadataStoreUrl,
                MetadataStoreConfig.builder().configFilePath(metadataStoreConfigPath).build());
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
                GetResult result = store.get(path).get()
                        .orElseThrow(() -> new MetadataStoreException.NotFoundException(path));
                spec.commandLine().getOut().println(new String(result.getValue(), UTF_8));
            }
            return 0;
        }
    }

    @Command(name = "put", description = "Store a value at a path")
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
            byte[] data = value != null ? value.getBytes(UTF_8) : Files.readAllBytes(file);
            try (MetadataStore store = tool.createStore()) {
                store.put(path, data, Optional.empty()).get();
            }
            return 0;
        }
    }

    @Command(name = "delete", description = "Delete a path")
    static class Delete implements Callable<Integer> {
        @ParentCommand
        private MetadataTool tool;

        @Parameters(description = "The path to delete")
        private String path;

        @Option(names = {"-r", "--recursive"}, description = "Also delete all the paths below it")
        private boolean recursive;

        @Override
        public Integer call() throws Exception {
            try (MetadataStore store = tool.createStore()) {
                if (recursive) {
                    store.deleteRecursive(path).get();
                } else {
                    store.delete(path, Optional.empty()).get();
                }
            }
            return 0;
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

        @Option(names = "--values", description = "Print the value of each path")
        private boolean values;

        @Override
        public Integer call() throws Exception {
            try (MetadataStore store = tool.createStore()) {
                scan(store, path, spec.commandLine().getOut());
            }
            return 0;
        }

        private void scan(MetadataStore store, String path, PrintWriter out) throws Exception {
            out.println(path);
            if (values) {
                out.println(store.get(path).get().map(result -> new String(result.getValue(), UTF_8)).orElse(""));
            }
            for (String child : store.getChildren(path).get()) {
                scan(store, "/".equals(path) ? "/" + child : path + "/" + child, out);
            }
        }
    }

    @Command(name = "gen-doc", description = "Generate documents of metadata")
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

    public static void main(String[] args) {
        System.exit(new CommandLine(new MetadataTool()).execute(args));
    }
}
