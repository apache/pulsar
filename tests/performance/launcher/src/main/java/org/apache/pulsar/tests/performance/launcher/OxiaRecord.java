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
package org.apache.pulsar.tests.performance.launcher;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.apache.pulsar.tests.integration.oxia.OxiaContainer;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.testcontainers.containers.Container;

/**
 * Records the Oxia of a run with {@code cluster.metadataStore: oxia} into {@code metadata-store.json}: its version, the
 * settings that its performance depends on, and the disk use of its database and its write-ahead log when the workloads
 * start and after they finish. A disk use that can't be read is missing, and doesn't fail the run.
 */
final class OxiaRecord {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    // Where a standalone Oxia keeps them unless it is told otherwise, in its working directory
    private static final String DATABASE_DIRECTORY = "/oxia/data/db";
    private static final String WAL_DIRECTORY = "/oxia/data/wal";

    private static final int DISK_USE_ATTEMPTS = 3;

    private final OxiaContainer oxia;
    private final Path file;
    private final ObjectNode values = MAPPER.createObjectNode();

    private OxiaRecord(OxiaContainer oxia, Path runDirectory) {
        this.oxia = oxia;
        this.file = runDirectory.resolve(RunReport.METADATA_STORE_FILE);
    }

    /** Records a started Oxia. */
    static OxiaRecord start(OxiaContainer oxia, Path runDirectory) throws IOException, InterruptedException {
        OxiaRecord oxiaRecord = new OxiaRecord(oxia, runDirectory);
        Map<String, String> labels = oxia.getContainerInfo().getConfig().getLabels();
        oxiaRecord.values.put("store", "Oxia")
                .put("image", oxia.getDockerImageName())
                .put("version", label(labels, "org.opencontainers.image.version"))
                .put("revision", label(labels, "org.opencontainers.image.revision"))
                .put("shards", OxiaContainer.DEFAULT_SHARDS)
                .put("walSyncData", OxiaContainer.WAL_SYNC_DATA);
        oxiaRecord.recordDiskUse("start");
        return oxiaRecord;
    }

    private static String label(Map<String, String> labels, String name) {
        return labels != null ? labels.getOrDefault(name, "") : "";
    }

    /** Records the disk use after the workloads. */
    void recordEnd() throws IOException, InterruptedException {
        recordDiskUse("end");
    }

    private void recordDiskUse(String phase) throws IOException, InterruptedException {
        ObjectNode use = values.putObject(phase);
        putKilobytes(use, "databaseKilobytes", DATABASE_DIRECTORY);
        putKilobytes(use, "walKilobytes", WAL_DIRECTORY);
        MAPPER.writerWithDefaultPrettyPrinter().writeValue(file.toFile(), values);
    }

    private void putKilobytes(ObjectNode use, String name, String directory) throws InterruptedException {
        // A file that Oxia removes meanwhile makes du fail, with the size of the others: the size stays unknown when
        // it fails each time
        for (int attempt = 0; attempt < DISK_USE_ATTEMPTS; attempt++) {
            Container.ExecResult result;
            try {
                result = oxia.execInContainer("du", "-sk", directory);
            } catch (IOException | RuntimeException e) {
                return;
            }
            // The output is the size, a tab and the directory
            String size = result.getStdout().strip().split("\\s", 2)[0];
            if (result.getExitCode() == 0 && size.matches("\\d+")) {
                use.put(name, Long.parseLong(size));
                return;
            }
        }
    }
}
