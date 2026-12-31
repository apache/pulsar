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
package org.apache.pulsar.tests.performance.tools;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A file in the coordination directory with which an application that joined after the measurement started tells the
 * launcher that its last pod is open, before the launcher's first split.
 */
public final class PodsOpenMarker {
    private PodsOpenMarker() {
    }

    /** Marks that every pod of the application is open. */
    public static void mark(Path directory, String runId, int application) throws IOException {
        Files.createDirectories(directory);
        Files.writeString(marker(directory, runId, application), "");
    }

    /** Whether every pod of the application is open. */
    public static boolean isMarked(Path directory, String runId, int application) {
        return Files.exists(marker(directory, runId, application));
    }

    private static Path marker(Path directory, String runId, int application) {
        return directory.resolve("pods-open-" + runId + "-" + application);
    }
}
