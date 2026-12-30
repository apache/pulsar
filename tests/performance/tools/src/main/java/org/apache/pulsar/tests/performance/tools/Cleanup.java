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

/**
 * Releases resources one after another, going on after one that fails: the first failure is thrown at the end, with the
 * later ones suppressed. After a failure of the work itself, that one stays the failure, and all of the cleanup's are
 * suppressed in it.
 */
final class Cleanup {
    private final boolean workFailed;
    private Throwable failure;
    private boolean interrupted;

    /** @param workFailure what failed before the cleanup, which the caller throws, or null */
    Cleanup(Throwable workFailure) {
        workFailed = workFailure != null;
        failure = workFailure;
    }

    Cleanup() {
        this(null);
    }

    /** Runs a step, unless its resource, null, was never opened. */
    Cleanup close(AutoCloseable resource) {
        if (resource == null) {
            return this;
        }
        try {
            resource.close();
        } catch (Throwable e) {
            if (e instanceof InterruptedException) {
                // Restored at the end, since it would interrupt the next steps too
                interrupted = true;
            }
            if (failure == null) {
                failure = e;
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
        }
        return this;
    }

    /** Throws the first failure of the cleanup, unless the work failed, whose failure is already being thrown. */
    void finish() throws Exception {
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (workFailed || failure == null) {
            return;
        }
        if (failure instanceof Exception exception) {
            throw exception;
        }
        throw (Error) failure;
    }
}
