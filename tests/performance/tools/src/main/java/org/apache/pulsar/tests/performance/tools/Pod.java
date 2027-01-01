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

import java.util.concurrent.CompletableFuture;

/** A pod of an application, which consumes the application's subscription, or reads the topics compacted. */
interface Pod extends AutoCloseable {
    /** Closes the pod's consumers, and its client unless other pods use it. */
    CompletableFuture<Void> closeAsync();

    /** The devices' state that a pod that reads compacted keeps; null for the others. */
    LatestValueTracker state();

    /** Stops asking for messages until {@link #resume}. */
    void pause();

    void resume();

    /** Before the pod's client goes down as in a crash: the failures that its consumers then have don't count, and it
     * never closes. */
    default void abandon() {
    }
}
