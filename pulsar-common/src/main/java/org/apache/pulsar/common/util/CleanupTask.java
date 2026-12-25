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
package org.apache.pulsar.common.util;

/**
 * A task that {@code ExecutorProvider.shutdownNow()} doesn't discard. If it was given to an executor with
 * {@code execute()} and is still queued when the executor is shut down, it runs on the thread calling
 * {@code shutdownNow()} once the executor has terminated, so never concurrently with the executor's other tasks.
 * For cleanup that must happen even if the executor is busy when it is shut down. A
 * {@code ScheduledExecutorProvider} doesn't support it: its executors wrap the tasks they queue.
 */
public interface CleanupTask extends Runnable {
}
