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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.testng.annotations.Test;

public class CleanupTest {
    private final IOException first = new IOException("first");
    private final IOException second = new IOException("second");

    @Test
    public void goesOnAfterAFailureAndThrowsTheFirst() {
        List<String> closed = new ArrayList<>();
        Cleanup cleanup = new Cleanup().close(() -> closed.add("a")).close(null).close(() -> {
            throw first;
        }).close(() -> {
            throw second;
        }).close(() -> closed.add("b"));

        assertThat(closed).containsExactly("a", "b");
        assertThatThrownBy(cleanup::finish).isSameAs(first).hasSuppressedException(second);
    }

    @Test
    public void addsItsFailuresToThatOfTheWork() {
        IllegalStateException work = new IllegalStateException("work");
        Cleanup cleanup = new Cleanup(work).close(() -> {
            throw first;
        });

        // The caller throws the work's failure, which a failure from here would replace
        assertThatCode(cleanup::finish).doesNotThrowAnyException();
        assertThat(work).hasSuppressedException(first);
    }

    @Test
    public void restoresAnInterruptAfterTheLastStep() {
        List<Boolean> interrupted = new ArrayList<>();
        Cleanup cleanup = new Cleanup().close(() -> {
            throw new InterruptedException();
        }).close(() -> interrupted.add(Thread.currentThread().isInterrupted()));

        assertThat(interrupted).containsExactly(false);
        assertThatThrownBy(cleanup::finish).isInstanceOf(InterruptedException.class);
        assertThat(Thread.interrupted()).isTrue();
    }
}
