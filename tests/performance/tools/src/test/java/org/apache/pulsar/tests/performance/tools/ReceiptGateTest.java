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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.testng.annotations.Test;

public class ReceiptGateTest {
    @Test
    public void letsNoCallbackInOnceClosed() throws Exception {
        ReceiptGate gate = new ReceiptGate();
        assertThat(gate.enter()).isTrue();
        gate.exit();

        gate.close(1_000);

        assertThat(gate.enter()).isFalse();
        // the one that was turned away doesn't count as recording
        assertThat(gate.awaitIdle(0)).isTrue();
    }

    @Test
    public void failsWhenACallbackDoesNotReturn() throws Exception {
        ReceiptGate gate = new ReceiptGate();
        assertThat(gate.enter()).isTrue();
        assertThat(gate.awaitIdle(1)).isFalse();

        assertThatThrownBy(() -> gate.close(10)).isInstanceOf(TimeoutException.class)
                .hasMessageContaining("1 message listeners didn't return");

        assertThat(gate.enter()).isFalse();
        gate.exit();
        gate.close(10);
    }

    @Test
    public void anInterruptionDoesNotShortenTheWaitOfTheClose() throws Exception {
        ReceiptGate gate = new ReceiptGate();
        assertThat(gate.enter()).isTrue();
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread closing = new Thread(() -> {
            try {
                gate.close(60_000);
            } catch (InterruptedException e) {
                interrupted.set(true);
            } catch (TimeoutException e) {
                throw new IllegalStateException(e);
            }
        });
        closing.start();
        closing.interrupt();
        closing.join(200);
        assertThat(closing.isAlive()).isTrue();
        gate.exit();
        closing.join(10_000);
        assertThat(closing.isAlive()).isFalse();
        assertThat(interrupted).isTrue();
    }
}
