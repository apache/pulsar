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
import java.nio.file.Files;
import java.nio.file.Path;
import org.testng.annotations.Test;

public class SegmentReceiptsTest {
    @Test
    public void writesTheFirstAndTheLastReceiptOfEachSegment() throws Exception {
        SegmentReceipts receipts = new SegmentReceipts();
        receipts.received("segment://public/default/iot-0/0000-7fff-10", 3_000);
        receipts.received("segment://public/default/iot-0/0000-ffff-2", 1_500);
        // recorded in another order than received
        receipts.received("segment://public/default/iot-0/0000-ffff-2", 2_000);
        receipts.received("segment://public/default/iot-0/0000-ffff-2", 1_000);
        Path file = Files.createTempFile("segments", ".csv");
        receipts.write(file);
        assertThat(file).hasContent("topic,segmentId,messages,firstReceivedEpochMs,lastReceivedEpochMs\n"
                + "topic://public/default/iot-0,2,3,1000,2000\ntopic://public/default/iot-0,10,1,3000,3000\n");
        Files.delete(file);
    }
}
