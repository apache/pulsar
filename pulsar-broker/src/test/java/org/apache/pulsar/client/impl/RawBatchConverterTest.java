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
package org.apache.pulsar.client.impl;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class RawBatchConverterTest {
    @Test
    public void testReleasesDecodedBufferOnTruncatedBatch() {
        ByteBuf batch = Unpooled.buffer();
        try {
            writeSingleRecord(batch, 2);
            MessageIdData id = new MessageIdData().setLedgerId(1).setEntryId(1);
            try (RawMessageImpl message = new RawMessageImpl(id, batch)) {
                int before = batch.refCnt();
                expectThrows(IndexOutOfBoundsException.class,
                        () -> RawBatchConverter.extractMessageCompactionData(message, null));
                assertEquals(batch.refCnt(), before, "Truncated batch leaked a decoded buffer reference");
            }
        } finally {
            batch.release(batch.refCnt());
        }
    }

    @Test
    public void testReleasesMessageSliceWhenFilterThrows() {
        ByteBuf batch = Unpooled.buffer();
        try {
            writeSingleRecord(batch, 1);
            MessageIdData id = new MessageIdData().setLedgerId(1).setEntryId(1);
            try (RawMessageImpl message = new RawMessageImpl(id, batch)) {
                int before = batch.refCnt();
                expectThrows(IllegalArgumentException.class, () ->
                        RawBatchConverter.rebatchMessage(message, (key, messageId) -> {
                            throw new IllegalArgumentException("Filter failed");
                        }));
                assertEquals(batch.refCnt(), before, "Failed filter leaked a message slice");
            }
        } finally {
            batch.release(batch.refCnt());
        }
    }

    private static void writeSingleRecord(ByteBuf batch, int declaredCount) {
        MessageMetadata metadata = new MessageMetadata().setProducerName("producer")
                .setSequenceId(1).setPublishTime(1).setNumMessagesInBatch(declaredCount);
        batch.writeInt(metadata.getSerializedSize());
        metadata.writeTo(batch);
        Commands.serializeSingleMessageInBatchWithPayload(
                new SingleMessageMetadata().setPartitionKey("key"), Unpooled.EMPTY_BUFFER, batch);
    }
}
