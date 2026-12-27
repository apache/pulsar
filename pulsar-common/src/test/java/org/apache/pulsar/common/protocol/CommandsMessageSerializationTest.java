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
package org.apache.pulsar.common.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import io.netty.buffer.AdaptiveByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class CommandsMessageSerializationTest {

    @Test
    public void copiesASliceOfADirectBufferIntoAGrowingDirectBuffer() {
        // as the broker copies a slice of a cached entry into the buffer of a consumer's coalesced messages
        ByteBufAllocator allocator = new AdaptiveByteBufAllocator();
        ByteBuf entry = allocator.directBuffer(64);
        entry.writeBytes("entry header,metadata and payload".getBytes(StandardCharsets.UTF_8));
        ByteBuf metadataAndPayload = entry.slice(13, entry.readableBytes() - 13);
        ByteBuf out = allocator.directBuffer(4);
        try {
            BaseCommand command = Commands.newMessageCommand(1, 2, 3, 4, 5, null, 8);
            Commands.serializeCommandMessageWithSize(command, metadataAndPayload, out);
            int firstSize = out.readableBytes();
            Commands.serializeCommandMessageWithSize(command, metadataAndPayload, out);
            assertEquals(out.readableBytes(), 2 * firstSize);
            for (int message = 0; message < 2; message++) {
                int frameStart = message * firstSize;
                assertEquals(out.getInt(frameStart), firstSize - 4);
                int cmdSize = out.getInt(frameStart + 4);
                int payloadStart = frameStart + 8 + cmdSize;
                assertEquals(out.toString(payloadStart, firstSize - 8 - cmdSize, StandardCharsets.UTF_8),
                        "metadata and payload");
            }
            assertEquals(metadataAndPayload.readerIndex(), 0);
        } finally {
            out.release();
            entry.release();
        }
    }

    @Test
    public void copiedMessageHasTheWireFormatOfTheReferencedOne() {
        ByteBuf metadataAndPayload = Unpooled.buffer();
        metadataAndPayload.writeBytes("skipped".getBytes(StandardCharsets.UTF_8));
        metadataAndPayload.writeBytes("metadata and payload".getBytes(StandardCharsets.UTF_8));
        metadataAndPayload.readerIndex(7);
        BaseCommand command = Commands.newMessageCommand(1, 2, 3, 4, 5, new long[] {6, 7}, 8);
        ByteBuf out = Unpooled.buffer();
        out.writeBytes("previous message".getBytes(StandardCharsets.UTF_8));
        int start = out.writerIndex();

        Commands.serializeCommandMessageWithSize(command, metadataAndPayload, out);

        ByteBufPair pair = Commands.serializeCommandMessageWithSize(
                Commands.newMessageCommand(1, 2, 3, 4, 5, new long[] {6, 7}, 8), metadataAndPayload.retain());
        try {
            ByteBuf expected = Unpooled.wrappedBuffer(pair.getFirst().retainedDuplicate(),
                    pair.getSecond().retainedDuplicate());
            assertEquals(ByteBufUtil.hexDump(out, start, out.writerIndex() - start), ByteBufUtil.hexDump(expected));
            expected.release();
        } finally {
            pair.release();
        }
        // the source isn't consumed or released
        assertEquals(metadataAndPayload.readerIndex(), 7);
        assertEquals(metadataAndPayload.refCnt(), 1);
        metadataAndPayload.release();
        out.release();
    }

    @DataProvider
    public Object[][] malformedSingleBatchPayloads() {
        return new Object[][] {
                {"empty payload", new byte[0], null, 0},
                {"truncated metadata length", new byte[] {0x00, 0x01}, null, 0},
                {"metadata size exceeds readable bytes",
                        new byte[] {0x00, 0x00, 0x00, 0x20, 0x01, 0x02}, null, Integer.BYTES},
                {"metadata size overflows signed int",
                        new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x01}, null, Integer.BYTES},
                {"missing required payload_size field",
                        new byte[] {0x00, 0x00, 0x00, 0x00}, IllegalStateException.class, null},
                {"malformed varint in metadata",
                        new byte[] {0x00, 0x00, 0x00, 0x0c, 0x18,
                                (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80,
                                (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80},
                        IllegalArgumentException.class, null},
                {"truncated protobuf field in metadata",
                        new byte[] {0x00, 0x00, 0x00, 0x04, 0x12, 0x0a, 0x61, 0x62},
                        IndexOutOfBoundsException.class, null},
                {"negative payload_size", serializeSingleMetadataOnly(-1), null, null},
                // Buffer capacity is 256 so payload_size=64 fits in capacity while exceeding readableBytes (4).
                {"payload_size exceeds readable bytes within buffer capacity",
                        appendBytes(serializeSingleMetadataOnly(64), new byte[] {1, 2, 3, 4}), null, null}
        };
    }

    @Test(dataProvider = "malformedSingleBatchPayloads")
    public void testDeSerializeSingleMessageInBatchRejectsMalformedPayloadsWithoutLeaking(
            String description, byte[] bytes, Class<? extends Throwable> expectedCause, Integer expectedReaderIndex) {
        ByteBuf buf = PooledByteBufAllocator.DEFAULT.buffer(256);
        try {
            buf.writeBytes(bytes);
            SingleMessageMetadata metadata = new SingleMessageMetadata();

            var thrown = assertThatThrownBy(() -> Commands.deSerializeSingleMessageInBatch(buf, metadata, 0, 1))
                    .as(description)
                    .isInstanceOf(IOException.class);
            if (expectedCause == null) {
                thrown.hasNoCause();
            } else {
                thrown.hasCauseInstanceOf(expectedCause);
            }
            if (expectedReaderIndex != null) {
                assertThat(buf.readerIndex())
                        .as("validation must reject before invoking parseFrom (%s)", description)
                        .isEqualTo(expectedReaderIndex);
            }
            assertThat(buf.refCnt())
                    .as("failed batch deserialization must not leak a retained slice (%s)", description)
                    .isEqualTo(1);
        } finally {
            buf.release();
        }
        assertThat(buf.refCnt()).as("buffer fully released (%s)", description).isZero();
    }

    private static byte[] serializeSingleMetadataOnly(int declaredPayloadSize) {
        SingleMessageMetadata smm = new SingleMessageMetadata().setPayloadSize(declaredPayloadSize);
        int metaSize = smm.getSerializedSize();
        ByteBuf tmp = Unpooled.buffer(Integer.BYTES + metaSize);
        try {
            tmp.writeInt(metaSize);
            smm.writeTo(tmp);
            byte[] bytes = new byte[tmp.readableBytes()];
            tmp.readBytes(bytes);
            return bytes;
        } finally {
            tmp.release();
        }
    }

    private static byte[] appendBytes(byte[] first, byte[] second) {
        byte[] result = new byte[first.length + second.length];
        System.arraycopy(first, 0, result, 0, first.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }
}
