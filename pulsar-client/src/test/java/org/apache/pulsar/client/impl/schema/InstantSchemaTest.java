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
package org.apache.pulsar.client.impl.schema;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import java.nio.ByteBuffer;
import java.time.Instant;
import org.testng.Assert;
import org.testng.annotations.Test;

public class InstantSchemaTest {

    @Test
    public void testSchemaEncode() {
        InstantSchema schema = InstantSchema.of();
        Instant instant = Instant.now();
        ByteBuffer byteBuffer = ByteBuffer.allocate(Long.BYTES + Integer.BYTES);
        byteBuffer.putLong(instant.getEpochSecond());
        byteBuffer.putInt(instant.getNano());
        byte[] expected = byteBuffer.array();
        Assert.assertEquals(expected, schema.encode(instant));
    }

    @Test
    public void testSchemaEncodeDecodeFidelity() {
        InstantSchema schema = InstantSchema.of();
        Instant instant = Instant.ofEpochSecond(42, 123_456_789);
        byte[] bytes = schema.encode(instant);
        Assert.assertEquals(schema.decode(bytes), instant);

        ByteBuf byteBuf = ByteBufAllocator.DEFAULT.buffer(1 + bytes.length);
        try {
            byteBuf.writeByte(0).writeBytes(bytes).skipBytes(1);
            Assert.assertEquals(schema.decode(byteBuf), instant);
            Assert.assertEquals(byteBuf.readerIndex(), 1);
            Assert.assertEquals(byteBuf.writerIndex(), 1 + bytes.length);
            Assert.assertEquals(schema.decode(byteBuf), instant);
        } finally {
            byteBuf.release();
        }
    }

    @Test
    public void testDecodeTruncatedInstantPreservesIndexes() {
        ByteBuf byteBuf = ByteBufAllocator.DEFAULT.buffer(Long.BYTES + Integer.BYTES);
        try {
            byteBuf.writeLong(42);
            Assert.assertThrows(IndexOutOfBoundsException.class, () -> InstantSchema.of().decode(byteBuf));
            Assert.assertEquals(byteBuf.readerIndex(), 0);
            Assert.assertEquals(byteBuf.writerIndex(), Long.BYTES);
        } finally {
            byteBuf.release();
        }
    }

    @Test
    public void testSchemaDecode() {
        Instant instant = Instant.now();
        ByteBuffer byteBuffer = ByteBuffer.allocate(Long.BYTES + Integer.BYTES);
        byteBuffer.putLong(instant.getEpochSecond());
        byteBuffer.putInt(instant.getNano());
        byte[] byteData = byteBuffer.array();
        long epochSecond = instant.getEpochSecond();
        long nano = instant.getNano();

        InstantSchema schema = InstantSchema.of();
        Instant decode = schema.decode(byteData);
        Assert.assertEquals(epochSecond, decode.getEpochSecond());
        Assert.assertEquals(nano, decode.getNano());
        ByteBuf byteBuf = ByteBufAllocator.DEFAULT.buffer(Long.BYTES + Integer.BYTES);
        try {
            byteBuf.writeBytes(byteData);
            decode = schema.decode(byteBuf);
            Assert.assertEquals(epochSecond, decode.getEpochSecond());
            Assert.assertEquals(nano, decode.getNano());
        } finally {
            byteBuf.release();
        }
    }

    @Test
    public void testNullEncodeDecode() {
        ByteBuf byteBuf = null;
        byte[] bytes = null;

        Assert.assertNull(InstantSchema.of().encode(null));
        Assert.assertNull(InstantSchema.of().decode(byteBuf));
        Assert.assertNull(InstantSchema.of().decode(bytes));
    }

}
