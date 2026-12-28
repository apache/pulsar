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
package org.apache.pulsar.common.compression;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;

/**
 * ZLib Compression.
 */
public class CompressionCodecZLib implements CompressionCodec {

    private static final String CODEC_NAME = "ZLIB";

    // Deflate decodes at most 258 bytes from a length and distance pair of 2 bits
    private static final long MAX_EXPANSION_RATIO = 1032;

    private final ByteBufAllocator allocator;

    public CompressionCodecZLib() {
        this(PulsarByteBufAllocator.DEFAULT);
    }

    @VisibleForTesting
    CompressionCodecZLib(ByteBufAllocator allocator) {
        this.allocator = allocator;
    }

    private final FastThreadLocal<Deflater> deflater = new FastThreadLocal<Deflater>() {
        @Override
        protected Deflater initialValue() throws Exception {
            return new Deflater();
        }

        @Override
        protected void onRemoval(Deflater deflater) throws Exception {
            deflater.end();
        }
    };

    private final FastThreadLocal<Inflater> inflater = new FastThreadLocal<Inflater>() {
        @Override
        protected Inflater initialValue() throws Exception {
            return new Inflater();
        }

        @Override
        protected void onRemoval(Inflater inflater) throws Exception {
            inflater.end();
        }
    };

    @Override
    public ByteBuf encode(ByteBuf source) {
        byte[] array;
        int length = source.readableBytes();

        int sizeEstimate = (int) Math.ceil(source.readableBytes() * 1.001) + 14;
        ByteBuf compressed = allocator.heapBuffer(sizeEstimate);

        int offset = 0;
        if (source.hasArray()) {
            array = source.array();
            offset = source.arrayOffset() + source.readerIndex();
        } else {
            // If it's a direct buffer, we need to copy it
            array = new byte[length];
            source.getBytes(source.readerIndex(), array);
        }

        Deflater deflater = this.deflater.get();
        deflater.reset();
        deflater.setInput(array, offset, length);
        while (!deflater.needsInput()) {
            deflate(deflater, compressed);
        }

        return compressed;
    }

    private static void deflate(Deflater deflater, ByteBuf out) {
        int numBytes;
        do {
            int writerIndex = out.writerIndex();
            numBytes = deflater.deflate(out.array(), out.arrayOffset() + writerIndex, out.writableBytes(),
                    Deflater.SYNC_FLUSH);
            out.writerIndex(writerIndex + numBytes);
        } while (numBytes > 0);
    }

    @Override
    public ByteBuf decode(ByteBuf encoded, int uncompressedLength) throws IOException {
        UncompressedSizeChecks.checkNotNegative(CODEC_NAME, uncompressedLength);
        // Deflate expands at most MAX_EXPANSION_RATIO times
        UncompressedSizeChecks.checkInputCanProduce(CODEC_NAME, encoded, uncompressedLength,
                MAX_EXPANSION_RATIO * encoded.readableBytes());
        // Room for one more byte than the uncompressed size, to detect input that decompresses to more
        int outputLength = UncompressedSizeChecks.outputLength(uncompressedLength);
        ByteBuf uncompressed = allocator.heapBuffer(outputLength, outputLength);
        try {
            int len = encoded.readableBytes();

            byte[] array;
            int offset;
            if (encoded.hasArray()) {
                array = encoded.array();
                offset = encoded.arrayOffset() + encoded.readerIndex();
            } else {
                array = new byte[len];
                encoded.getBytes(encoded.readerIndex(), array);
                offset = 0;
            }

            int resultLength;
            Inflater inflater = this.inflater.get();
            inflater.reset();
            inflater.setInput(array, offset, len);

            try {
                resultLength = inflater.inflate(uncompressed.array(), uncompressed.arrayOffset(), outputLength);
            } catch (DataFormatException e) {
                throw new IOException("Invalid " + CODEC_NAME + " input", e);
            }

            UncompressedSizeChecks.checkDecompressedSize(CODEC_NAME, resultLength, uncompressedLength);

            uncompressed.writerIndex(uncompressedLength);
            return uncompressed;
        } catch (Throwable t) {
            // The output buffer is only ever handed to the caller on success: release it on corrupt input and on a
            // decoded size that differs from the advertised one alike.
            uncompressed.release();
            throw t;
        }
    }
}
