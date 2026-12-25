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

import io.netty.buffer.ByteBuf;
import java.io.IOException;

/**
 * Checks of the uncompressed size given to {@link CompressionCodec#decode(ByteBuf, int)} against the compressed
 * input and against the number of bytes the decompressor wrote.
 */
final class UncompressedSizeChecks {

    private UncompressedSizeChecks() {
    }

    /**
     * Checks, before the output buffer is allocated, that the input can decompress to the given size.
     *
     * @param maxUncompressedSize the largest size the input can decompress to
     */
    static void checkInputCanProduce(String codecName, ByteBuf encoded, int uncompressedSize,
                                     long maxUncompressedSize) throws IOException {
        if (uncompressedSize > maxUncompressedSize) {
            throw new IOException(codecName + " input of " + encoded.readableBytes()
                    + " bytes cannot decompress to " + uncompressedSize + " bytes");
        }
    }

    /**
     * Returns the output length for decompressing to the given size, with room for one more byte, so that input
     * that decompresses to more than the size is detected.
     */
    static int outputLength(int uncompressedSize) {
        return uncompressedSize < Integer.MAX_VALUE ? uncompressedSize + 1 : uncompressedSize;
    }

    /**
     * Checks that a size is not negative.
     */
    static void checkNotNegative(String codecName, int uncompressedSize) throws IOException {
        if (uncompressedSize < 0) {
            throw new IOException("Invalid " + codecName + " uncompressed size " + uncompressedSize);
        }
    }

    /**
     * Checks that the decompressor wrote exactly the given size.
     */
    static void checkDecompressedSize(String codecName, int decompressedSize, int uncompressedSize)
            throws IOException {
        if (decompressedSize != uncompressedSize) {
            throw new IOException(codecName + " input decompressed to " + decompressedSize
                    + " bytes instead of " + uncompressedSize + " bytes");
        }
    }
}
