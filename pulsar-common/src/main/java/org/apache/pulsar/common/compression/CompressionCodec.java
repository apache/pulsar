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
 * Generic compression codec interface.
 */
public interface CompressionCodec {

    /**
     * Compress a buffer.
     *
     * @param raw
     *            a buffer with the uncompressed content. The reader/writer indexes will not be modified
     * @return a new buffer with the compressed content. The buffer needs to be released by the receiver
     */
    ByteBuf encode(ByteBuf raw);

    /**
     * Decompress a buffer.
     *
     * <p>The buffer needs to have been compressed with the matching Encoder.
     *
     * @param encoded
     *            the compressed content
     * @param uncompressedSize
     *            the size of the original content
     * @return a ByteBuf with the compressed content. The buffer needs to be released by the receiver
     * @throws IOException
     *             if the decompression fails
     */
    ByteBuf decode(ByteBuf encoded, int uncompressedSize) throws IOException;

    /**
     * Decompress a buffer, rejecting an uncompressed size above a limit before any output buffer is allocated.
     *
     * @param encoded
     *            the compressed content
     * @param uncompressedSize
     *            the size of the original content
     * @param maxUncompressedSize
     *            the largest accepted uncompressed size; a value less than or equal to 0 disables the limit
     * @return a ByteBuf with the uncompressed content. The buffer needs to be released by the receiver
     * @throws IOException
     *             if the uncompressed size is above the limit or the decompression fails
     */
    default ByteBuf decode(ByteBuf encoded, int uncompressedSize, long maxUncompressedSize) throws IOException {
        if (maxUncompressedSize > 0 && uncompressedSize > maxUncompressedSize) {
            throw new IOException("Uncompressed size " + uncompressedSize + " exceeds the limit of "
                    + maxUncompressedSize + " bytes");
        }
        return decode(encoded, uncompressedSize);
    }

}
