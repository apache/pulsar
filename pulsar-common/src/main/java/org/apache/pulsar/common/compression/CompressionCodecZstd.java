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
import io.airlift.compress.MalformedInputException;
import io.airlift.compress.zstd.ZStdRawCompressor;
import io.airlift.compress.zstd.ZStdRawDecompressor;
import io.airlift.compress.zstd.ZstdCompressor;
import io.airlift.compress.zstd.ZstdDecompressor;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;

/**
 * Zstandard Compression.
 */
public class CompressionCodecZstd implements CompressionCodec {

    private final ByteBufAllocator allocator;

    public CompressionCodecZstd() {
        this(PulsarByteBufAllocator.DEFAULT);
    }

    @VisibleForTesting
    CompressionCodecZstd(ByteBufAllocator allocator) {
        this.allocator = allocator;
    }

    private static final int ZSTD_COMPRESSION_LEVEL = 3;

    private static final String CODEC_NAME = "ZSTD";

    // Zstandard frame format (RFC 8878)
    private static final int FRAME_MAGIC_NUMBER = 0xFD2FB528;
    private static final int BLOCK_HEADER_SIZE = 3;
    private static final int CONTENT_CHECKSUM_SIZE = 4;
    private static final int RLE_BLOCK = 1;
    private static final int COMPRESSED_BLOCK = 2;
    private static final int MAX_BLOCK_SIZE = 128 * 1024;

    private static final ZstdCompressor ZSTD_COMPRESSOR = new ZstdCompressor();

    private static final FastThreadLocal<ZStdRawDecompressor> ZSTD_RAW_DECOMPRESSOR = //
            new FastThreadLocal<ZStdRawDecompressor>() {
                @Override
                protected ZStdRawDecompressor initialValue() throws Exception {
                    return new ZStdRawDecompressor();
                }
            };

    private static final FastThreadLocal<ZstdDecompressor> ZSTD_DECOMPRESSOR = //
            new FastThreadLocal<ZstdDecompressor>() {
                @Override
                protected ZstdDecompressor initialValue() throws Exception {
                    return new ZstdDecompressor();
                }
            };

    @Override
    public ByteBuf encode(ByteBuf source) {
        int uncompressedLength = source.readableBytes();
        int maxLength = (int) ZSTD_COMPRESSOR.maxCompressedLength(uncompressedLength);

        ByteBuf target = allocator.buffer(maxLength, maxLength);
        int compressedLength;

        if (source.hasMemoryAddress() && target.hasMemoryAddress()) {
            compressedLength = ZStdRawCompressor.compress(
                    source.memoryAddress() + source.readerIndex(),
                    source.memoryAddress() + source.writerIndex(),
                    target.memoryAddress() + target.writerIndex(),
                    target.memoryAddress() + target.writerIndex() + maxLength,
                    ZSTD_COMPRESSION_LEVEL);
        } else {
            ByteBuffer sourceNio = source.nioBuffer(source.readerIndex(), source.readableBytes());
            ByteBuffer targetNio = target.nioBuffer(0, maxLength);

            ZSTD_COMPRESSOR.compress(sourceNio, targetNio);
            compressedLength = targetNio.position();
        }

        target.writerIndex(compressedLength);
        return target;
    }

    @Override
    public ByteBuf decode(ByteBuf encoded, int uncompressedLength) throws IOException {
        UncompressedSizeChecks.checkNotNegative(CODEC_NAME, uncompressedLength);
        checkFrameContentSize(encoded, uncompressedLength);
        // Room for one more byte than the uncompressed size, to detect input that decompresses to more
        int outputLength = UncompressedSizeChecks.outputLength(uncompressedLength);
        ByteBuf uncompressed = allocator.buffer(outputLength, outputLength);
        try {
            int decompressedLength;
            if (encoded.hasMemoryAddress() && uncompressed.hasMemoryAddress()) {
                decompressedLength = ZSTD_RAW_DECOMPRESSOR.get().decompress(
                        null,
                        encoded.memoryAddress() + encoded.readerIndex(),
                        encoded.memoryAddress() + encoded.writerIndex(),
                        null,
                        uncompressed.memoryAddress() + uncompressed.writerIndex(),
                        uncompressed.memoryAddress() + uncompressed.writerIndex() + outputLength);
            } else {
                ByteBuffer uncompressedNio = uncompressed.nioBuffer(0, outputLength);
                ByteBuffer encodedNio = encoded.nioBuffer(encoded.readerIndex(), encoded.readableBytes());
                encodedNio = AirliftUtils.ensureAirliftSupported(encodedNio);
                ZSTD_DECOMPRESSOR.get().decompress(encodedNio, uncompressedNio);
                decompressedLength = uncompressedNio.position();
            }
            UncompressedSizeChecks.checkDecompressedSize(CODEC_NAME, decompressedLength, uncompressedLength);

            uncompressed.writerIndex(uncompressedLength);
            return uncompressed;
        } catch (MalformedInputException e) {
            uncompressed.release();
            throw new IOException("Invalid " + CODEC_NAME + " input", e);
        } catch (Throwable t) {
            // The output buffer is only ever handed to the caller on success: release it when the decompressor
            // rejects the input, whether as malformed or as not fitting the advertised uncompressed size.
            uncompressed.release();
            throw t;
        }
    }

    /**
     * Checks the uncompressed length against the frames of the Zstandard input before the output buffer is
     * allocated. Frames that record their content size must add up to the uncompressed length. A frame without a
     * recorded content size decompresses to at most the sum of its block sizes, counting 128 KiB, the largest block
     * size, for each compressed block.
     */
    @VisibleForTesting
    static void checkFrameContentSize(ByteBuf encoded, int uncompressedLength) throws IOException {
        int index = encoded.readerIndex();
        int limit = encoded.writerIndex();
        long recordedContentSize = 0;
        long maxContentSize = 0;
        boolean allContentSizesRecorded = true;
        while (index < limit) {
            if (limit - index < Integer.BYTES + 1 || encoded.getIntLE(index) != FRAME_MAGIC_NUMBER) {
                throw invalidFrame();
            }
            index += Integer.BYTES;
            int descriptor = encoded.getUnsignedByte(index++);
            int contentSizeFlag = descriptor >>> 6;
            boolean singleSegment = (descriptor & 0x20) != 0;
            boolean hasChecksum = (descriptor & 0x04) != 0;
            int dictionaryIdFlag = descriptor & 0x03;
            if ((descriptor & 0x08) != 0) {
                // reserved bit
                throw invalidFrame();
            }
            int windowAndDictionaryIdBytes =
                    (singleSegment ? 0 : 1) + (dictionaryIdFlag == 0 ? 0 : 1 << (dictionaryIdFlag - 1));
            int contentSizeBytes = contentSizeFlag == 0 ? (singleSegment ? 1 : 0) : 1 << contentSizeFlag;
            if (limit - index < windowAndDictionaryIdBytes + contentSizeBytes) {
                throw invalidFrame();
            }
            // The window size bounds the size of every block in a frame without a single segment
            int maxBlockSize = MAX_BLOCK_SIZE;
            if (!singleSegment) {
                int windowDescriptor = encoded.getUnsignedByte(index);
                long windowBase = 1L << (10 + (windowDescriptor >>> 3));
                long windowSize = windowBase + (windowBase >>> 3) * (windowDescriptor & 0x07);
                maxBlockSize = (int) Math.min(windowSize, MAX_BLOCK_SIZE);
            }
            index += windowAndDictionaryIdBytes;
            long contentSize;
            switch (contentSizeBytes) {
                case 0:
                    contentSize = -1;
                    break;
                case 1:
                    contentSize = encoded.getUnsignedByte(index);
                    break;
                case 2:
                    contentSize = encoded.getUnsignedShortLE(index) + 256;
                    break;
                case 4:
                    contentSize = encoded.getUnsignedIntLE(index);
                    break;
                default:
                    contentSize = encoded.getLongLE(index);
                    break;
            }
            if (contentSizeBytes == Long.BYTES && contentSize < 0) {
                throw invalidFrame();
            }
            if (contentSize > uncompressedLength) {
                throw contentSizeMismatch(contentSize, uncompressedLength);
            }
            index += contentSizeBytes;

            long maxFrameSize = 0;
            boolean lastBlock;
            do {
                if (limit - index < BLOCK_HEADER_SIZE) {
                    throw invalidFrame();
                }
                int blockHeader = encoded.getUnsignedMediumLE(index);
                index += BLOCK_HEADER_SIZE;
                lastBlock = (blockHeader & 1) != 0;
                int blockSize = blockHeader >>> 3;
                int blockType = (blockHeader >>> 1) & 0x03;
                int blockContentBytes = blockType == RLE_BLOCK ? 1 : blockSize;
                if (blockType > COMPRESSED_BLOCK || blockSize > maxBlockSize || limit - index < blockContentBytes) {
                    throw invalidFrame();
                }
                index += blockContentBytes;
                maxFrameSize += blockType == COMPRESSED_BLOCK ? maxBlockSize : blockSize;
            } while (!lastBlock);
            if (hasChecksum) {
                if (limit - index < CONTENT_CHECKSUM_SIZE) {
                    throw invalidFrame();
                }
                index += CONTENT_CHECKSUM_SIZE;
            }

            if (contentSize >= 0) {
                recordedContentSize += contentSize;
                maxContentSize += Math.min(contentSize, maxFrameSize);
            } else {
                allContentSizesRecorded = false;
                maxContentSize += maxFrameSize;
            }
        }
        if (allContentSizesRecorded && recordedContentSize != uncompressedLength) {
            throw contentSizeMismatch(recordedContentSize, uncompressedLength);
        }
        UncompressedSizeChecks.checkInputCanProduce(CODEC_NAME, encoded, uncompressedLength, maxContentSize);
    }

    private static IOException contentSizeMismatch(long recordedContentSize, int uncompressedLength) {
        return new IOException(CODEC_NAME + " input records a content size of " + recordedContentSize
                + " bytes instead of " + uncompressedLength + " bytes");
    }

    private static IOException invalidFrame() {
        return new IOException("Invalid " + CODEC_NAME + " frame");
    }
}
