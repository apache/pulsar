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
package org.apache.bookkeeper.mledger.offload.opendal.impl;

import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.offload.opendal.BackedInputStream;
import org.apache.opendal.Capability;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.ReadOptions;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.TopicName;

/**
 * Buffered random-access input stream backed by an OpenDAL {@link Operator}.
 *
 * <p>Format-version validation is performed once on handle open via {@code stat()},
 * and subsequent range refills bind the object's ETag/version using OpenDAL conditional
 * {@link ReadOptions} when supported by the backend.
 */
@CustomLog
public class OpenDALBackedInputStreamImpl extends BackedInputStream {

    /**
     * Signals that the underlying object no longer exists in storage.
     */
    public static class ObjectNotFoundException extends IOException {
        public ObjectNotFoundException(String key, Throwable cause) {
            super("Offloaded object not found: " + key, cause);
        }
    }

    private final Operator operator;
    private final String key;
    private final ByteBuf buffer;
    private final long objectLen;
    private final int bufferSize;
    private final String expectedEtag;
    private final String expectedVersion;
    private final LedgerOffloaderStats offloaderStats;
    private final String topicName;

    private long cursor;
    private long bufferOffsetStart;
    private long bufferOffsetEnd;

    public OpenDALBackedInputStreamImpl(Operator operator, String key,
                                        long objectLen, int bufferSize,
                                        String expectedEtag, String expectedVersion,
                                        LedgerOffloaderStats offloaderStats, String managedLedgerName) {
        this.operator = operator;
        this.key = key;
        this.buffer = PulsarByteBufAllocator.DEFAULT.buffer(bufferSize, bufferSize);
        this.objectLen = objectLen;
        this.bufferSize = bufferSize;
        this.expectedEtag = expectedEtag;
        this.expectedVersion = expectedVersion;
        this.offloaderStats = offloaderStats;
        this.topicName = managedLedgerName != null ? TopicName.fromPersistenceNamingEncoding(managedLedgerName) : null;
        this.cursor = 0;
        this.bufferOffsetStart = -1;
        this.bufferOffsetEnd = -1;
    }

    private boolean refillBufferIfNeeded() throws IOException {
        if (buffer.readableBytes() == 0) {
            if (cursor >= objectLen) {
                return false;
            }
            long startRange = cursor;
            long bytesToRead = Math.min(bufferSize, objectLen - cursor);
            long endRange = startRange + bytesToRead - 1;
            log.debug().attr("key", key).attr("startRange", startRange).attr("endRange", endRange)
                    .attr("bytesToRead", bytesToRead)
                    .log("Refilling OpenDAL buffer");
            try {
                long startReadTime = System.nanoTime();
                ReadOptions.ReadOptionsBuilder optBuilder = ReadOptions.builder()
                        .offset(startRange)
                        .length(bytesToRead);
                Capability cap = operator.info.capability;
                if (cap.readWithIfMatch && expectedEtag != null) {
                    optBuilder.ifMatch(expectedEtag);
                } else if (cap.readWithIfVersionMatch && expectedVersion != null) {
                    optBuilder.ifVersionMatch(expectedVersion);
                }

                byte[] data = operator.read(key, optBuilder.build());
                buffer.clear();
                bufferOffsetStart = startRange;
                bufferOffsetEnd = startRange + data.length - 1;
                buffer.writeBytes(data);
                cursor += buffer.readableBytes();

                if (this.offloaderStats != null && this.topicName != null) {
                    this.offloaderStats.recordReadOffloadDataLatency(topicName,
                            System.nanoTime() - startReadTime, TimeUnit.NANOSECONDS);
                    this.offloaderStats.recordReadOffloadBytes(topicName, data.length);
                }
            } catch (OpenDALException e) {
                if (this.offloaderStats != null && this.topicName != null) {
                    this.offloaderStats.recordReadOffloadError(this.topicName);
                }
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    throw new ObjectNotFoundException(key, e);
                }
                throw new IOException("Error reading from OpenDAL for key " + key, e);
            } catch (Throwable e) {
                if (this.offloaderStats != null && this.topicName != null) {
                    this.offloaderStats.recordReadOffloadError(this.topicName);
                }
                throw new IOException("Error reading from OpenDAL for key " + key, e);
            }
        }
        return true;
    }

    @Override
    public int read() throws IOException {
        if (refillBufferIfNeeded()) {
            return buffer.readUnsignedByte();
        }
        return -1;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (refillBufferIfNeeded()) {
            int bytesToRead = Math.min(len, buffer.readableBytes());
            buffer.readBytes(b, off, bytesToRead);
            return bytesToRead;
        }
        return -1;
    }

    @Override
    public void seek(long position) {
        log.debug().attr("key", key).attr("position", position).attr("current", getCurrentPosition())
                .log("Seeking OpenDAL input stream");
        if (position >= bufferOffsetStart && position <= bufferOffsetEnd) {
            long newIndex = position - bufferOffsetStart;
            buffer.readerIndex((int) newIndex);
        } else {
            this.cursor = position;
            buffer.clear();
            bufferOffsetStart = -1;
            bufferOffsetEnd = -1;
        }
    }

    @Override
    public void seekForward(long position) throws IOException {
        if (position >= getCurrentPosition()) {
            seek(position);
        } else {
            throw new IOException(String.format("Error seeking, new position %d < current position %d",
                    position, getCurrentPosition()));
        }
    }

    @Override
    public long getCurrentPosition() {
        return cursor - buffer.readableBytes();
    }

    @Override
    public void close() {
        buffer.release();
    }
}
