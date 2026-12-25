/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.data.columnar.vector.heap;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.table.data.columnar.vector.writable.WritableBytesVector;
import org.apache.flink.util.FlinkRuntimeException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * This class supports string and binary data by value reference -- i.e. each field is explicitly
 * present, as opposed to provided by a dictionary reference. In some cases, all the values will be
 * in the same byte array to begin with, but this need not be the case. If each value is in a
 * separate byte array to start with, or not all of the values are in the same original byte array,
 * you can still assign data by reference into this column vector. This gives flexibility to use
 * this in multiple situations.
 *
 * <p>When setting data by reference, the caller is responsible for allocating the byte arrays used
 * to hold the data. You can also set data by value, as long as you call the initBuffer() method
 * first. You can mix "by value" and "by reference" in the same column vector, though that use is
 * probably not typical.
 *
 * <p>Values copied into this vector ("by value") are stored in a list of chunks instead of a single
 * contiguous buffer. A value never spans two chunks: when a value does not fit into the remaining
 * space of the current chunk, a new chunk is started, and a single value larger than the chunk size
 * gets an exactly sized chunk of its own. This keeps the memory footprint linear in the number of
 * appended bytes, so the total of one column per batch is no longer bounded by the maximum Java
 * array size, and avoids holding the old and the doubled buffer at the same time while growing.
 * {@link #reset()} rewinds to the first chunk and refills the chunks that are already allocated, so
 * reusing the same vector for many batches neither reallocates nor grows the chunk list. {@link
 * #getBytes(int)} keeps returning zero-copy views: the view of a value points into the chunk
 * holding that value, and {@link #start} holds the offset of the value within that chunk.
 */
@Internal
public class HeapBytesVector extends AbstractHeapVector implements WritableBytesVector {

    private static final long serialVersionUID = -8529155738773478597L;

    /** The default maximum number of bytes of a single chunk. */
    public static final int DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024;

    /** The smallest number of bytes allocated for a chunk, to avoid tiny allocations. */
    private static final int MIN_CHUNK_SIZE = 4 * 1024;

    /**
     * The largest byte array size that this vector tries to allocate. Some VMs reserve some header
     * words in an array, so arrays of {@link Integer#MAX_VALUE} elements may exceed the VM limit.
     */
    static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private static final byte[] EMPTY_BYTES = new byte[0];

    /** Start offset of each value within the chunk given by {@link #chunkIndex}. */
    public int[] start;

    /** The length of each value. */
    public int[] length;

    /**
     * The chunk that the next value is written to, kept for the compatibility of this public field.
     * Values are stored across the {@link #chunks}; this always points to the chunk at {@link
     * #chunkCursor}.
     */
    public byte[] buffer;

    /** Chunks holding the appended values; a value never spans two chunks. */
    private final List<byte[]> chunks = new ArrayList<>();

    /** The index of the chunk holding each value, or -1 for rows without an appended value. */
    private int[] chunkIndex;

    /** The number of chunks already refilled and the one being written, in the current batch. */
    private int chunkCursor = 0;

    /** The number of bytes already used in the current chunk given by {@link #chunkCursor}. */
    private int lastChunkUsed = 0;

    /** The maximum number of bytes of a single chunk. */
    private final int chunkSize;

    /** The capacity of the current chunk, always equal to {@link #buffer}'s length. */
    private int capacity = 0;

    /**
     * Don't call this constructor except for testing purposes.
     *
     * @param size number of elements in the column vector
     */
    public HeapBytesVector(int size) {
        this(size, DEFAULT_CHUNK_SIZE);
    }

    /**
     * Don't call this constructor except for testing purposes.
     *
     * @param size number of elements in the column vector
     * @param chunkSize the maximum number of bytes of a single chunk
     */
    @VisibleForTesting
    HeapBytesVector(int size, int chunkSize) {
        super(size);
        this.chunkSize = chunkSize;
        this.chunkIndex = new int[size];
        Arrays.fill(chunkIndex, -1);
        start = new int[size];
        length = new int[size];
        buffer = new byte[0];
    }

    @Override
    public void reset() {
        super.reset();
        Arrays.fill(chunkIndex, -1);
        // Rewind to the first chunk so that the next batch refills the allocated chunks instead of
        // appending new ones; the list keeps the largest number of chunks a batch needed so far.
        chunkCursor = 0;
        lastChunkUsed = 0;
        buffer = chunks.isEmpty() ? EMPTY_BYTES : chunks.get(0);
        capacity = buffer.length;
    }

    @Override
    public void appendBytes(int elementNum, byte[] sourceBuf, int start, int length) {
        byte[] chunk = reserve(length);
        System.arraycopy(sourceBuf, start, chunk, lastChunkUsed, length);
        this.start[elementNum] = lastChunkUsed;
        this.length[elementNum] = length;
        this.chunkIndex[elementNum] = chunkCursor;
        lastChunkUsed += length;
    }

    @Override
    public void fill(byte[] value) {
        if (start.length == 0) {
            return;
        }
        // The value is stored once and every row points at that copy, so a constant column costs
        // one value instead of one value per row.
        appendBytes(0, value, 0, value.length);
        int chunk = chunkIndex[0];
        int offset = start[0];
        int len = length[0];
        for (int i = 1; i < start.length; i++) {
            chunkIndex[i] = chunk;
            start[i] = offset;
            length[i] = len;
        }
    }

    private byte[] reserve(int length) {
        if (length > MAX_ARRAY_SIZE) {
            throw new FlinkRuntimeException(exceedsMaxArraySizeMessage(length));
        }
        if (chunks.isEmpty()) {
            return newChunk(length);
        }
        if (length <= capacity - lastChunkUsed) {
            return buffer;
        }
        // Grow the current chunk in place while the value still fits within the configured chunk
        // size, so that consecutive values stay packed into as few chunks as possible. Larger
        // test-only chunk sizes are still bounded by MAX_ARRAY_SIZE before growing.
        if (length <= chunkSize && capacity < chunkSize) {
            long requiredCapacity = (long) lastChunkUsed + length;
            if (requiredCapacity <= MAX_ARRAY_SIZE) {
                int grown = Math.min(growCapacity(requiredCapacity, capacity), chunkSize);
                if (grown - lastChunkUsed >= length) {
                    try {
                        buffer = Arrays.copyOf(buffer, grown);
                    } catch (OutOfMemoryError outOfMemoryError) {
                        throw new UnsupportedOperationException(
                                grown + " cannot be satisfied.", outOfMemoryError);
                    }
                    capacity = grown;
                    chunks.set(chunkCursor, buffer);
                    return buffer;
                }
            }
        }
        // Advance to the next chunk and reuse the one a previous batch left behind, so that the
        // list only grows with the largest number of chunks a single batch needed.
        chunkCursor++;
        if (chunkCursor < chunks.size()) {
            byte[] reused = chunks.get(chunkCursor);
            if (length > reused.length) {
                // The chunk is too small for this value; replace it with a correctly sized one and
                // keep the later chunks for the following batches.
                reused = allocateChunk(length);
                chunks.set(chunkCursor, reused);
            }
            buffer = reused;
            capacity = reused.length;
            lastChunkUsed = 0;
            return buffer;
        }
        return newChunk(length);
    }

    private byte[] newChunk(int length) {
        byte[] chunk = allocateChunk(length);
        chunks.add(chunk);
        chunkCursor = chunks.size() - 1;
        buffer = chunk;
        capacity = chunk.length;
        lastChunkUsed = 0;
        return chunk;
    }

    private byte[] allocateChunk(int length) {
        int newCapacity =
                length > chunkSize
                        // A value never spans two chunks, so a value larger than the chunk size
                        // gets an exactly sized chunk of its own.
                        ? length
                        : Math.min(chunkSize, Math.max(MIN_CHUNK_SIZE, length));
        try {
            return new byte[newCapacity];
        } catch (OutOfMemoryError outOfMemoryError) {
            throw new UnsupportedOperationException(
                    newCapacity + " cannot be satisfied.", outOfMemoryError);
        }
    }

    /**
     * Computes the capacity for a buffer that must hold {@code requiredCapacity} bytes, doubling
     * the {@code currentCapacity} but never exceeding {@link #MAX_ARRAY_SIZE}.
     *
     * <p>All arithmetic is done in {@code long}, so a requirement close to 2 GiB no longer
     * overflows into a negative array size (see FLINK-32566). If the requirement itself cannot be
     * satisfied by any Java array, a {@link FlinkRuntimeException} naming the required number of
     * bytes is thrown.
     *
     * <p>This method is pure logic and allocates no memory, so it is package-private to allow
     * testing the boundary values without allocating large arrays.
     */
    static int growCapacity(long requiredCapacity, int currentCapacity) {
        if (requiredCapacity <= currentCapacity) {
            return currentCapacity;
        }
        if (requiredCapacity > MAX_ARRAY_SIZE) {
            throw new FlinkRuntimeException(exceedsMaxArraySizeMessage(requiredCapacity));
        }
        return (int) Math.min(requiredCapacity * 2, MAX_ARRAY_SIZE);
    }

    static String exceedsMaxArraySizeMessage(long requiredCapacity) {
        return "Cannot allocate column batch: a single value requires "
                + requiredCapacity
                + " bytes, which exceeds the maximum Java array size ("
                + MAX_ARRAY_SIZE
                + ").";
    }

    @Override
    public Bytes getBytes(int i) {
        if (dictionary == null) {
            if (chunkIndex[i] < 0) {
                // The row has no value appended, e.g. it is null or not written yet.
                return new Bytes(EMPTY_BYTES, 0, 0);
            }
            return new Bytes(chunks.get(chunkIndex[i]), start[i], length[i]);
        } else {
            byte[] bytes = dictionary.decodeToBinary(dictionaryIds.vector[i]);
            return new Bytes(bytes, 0, bytes.length);
        }
    }

    @VisibleForTesting
    int numChunks() {
        return chunks.size();
    }
}
