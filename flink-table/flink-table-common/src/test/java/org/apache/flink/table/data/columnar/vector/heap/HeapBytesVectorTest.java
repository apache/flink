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

import org.apache.flink.table.data.columnar.vector.BytesColumnVector;
import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link HeapBytesVector}. The capacity boundary cases are covered by the pure {@code
 * growCapacity} logic instead of allocating the actual multi-GiB buffers, and the chunked storage
 * is covered with a small test chunk size, so that all tests can run within the memory limits of
 * CI.
 */
class HeapBytesVectorTest {

    private static final int CHUNK_SIZE = 1024;

    /** A chunk size small enough that a handful of values span several chunks. */
    private static final int SMALL_CHUNK_SIZE = 64;

    // ------------------------------------------------------------------
    // growCapacity pure logic (no memory allocated)
    // ------------------------------------------------------------------

    @Test
    void testGrowCapacityReturnsCurrentCapacityWhenSufficient() {
        assertThat(HeapBytesVector.growCapacity(0, 0)).isZero();
        assertThat(HeapBytesVector.growCapacity(10, 20)).isEqualTo(20);
        assertThat(
                        HeapBytesVector.growCapacity(
                                HeapBytesVector.MAX_ARRAY_SIZE, HeapBytesVector.MAX_ARRAY_SIZE))
                .isEqualTo(HeapBytesVector.MAX_ARRAY_SIZE);
    }

    @Test
    void testGrowCapacityDoublesRequiredCapacity() {
        assertThat(HeapBytesVector.growCapacity(10, 0)).isEqualTo(20);
        assertThat(HeapBytesVector.growCapacity(101, 100)).isEqualTo(202);
    }

    @Test
    void testGrowCapacityCapsAtMaxArraySize() {
        // 2^30 - 1 and 2^30 both double to a value above MAX_ARRAY_SIZE and must be capped
        // instead of overflowing into a negative array size.
        assertThat(HeapBytesVector.growCapacity((1L << 30) - 1, 0))
                .isEqualTo(HeapBytesVector.MAX_ARRAY_SIZE);
        assertThat(HeapBytesVector.growCapacity(1L << 30, 0))
                .isEqualTo(HeapBytesVector.MAX_ARRAY_SIZE);
        assertThat(HeapBytesVector.growCapacity(HeapBytesVector.MAX_ARRAY_SIZE, 0))
                .isEqualTo(HeapBytesVector.MAX_ARRAY_SIZE);
        // A batch of 500 rows whose single column accumulates just over 1 GiB: doubling such a
        // required capacity with int arithmetic overflows into a negative value which used to be
        // passed to new byte[] (FLINK-32566). With long arithmetic it is capped instead.
        assertThat(HeapBytesVector.growCapacity(1_100_000_000L, 0))
                .isEqualTo(HeapBytesVector.MAX_ARRAY_SIZE);
    }

    @Test
    void testGrowCapacityFailsWhenRequiredExceedsMaxArraySize() {
        long requiredCapacity = HeapBytesVector.MAX_ARRAY_SIZE + 1L;
        assertThatThrownBy(() -> HeapBytesVector.growCapacity(requiredCapacity, 0))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(String.valueOf(requiredCapacity))
                .hasMessageContaining(String.valueOf(HeapBytesVector.MAX_ARRAY_SIZE));
    }

    @Test
    void testGrowCapacityConstantValueTimesRows() {
        // A batch of 2048 rows filled with a 1 MiB constant value requires 2 GiB in one buffer.
        // The requirement is computed in long arithmetic and reported faithfully in the error.
        long requiredCapacity = (long) 2048 * (1 << 20);
        assertThat(requiredCapacity).isEqualTo(2147483648L);
        assertThatThrownBy(() -> HeapBytesVector.growCapacity(requiredCapacity, 0))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("2147483648");
    }

    // ------------------------------------------------------------------
    // Vector level guards
    // ------------------------------------------------------------------

    @Test
    void testAppendSingleValueLargerThanMaxArraySizeFails() {
        HeapBytesVector vector = new HeapBytesVector(1);
        // The guard fires before any memory is allocated or copied, so the oversized length can
        // be checked without actually allocating a matching source array.
        assertThatThrownBy(() -> vector.appendBytes(0, new byte[0], 0, Integer.MAX_VALUE))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(String.valueOf(Integer.MAX_VALUE));
    }

    // ------------------------------------------------------------------
    // Chunked storage
    // ------------------------------------------------------------------

    @Test
    void testAppendAcrossMultipleChunks() {
        HeapBytesVector vector = new HeapBytesVector(100, CHUNK_SIZE);
        Set<byte[]> usedChunks = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            byte[] value = valueOf(i, 200);
            vector.appendBytes(i, value, 0, value.length);
        }
        for (int i = 0; i < 100; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            byte[] expected = valueOf(i, 200);
            assertThat(bytes.len).isEqualTo(200);
            // Zero-copy view: the returned array is the chunk itself, not a copy of the value,
            // and the value lies entirely inside it.
            assertThat(bytes.data.length).isEqualTo(CHUNK_SIZE);
            assertThat(bytes.offset).isGreaterThanOrEqualTo(0);
            assertThat(bytes.offset + bytes.len).isLessThanOrEqualTo(bytes.data.length);
            assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                    .isEqualTo(expected);
            usedChunks.add(bytes.data);
        }
        // 100 values of 200 bytes cannot fit into a single 1 KiB chunk.
        assertThat(usedChunks.size()).isGreaterThan(1);
    }

    @Test
    void testValueLargerThanChunkGetsOwnChunk() {
        HeapBytesVector vector = new HeapBytesVector(2, SMALL_CHUNK_SIZE);
        byte[] big = valueOf(1, 5 * SMALL_CHUNK_SIZE);
        vector.appendBytes(0, big, 0, big.length);
        byte[] small = valueOf(2, 10);
        vector.appendBytes(1, small, 0, small.length);

        BytesColumnVector.Bytes bigBytes = vector.getBytes(0);
        // A value never spans chunks: it gets an exactly sized chunk of its own.
        assertThat(bigBytes.len).isEqualTo(5 * SMALL_CHUNK_SIZE);
        assertThat(bigBytes.offset).isZero();
        assertThat(bigBytes.data.length).isEqualTo(5 * SMALL_CHUNK_SIZE);
        assertThat(Arrays.copyOfRange(bigBytes.data, 0, bigBytes.len)).isEqualTo(big);

        BytesColumnVector.Bytes smallBytes = vector.getBytes(1);
        assertThat(smallBytes.len).isEqualTo(10);
        assertThat(smallBytes.data).isNotSameAs(bigBytes.data);
        assertThat(Arrays.copyOfRange(smallBytes.data, smallBytes.offset, smallBytes.offset + 10))
                .isEqualTo(small);

        // The oversized chunk must also be reused, not replaced by the next batch.
        vector.reset();
        vector.appendBytes(0, big, 0, big.length);
        vector.appendBytes(1, small, 0, small.length);
        assertThat(vector.getBytes(0).data).isSameAs(bigBytes.data);
        assertThat(Arrays.copyOfRange(vector.getBytes(0).data, 0, bigBytes.len)).isEqualTo(big);
        assertThat(
                        Arrays.copyOfRange(
                                vector.getBytes(1).data,
                                vector.getBytes(1).offset,
                                vector.getBytes(1).offset + 10))
                .isEqualTo(small);
    }

    @Test
    void testFillStoresConstantOnce() {
        HeapBytesVector vector = new HeapBytesVector(2048, SMALL_CHUNK_SIZE);
        byte[] constant = valueOf(7, 1024);
        vector.fill(constant);

        // 2048 rows of 1 KiB are 2 MiB of values, but the constant is stored once and every row
        // points at that copy.
        assertThat(vector.numChunks()).isEqualTo(1);
        byte[] chunk = vector.getBytes(0).data;
        int offset = vector.getBytes(0).offset;
        for (int i = 0; i < 2048; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            assertThat(bytes.len).isEqualTo(1024);
            assertThat(bytes.data).isSameAs(chunk);
            assertThat(bytes.offset).isEqualTo(offset);
            assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                    .isEqualTo(constant);
        }

        // Filling again without a reset stores another single copy, not one per row.
        vector.fill(constant);
        assertThat(vector.numChunks()).isEqualTo(2);
        assertThat(vector.getBytes(2047).len).isEqualTo(1024);
    }

    @Test
    void testFillEmptyValue() {
        HeapBytesVector vector = new HeapBytesVector(3, CHUNK_SIZE);
        vector.fill(new byte[0]);
        for (int i = 0; i < 3; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            assertThat(bytes.len).isZero();
            assertThat(bytes.getBytes()).isEmpty();
        }
    }

    @Test
    void testResetReusesChunks() {
        HeapBytesVector vector = new HeapBytesVector(10, CHUNK_SIZE);
        Set<byte[]> firstBatchChunks = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            byte[] value = valueOf(i, 200);
            vector.appendBytes(i, value, 0, value.length);
        }
        for (int i = 0; i < 10; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            assertThat(bytes.len).isEqualTo(200);
            assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                    .isEqualTo(valueOf(i, 200));
            firstBatchChunks.add(bytes.data);
        }

        vector.reset();

        // The second batch spans more chunks than the first one, so a reset that only rewinds the
        // write offset of the last chunk keeps every value in that chunk and appends new chunks
        // instead of reusing the first batch's ones.
        Set<byte[]> secondBatchChunks = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            byte[] value = valueOf(i + 100, 300);
            vector.appendBytes(i, value, 0, value.length);
        }
        for (int i = 0; i < 10; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            assertThat(bytes.len).isEqualTo(300);
            assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                    .isEqualTo(valueOf(i + 100, 300));
            secondBatchChunks.add(bytes.data);
        }
        // The second batch needs 4 chunks of 1 KiB for 10 values of 300 bytes and must refill the
        // first batch's chunks before appending new ones.
        assertThat(secondBatchChunks).containsAll(firstBatchChunks);
        assertThat(vector.numChunks()).isEqualTo(4);
    }

    @Test
    void testResetDoesNotGrowChunkList() {
        HeapBytesVector vector = new HeapBytesVector(10, SMALL_CHUNK_SIZE);
        int chunksAfterFirstBatch = -1;
        for (int batch = 0; batch < 50; batch++) {
            for (int i = 0; i < 10; i++) {
                byte[] value = valueOf(i + batch, 20);
                vector.appendBytes(i, value, 0, value.length);
            }
            for (int i = 0; i < 10; i++) {
                BytesColumnVector.Bytes bytes = vector.getBytes(i);
                byte[] expected = valueOf(i + batch, 20);
                assertThat(bytes.len).isEqualTo(20);
                assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                        .isEqualTo(expected);
            }
            if (batch == 0) {
                chunksAfterFirstBatch = vector.numChunks();
                // 10 values of 20 bytes fill 4 chunks of 64 bytes (3, 3, 3 and 1 value).
                assertThat(chunksAfterFirstBatch).isEqualTo(4);
            } else {
                // A reader resets and refills the same vector for every batch. If a reset does not
                // rewind to the first chunk, the list grows by 3 chunks per batch and leaks heap
                // for as long as the reader runs.
                assertThat(vector.numChunks()).isEqualTo(chunksAfterFirstBatch);
            }
            vector.reset();
        }
    }

    @Test
    void testResetReusesFirstChunk() {
        HeapBytesVector vector = new HeapBytesVector(10, SMALL_CHUNK_SIZE);
        byte[] firstBatchFirstChunk = appendToFirstChunkAndVerify(vector, 0);
        for (int batch = 1; batch < 5; batch++) {
            vector.reset();
            byte[] firstChunk = appendToFirstChunkAndVerify(vector, batch);
            // Every batch starts writing into the very first chunk again instead of continuing in
            // the last chunk of the previous batch.
            assertThat(firstChunk).isSameAs(firstBatchFirstChunk);
            assertThat(vector.numChunks()).isEqualTo(4);
        }
    }

    /**
     * Appends 10 values of 20 bytes for the given batch and verifies every value read back.
     *
     * @return the backing array of the first value, i.e. the first chunk
     */
    private static byte[] appendToFirstChunkAndVerify(HeapBytesVector vector, int batch) {
        for (int i = 0; i < 10; i++) {
            byte[] value = valueOf(i + batch, 20);
            vector.appendBytes(i, value, 0, value.length);
        }
        for (int i = 0; i < 10; i++) {
            BytesColumnVector.Bytes bytes = vector.getBytes(i);
            byte[] expected = valueOf(i + batch, 20);
            assertThat(bytes.len).isEqualTo(20);
            assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                    .isEqualTo(expected);
        }
        return vector.getBytes(0).data;
    }

    @Test
    void testSecondBatchLargerThanFirst() {
        HeapBytesVector vector = new HeapBytesVector(30, SMALL_CHUNK_SIZE);
        for (int i = 0; i < 2; i++) {
            byte[] value = valueOf(i, 10);
            vector.appendBytes(i, value, 0, value.length);
        }
        assertThat(vector.numChunks()).isEqualTo(1);

        int chunksAfterLargeBatch = -1;
        for (int batch = 0; batch < 3; batch++) {
            vector.reset();
            for (int i = 0; i < 30; i++) {
                byte[] value = valueOf(i + batch, 20);
                vector.appendBytes(i, value, 0, value.length);
            }
            for (int i = 0; i < 30; i++) {
                BytesColumnVector.Bytes bytes = vector.getBytes(i);
                byte[] expected = valueOf(i + batch, 20);
                assertThat(bytes.len).isEqualTo(20);
                assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                        .isEqualTo(expected);
            }
            // 30 values of 20 bytes need 10 chunks of 64 bytes; the list grows to that maximum for
            // the first large batch and stays there for the following ones.
            if (batch == 0) {
                chunksAfterLargeBatch = vector.numChunks();
                assertThat(chunksAfterLargeBatch).isEqualTo(10);
            } else {
                assertThat(vector.numChunks()).isEqualTo(chunksAfterLargeBatch);
            }
        }
    }

    @Test
    void testReusedChunkReplacedWhenNextBatchNeedsMore() {
        HeapBytesVector vector = new HeapBytesVector(2, SMALL_CHUNK_SIZE);
        // The first batch leaves a regular chunk followed by an exactly sized chunk for its
        // oversized second value.
        vector.appendBytes(0, valueOf(1, SMALL_CHUNK_SIZE), 0, SMALL_CHUNK_SIZE);
        byte[] oversized = valueOf(2, 100);
        vector.appendBytes(1, oversized, 0, oversized.length);
        byte[] firstBatchSecondChunk = vector.getBytes(1).data;
        assertThat(firstBatchSecondChunk.length).isEqualTo(100);
        assertThat(vector.numChunks()).isEqualTo(2);

        vector.reset();
        // The next batch needs more than the chunk it left behind, so that chunk has to be
        // replaced instead of being reused or appended.
        vector.appendBytes(0, valueOf(3, SMALL_CHUNK_SIZE), 0, SMALL_CHUNK_SIZE);
        byte[] bigger = valueOf(4, 200);
        vector.appendBytes(1, bigger, 0, bigger.length);

        BytesColumnVector.Bytes bytes = vector.getBytes(1);
        assertThat(bytes.data).isNotSameAs(firstBatchSecondChunk);
        assertThat(bytes.data.length).isEqualTo(200);
        assertThat(Arrays.copyOfRange(bytes.data, bytes.offset, bytes.offset + bytes.len))
                .isEqualTo(bigger);
        assertThat(vector.numChunks()).isEqualTo(2);
    }

    @Test
    void testGetBytesOnRowWithoutValue() {
        HeapBytesVector vector = new HeapBytesVector(2, CHUNK_SIZE);
        BytesColumnVector.Bytes bytes = vector.getBytes(0);
        assertThat(bytes.len).isZero();
        assertThat(bytes.getBytes()).isEmpty();
    }

    @Test
    void testResetThenFillEmptyValue() {
        HeapBytesVector vector = new HeapBytesVector(3, SMALL_CHUNK_SIZE);
        vector.appendBytes(0, valueOf(1, 20), 0, 20);
        vector.appendBytes(1, valueOf(2, 20), 0, 20);
        vector.appendBytes(2, valueOf(3, 20), 0, 20);

        vector.reset();
        vector.fill(new byte[0]);
        for (int i = 0; i < 3; i++) {
            assertThat(vector.getBytes(i).len).isZero();
            assertThat(vector.getBytes(i).getBytes()).isEmpty();
        }
    }

    private static byte[] valueOf(int seed, int length) {
        byte[] value = new byte[length];
        Arrays.fill(value, (byte) seed);
        return value;
    }
}
