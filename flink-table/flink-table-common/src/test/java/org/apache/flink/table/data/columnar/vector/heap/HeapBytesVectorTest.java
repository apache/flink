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

import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the capacity logic of {@link HeapBytesVector}. The boundary cases are covered by pure
 * logic tests instead of allocating the actual multi-GiB buffers, so that they can run within the
 * memory limits of CI.
 */
class HeapBytesVectorTest {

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

    @Test
    void testAppendSingleValueLargerThanMaxArraySizeFails() {
        HeapBytesVector vector = new HeapBytesVector(1);
        // The guard fires before any memory is allocated or copied, so the oversized length can
        // be checked without actually allocating a matching source array.
        assertThatThrownBy(() -> vector.appendBytes(0, new byte[0], 0, Integer.MAX_VALUE))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(String.valueOf(Integer.MAX_VALUE));
    }

    @Test
    void testFillOverflowFails() {
        // 2048 rows x 1 MiB = 2 GiB, which cannot fit into a single Java array. Only the 1 MiB
        // constant is allocated; the guard fires before the buffer is grown.
        HeapBytesVector vector = new HeapBytesVector(2048);
        byte[] constant = new byte[1 << 20];
        assertThatThrownBy(() -> vector.fill(constant))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("2147483648");
    }
}
