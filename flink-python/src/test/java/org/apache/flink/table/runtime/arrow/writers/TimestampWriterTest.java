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

package org.apache.flink.table.runtime.arrow.writers;

import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.TimestampData;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TimestampWriter}. */
class TimestampWriterTest {

    @ParameterizedTest
    @MethodSource("timestampsWithinNanosecondRange")
    void testWriteNanosecondTimestamp(
            long milliseconds, int nanoOfMillisecond, long expected, boolean array) {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                TimeStampNanoVector vector = new TimeStampNanoVector("timestamp", allocator)) {
            writeTimestamp(
                    vector,
                    TimestampData.fromEpochMillis(milliseconds, nanoOfMillisecond),
                    9,
                    array);

            assertThat(vector.get(0)).isEqualTo(expected);
        }
    }

    private static Stream<Arguments> timestampsWithinNanosecondRange() {
        return Stream.of(false, true)
                .flatMap(
                        array ->
                                Stream.of(
                                        Arguments.of(0L, 0, 0L, array),
                                        Arguments.of(0L, 1, 1L, array),
                                        Arguments.of(-1L, 0, -1_000_000L, array),
                                        Arguments.of(-1L, 999_999, -1L, array),
                                        Arguments.of(
                                                1_798_416_000_000L,
                                                123_456,
                                                1_798_416_000_000_123_456L,
                                                array),
                                        Arguments.of(
                                                -9_223_372_036_855L,
                                                224_192,
                                                Long.MIN_VALUE,
                                                array),
                                        Arguments.of(
                                                -9_223_372_036_855L,
                                                224_193,
                                                Long.MIN_VALUE + 1,
                                                array),
                                        Arguments.of(
                                                -9_223_372_036_855L,
                                                999_999,
                                                -9_223_372_036_854_000_001L,
                                                array),
                                        Arguments.of(
                                                9_223_372_036_854L,
                                                775_806,
                                                Long.MAX_VALUE - 1,
                                                array),
                                        Arguments.of(
                                                9_223_372_036_854L,
                                                775_807,
                                                Long.MAX_VALUE,
                                                array)));
    }

    @ParameterizedTest
    @MethodSource("timestampsOutsideNanosecondRange")
    void testRejectNanosecondOverflow(long milliseconds, int nanoOfMillisecond, boolean array) {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                TimeStampNanoVector vector = new TimeStampNanoVector("timestamp", allocator)) {
            final TimestampData timestamp =
                    TimestampData.fromEpochMillis(milliseconds, nanoOfMillisecond);

            assertThatThrownBy(() -> writeTimestamp(vector, timestamp, 9, array))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(timestamp.toString())
                    .hasMessageContaining("Arrow timestamp with nanosecond precision")
                    .hasCauseInstanceOf(ArithmeticException.class);
        }
    }

    private static Stream<Arguments> timestampsOutsideNanosecondRange() {
        return Stream.of(false, true)
                .flatMap(
                        array ->
                                Stream.of(
                                        Arguments.of(-9_223_372_036_855L, 224_191, array),
                                        Arguments.of(-9_223_372_036_856L, 999_999, array),
                                        Arguments.of(9_223_372_036_854L, 775_808, array),
                                        Arguments.of(9_223_372_036_855L, 0, array)));
    }

    @ParameterizedTest
    @MethodSource("yearsOutsideNanosecondRange")
    void testRejectExtremeYear(int year, int precision, boolean array) {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                TimeStampNanoVector vector = new TimeStampNanoVector("timestamp", allocator)) {
            final TimestampData timestamp =
                    TimestampData.fromLocalDateTime(LocalDateTime.of(year, 1, 1, 0, 0));

            assertThatThrownBy(() -> writeTimestamp(vector, timestamp, precision, array))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(timestamp.toString())
                    .hasMessageContaining("Arrow timestamp with nanosecond precision")
                    .hasCauseInstanceOf(ArithmeticException.class);
        }
    }

    private static Stream<Arguments> yearsOutsideNanosecondRange() {
        return IntStream.of(0, 1500, 2500, 9999)
                .boxed()
                .flatMap(
                        year ->
                                IntStream.rangeClosed(7, 9)
                                        .boxed()
                                        .flatMap(
                                                precision ->
                                                        Stream.of(false, true)
                                                                .map(
                                                                        array ->
                                                                                Arguments.of(
                                                                                        year,
                                                                                        precision,
                                                                                        array))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWriteNull(boolean array) {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                TimeStampNanoVector vector = new TimeStampNanoVector("timestamp", allocator)) {
            writeTimestamp(vector, null, 9, array);

            assertThat(vector.isNull(0)).isTrue();
        }
    }

    private static void writeTimestamp(
            TimeStampNanoVector vector, TimestampData timestamp, int precision, boolean array) {
        vector.allocateNew();
        if (array) {
            TimestampWriter.forArray(vector, precision)
                    .write(new GenericArrayData(new TimestampData[] {timestamp}), 0);
        } else {
            TimestampWriter.forRow(vector, precision).write(GenericRowData.of(timestamp), 0);
        }
    }
}
