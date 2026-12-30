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

package org.apache.flink.formats.parquet.vector;

import org.apache.flink.formats.parquet.vector.reader.TimestampColumnReader;
import org.apache.flink.table.data.TimestampData;

import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link TimestampColumnReader}. */
public class ParquetInt64TimestampReaderTest {
    @ParameterizedTest
    @CsvSource({
        "MILLIS, -1, -1, 999000000",
        "MICROS, -1, -1, 999999000",
        "NANOS, -1, -1, 999999999",
        "MICROS, -1234567, -2, 765433000",
        "NANOS, -1234567890, -2, 765432110"
    })
    void testReadInt64TimestampBeforeEpoch(
            LogicalTypeAnnotation.TimeUnit unit, long encoded, long seconds, int nanos) {
        Instant expected = Instant.ofEpochSecond(seconds, nanos);
        assertThat(TimestampColumnReader.int64ToTimestamp(false, encoded, unit).toLocalDateTime())
                .isEqualTo(LocalDateTime.ofInstant(expected, ZoneId.systemDefault()));
        assertThat(TimestampColumnReader.int64ToTimestamp(true, encoded, unit).toInstant())
                .isEqualTo(expected);
    }

    @Test
    public void testReadInt64TimestampMicros() {
        ZonedDateTime zonedDateTime =
                ZonedDateTime.of(2021, 11, 22, 17, 50, 20, 112233, ZoneOffset.systemDefault());
        long time = zonedDateTime.toEpochSecond() * 1_000_000 + zonedDateTime.getNano() / 1_000;
        TimestampData timestampData =
                TimestampColumnReader.int64ToTimestamp(
                        false, time, LogicalTypeAnnotation.TimeUnit.MICROS);
        assertThat(timestampData.toString()).isEqualTo("2021-11-22T17:50:20.000112");
    }

    @Test
    public void testReadInt64TimestampMillis() {
        ZonedDateTime zonedDateTime =
                ZonedDateTime.of(2021, 11, 22, 17, 50, 20, 112233, ZoneOffset.systemDefault());
        long time = zonedDateTime.toEpochSecond() * 1000 + zonedDateTime.getNano() / 1_000_000;
        TimestampData timestampData =
                TimestampColumnReader.int64ToTimestamp(
                        false, time, LogicalTypeAnnotation.TimeUnit.MILLIS);
        assertThat(timestampData.toString()).isEqualTo("2021-11-22T17:50:20");
    }

    @Test
    public void testReadInt64TimestampNanos() {
        ZonedDateTime zonedDateTime =
                ZonedDateTime.of(2021, 11, 22, 17, 50, 20, 112233, ZoneOffset.systemDefault());
        long time = zonedDateTime.toEpochSecond() * 1_000_000_000 + zonedDateTime.getNano();
        TimestampData timestampData =
                TimestampColumnReader.int64ToTimestamp(
                        false, time, LogicalTypeAnnotation.TimeUnit.NANOS);
        assertThat(timestampData.toString()).isEqualTo("2021-11-22T17:50:20.000112233");
    }
}
