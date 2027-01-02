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

package org.apache.flink.table.planner.functions;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.JsonExistsOnError;
import org.apache.flink.table.data.DecimalDataUtils;
import org.apache.flink.table.expressions.TimeIntervalUnit;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.utils.DateTimeUtils;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.stream.Stream;

import static org.apache.flink.table.api.DataTypes.BIGINT;
import static org.apache.flink.table.api.DataTypes.BOOLEAN;
import static org.apache.flink.table.api.DataTypes.DATE;
import static org.apache.flink.table.api.DataTypes.DAY;
import static org.apache.flink.table.api.DataTypes.DOUBLE;
import static org.apache.flink.table.api.DataTypes.FLOAT;
import static org.apache.flink.table.api.DataTypes.HOUR;
import static org.apache.flink.table.api.DataTypes.INT;
import static org.apache.flink.table.api.DataTypes.INTERVAL;
import static org.apache.flink.table.api.DataTypes.SECOND;
import static org.apache.flink.table.api.DataTypes.STRING;
import static org.apache.flink.table.api.DataTypes.TIME;
import static org.apache.flink.table.api.DataTypes.TIMESTAMP;
import static org.apache.flink.table.api.DataTypes.TIMESTAMP_LTZ;
import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.call;
import static org.apache.flink.table.api.Expressions.lit;
import static org.apache.flink.table.api.Expressions.temporalOverlaps;
import static org.apache.flink.table.api.Expressions.toTimestamp;
import static org.apache.flink.table.api.Expressions.toTimestampLtz;
import static org.apache.flink.table.planner.expressions.ExpressionBuilder.literal;

/** Test time-related built-in functions. */
class TimeFunctionsITCase extends BuiltInFunctionTestBase {

    private static final DateTimeFormatter TIMESTAMP_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd' 'HH:mm:ss.SSS");

    @Override
    Stream<TestSetSpec> getTestSetSpecs() {
        return Stream.of(
                        extractTestCases(),
                        temporalOverlapsTestCases(),
                        ceilTestCases(),
                        floorTestCases(),
                        toTimestampTestCases(),
                        toTimestampLtzTestCases())
                .flatMap(s -> s);
    }

    private Stream<TestSetSpec> extractTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.EXTRACT)
                        .onFieldsWithData(
                                LocalDateTime.of(2000, 1, 31, 11, 22, 33, 123456789),
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 987654321),
                                null,
                                LocalDate.of(1990, 10, 14),
                                Instant.ofEpochMilli(100000012),
                                true)
                        .andDataTypes(
                                TIMESTAMP(),
                                TIMESTAMP(),
                                TIMESTAMP(),
                                DATE(),
                                TIMESTAMP_LTZ(3),
                                BOOLEAN())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.NANOSECOND),
                                "EXTRACT(NANOSECOND FROM f0)",
                                123456000L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.NANOSECOND),
                                "EXTRACT(NANOSECOND FROM f1)",
                                987654000L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.NANOSECOND),
                                "EXTRACT(NANOSECOND FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testSqlValidationError(
                                "EXTRACT(NANOSECOND FROM f3)", "NANOSECOND can not be applied")
                        .testResult(
                                $("f4").extract(TimeIntervalUnit.NANOSECOND),
                                "EXTRACT(NANOSECOND FROM f4)",
                                12000000L,
                                BIGINT())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.MICROSECOND),
                                "EXTRACT(MICROSECOND FROM f0)",
                                123456L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.MICROSECOND),
                                "EXTRACT(MICROSECOND FROM f1)",
                                987654L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.MICROSECOND),
                                "EXTRACT(MICROSECOND FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.MILLISECOND),
                                "EXTRACT(MILLISECOND FROM f0)",
                                123L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.MILLISECOND),
                                "EXTRACT(MILLISECOND FROM f1)",
                                987L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.MILLISECOND),
                                "EXTRACT(MILLISECOND FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f4").extract(TimeIntervalUnit.MILLISECOND),
                                "EXTRACT(MILLISECOND FROM f4)",
                                12L,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.SECOND),
                                "EXTRACT(SECOND FROM f0)",
                                33L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.SECOND),
                                "EXTRACT(SECOND FROM f1)",
                                59L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.SECOND),
                                "EXTRACT(SECOND FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.MINUTE),
                                "EXTRACT(MINUTE FROM f0)",
                                22L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.MINUTE),
                                "EXTRACT(MINUTE FROM f1)",
                                56L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.MINUTE),
                                "EXTRACT(MINUTE FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.HOUR),
                                "EXTRACT(HOUR FROM f0)",
                                11L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.HOUR),
                                "EXTRACT(HOUR FROM f1)",
                                1L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.HOUR),
                                "EXTRACT(HOUR FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.DAY),
                                "EXTRACT(DAY FROM f0)",
                                31L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.DAY),
                                "EXTRACT(DAY FROM f1)",
                                29L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.DAY),
                                "EXTRACT(DAY FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f3").extract(TimeIntervalUnit.DAY),
                                "EXTRACT(DAY FROM f3)",
                                14L,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.WEEK),
                                "EXTRACT(WEEK FROM f0)",
                                5L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.WEEK),
                                "EXTRACT(WEEK FROM f1)",
                                9L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.WEEK),
                                "EXTRACT(WEEK FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.MONTH),
                                "EXTRACT(MONTH FROM f0)",
                                1L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.MONTH),
                                "EXTRACT(MONTH FROM f1)",
                                2L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.MONTH),
                                "EXTRACT(MONTH FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.QUARTER),
                                "EXTRACT(QUARTER FROM f0)",
                                1L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.QUARTER),
                                "EXTRACT(QUARTER FROM f1)",
                                1L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.QUARTER),
                                "EXTRACT(QUARTER FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.YEAR),
                                "EXTRACT(YEAR FROM f0)",
                                2000L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.YEAR),
                                "EXTRACT(YEAR FROM f1)",
                                2020L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.YEAR),
                                "EXTRACT(YEAR FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.DECADE),
                                "EXTRACT(DECADE FROM f0)",
                                200L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.DECADE),
                                "EXTRACT(DECADE FROM f1)",
                                202L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.DECADE),
                                "EXTRACT(DECADE FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.CENTURY),
                                "EXTRACT(CENTURY FROM f0)",
                                20L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.CENTURY),
                                "EXTRACT(CENTURY FROM f1)",
                                21L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.CENTURY),
                                "EXTRACT(CENTURY FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testResult(
                                $("f0").extract(TimeIntervalUnit.MILLENNIUM),
                                "EXTRACT(MILLENNIUM FROM f0)",
                                2L,
                                BIGINT().nullable())
                        .testResult(
                                $("f1").extract(TimeIntervalUnit.MILLENNIUM),
                                "EXTRACT(MILLENNIUM FROM f1)",
                                3L,
                                BIGINT().nullable())
                        .testResult(
                                $("f2").extract(TimeIntervalUnit.MILLENNIUM),
                                "EXTRACT(MILLENNIUM FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOW FROM f0)", 2L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOW FROM f1)", 7L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOW FROM f2)", null, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISODOW FROM f0)", 1L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISODOW FROM f1)", 6L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISODOW FROM f2)", null, BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOY FROM f0)", 31L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOY FROM f1)", 60L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(DOY FROM f2)", null, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISOYEAR FROM f0)", 2000L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISOYEAR FROM f1)", 2020L, BIGINT().nullable())
                        .testSqlResult("EXTRACT(ISOYEAR FROM f2)", null, BIGINT().nullable())
                        .testResult(
                                call("EXTRACT", TimeIntervalUnit.EPOCH, $("f0")),
                                "EXTRACT(EPOCH FROM f0)",
                                949317753L,
                                BIGINT().nullable())
                        .testResult(
                                call("EXTRACT", TimeIntervalUnit.EPOCH, $("f1")),
                                "EXTRACT(EPOCH FROM f1)",
                                1582941419L,
                                BIGINT().nullable())
                        .testResult(
                                call("EXTRACT", TimeIntervalUnit.EPOCH, $("f2")),
                                "EXTRACT(EPOCH FROM f2)",
                                null,
                                BIGINT().nullable())
                        .testTableApiValidationError(
                                call("EXTRACT", TimeIntervalUnit.EPOCH, $("f5")),
                                "EXTRACT requires 2nd argument to be a temporal type, but type is BOOLEAN")
                        .testTableApiValidationError(
                                call("EXTRACT", JsonExistsOnError.ERROR, $("f2")),
                                "EXTRACT requires 1st argument to be a TimeIntervalUnit literal"));
    }

    private Stream<TestSetSpec> temporalOverlapsTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TEMPORAL_OVERLAPS)
                        .onFieldsWithData(
                                LocalTime.of(2, 55, 0, 123_000_000),
                                Duration.ofHours(1),
                                LocalTime.of(3, 30, 0),
                                Duration.ofHours(2))
                        .andDataTypes(TIME(3), INTERVAL(HOUR()), TIME(3), INTERVAL(HOUR()))
                        .testResult(
                                temporalOverlaps($("f0"), $("f1"), $("f2"), $("f3")),
                                "(f0, f1) OVERLAPS (f2, f3)",
                                true,
                                BOOLEAN()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TEMPORAL_OVERLAPS)
                        .onFieldsWithData(
                                LocalTime.of(9, 0, 0),
                                LocalTime.of(9, 30, 0),
                                LocalTime.of(9, 29, 0),
                                LocalTime.of(9, 31, 0),
                                LocalTime.of(10, 0, 0),
                                LocalTime.of(10, 15, 0),
                                Duration.ofHours(3))
                        .andDataTypes(
                                TIME(), TIME(), TIME(), TIME(), TIME(), TIME(), INTERVAL(HOUR()))
                        .testResult(
                                temporalOverlaps($("f0"), $("f1"), $("f2"), $("f3")),
                                "(f0, f1) OVERLAPS (f2, f3)",
                                true,
                                BOOLEAN())
                        .testResult(
                                temporalOverlaps($("f0"), $("f4"), $("f5"), $("f6")),
                                "(f0, f4) OVERLAPS (f5, f6)",
                                false,
                                BOOLEAN()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TEMPORAL_OVERLAPS)
                        .onFieldsWithData(
                                LocalDate.of(2011, 3, 10),
                                Duration.ofDays(10),
                                LocalDate.of(2011, 3, 19),
                                Duration.ofDays(10))
                        .andDataTypes(DATE(), INTERVAL(DAY()), DATE(), INTERVAL(DAY()))
                        .testResult(
                                temporalOverlaps($("f0"), $("f1"), $("f2"), $("f3")),
                                "(f0, f1) OVERLAPS (f2, f3)",
                                true,
                                BOOLEAN()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TEMPORAL_OVERLAPS)
                        .onFieldsWithData(
                                LocalDateTime.of(2011, 3, 10, 5, 2, 2),
                                Duration.ofSeconds(0),
                                LocalDateTime.of(2011, 3, 10, 5, 2, 2),
                                LocalDateTime.of(2011, 3, 10, 5, 2, 1),
                                LocalDateTime.of(2011, 3, 10, 5, 2, 2, 1000000),
                                LocalDateTime.of(2011, 3, 10, 5, 2, 2, 2000000))
                        .andDataTypes(
                                TIMESTAMP(),
                                INTERVAL(SECOND()),
                                TIMESTAMP(),
                                TIMESTAMP(),
                                TIMESTAMP(),
                                TIMESTAMP())
                        .testResult(
                                temporalOverlaps($("f0"), $("f1"), $("f2"), $("f3")),
                                "(f0, f1) OVERLAPS (f2, f3)",
                                true,
                                BOOLEAN())
                        .testResult(
                                temporalOverlaps($("f4"), $("f1"), $("f5"), $("f5")),
                                "(f4, f1) OVERLAPS (f5, f5)",
                                false,
                                BOOLEAN()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TEMPORAL_OVERLAPS)
                        .onFieldsWithData(
                                1,
                                LocalDateTime.of(2011, 3, 10, 5, 2, 2),
                                LocalDate.of(2011, 3, 10))
                        .andDataTypes(INT(), TIMESTAMP(), DATE())
                        .testTableApiValidationError(
                                temporalOverlaps($("f0"), $("f1"), $("f1"), $("f1")),
                                "TEMPORAL_OVERLAPS requires 1st argument 'leftTimePoint' to be a DATETIME type, but is INT")
                        .testTableApiValidationError(
                                temporalOverlaps($("f1"), $("f1"), $("f0"), $("f1")),
                                "TEMPORAL_OVERLAPS requires 3rd argument 'rightTimePoint' to be a DATETIME type, but is INT")
                        .testTableApiValidationError(
                                temporalOverlaps($("f1"), $("f1"), $("f2"), $("f2")),
                                "TEMPORAL_OVERLAPS requires 'leftTimePoint' and 'rightTimePoint' arguments to be of the same type, but is TIMESTAMP(6) != DATE")
                        .testTableApiValidationError(
                                temporalOverlaps($("f2"), $("f1"), $("f2"), $("f2")),
                                "TEMPORAL_OVERLAPS requires 'leftTemporal' and 'leftTimePoint' arguments to be of the same type if 'leftTemporal' is a DATETIME, but is TIMESTAMP(6) != DATE")
                        .testTableApiValidationError(
                                temporalOverlaps($("f1"), $("f0"), $("f1"), $("f0")),
                                "TEMPORAL_OVERLAPS requires 2nd argument 'leftTemporal' to be DATETIME or INTERVAL type, but is INT"));
    }

    private Stream<TestSetSpec> ceilTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.FLOOR)
                        .onFieldsWithData(
                                LocalTime.of(11, 22, 33, 123_456_789),
                                LocalDate.of(1990, 10, 14),
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 987654321),
                                LocalDateTime.of(2021, 9, 24, 9, 20, 50, 924325471))
                        .andDataTypes(TIME(3), DATE(), TIMESTAMP(), TIMESTAMP())
                        .testResult(
                                $("f0").ceil(TimeIntervalUnit.MILLISECOND),
                                "CEIL(f0 TO MILLISECOND)",
                                LocalTime.of(11, 22, 33, 123_000_000),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.MILLISECOND),
                                "CEIL(f1 TO MILLISECOND)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.MILLISECOND),
                                "CEIL(f2 TO MILLISECOND)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 988_000_000),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").ceil(TimeIntervalUnit.SECOND),
                                "CEIL(f0 TO SECOND)",
                                LocalTime.of(11, 22, 34),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.SECOND),
                                "CEIL(f1 TO SECOND)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.SECOND),
                                "CEIL(f2 TO SECOND)",
                                LocalDateTime.of(2020, 2, 29, 1, 57),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").ceil(TimeIntervalUnit.MINUTE),
                                "CEIL(f0 TO MINUTE)",
                                LocalTime.of(11, 23),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.MINUTE),
                                "CEIL(f1 TO MINUTE)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.MINUTE),
                                "CEIL(f2 TO MINUTE)",
                                LocalDateTime.of(2020, 2, 29, 1, 57),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").ceil(TimeIntervalUnit.HOUR),
                                "CEIL(f0 TO HOUR)",
                                LocalTime.of(12, 0),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.HOUR),
                                "CEIL(f1 TO HOUR)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.HOUR),
                                "CEIL(f2 TO HOUR)",
                                LocalDateTime.of(2020, 2, 29, 2, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.DAY),
                                "CEIL(f1 TO DAY)",
                                LocalDate.of(1990, 10, 15),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.DAY),
                                "CEIL(f2 TO DAY)",
                                LocalDateTime.of(2020, 3, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.WEEK),
                                "CEIL(f1 TO WEEK)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.WEEK),
                                "CEIL(f2 TO WEEK)",
                                LocalDateTime.of(2020, 3, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.MONTH),
                                "CEIL(f1 TO MONTH)",
                                LocalDate.of(1990, 11, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.MONTH),
                                "CEIL(f2 TO MONTH)",
                                LocalDateTime.of(2020, 3, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.QUARTER),
                                "CEIL(f1 TO QUARTER)",
                                LocalDate.of(1991, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.QUARTER),
                                "CEIL(f2 TO QUARTER)",
                                LocalDateTime.of(2020, 4, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.YEAR),
                                "CEIL(f1 TO YEAR)",
                                LocalDate.of(1991, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.YEAR),
                                "CEIL(f2 TO YEAR)",
                                LocalDateTime.of(2021, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.DECADE),
                                "CEIL(f1 TO DECADE)",
                                LocalDate.of(2000, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.DECADE),
                                "CEIL(f2 TO DECADE)",
                                LocalDateTime.of(2030, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.CENTURY),
                                "CEIL(f1 TO CENTURY)",
                                LocalDate.of(2001, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.CENTURY),
                                "CEIL(f2 TO CENTURY)",
                                LocalDateTime.of(2101, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").ceil(TimeIntervalUnit.MILLENNIUM),
                                "CEIL(f1 TO MILLENNIUM)",
                                LocalDate.of(2001, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").ceil(TimeIntervalUnit.MILLENNIUM),
                                "CEIL(f2 TO MILLENNIUM)",
                                LocalDateTime.of(3001, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f3").cast(TIMESTAMP_LTZ(3))
                                        .ceil(TimeIntervalUnit.HOUR)
                                        .cast(STRING()),
                                "CAST(CEIL(CAST(f3 AS TIMESTAMP_LTZ(3)) TO HOUR) AS STRING)",
                                LocalDateTime.of(2021, 9, 24, 10, 0, 0, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f3").cast(TIMESTAMP_LTZ(3))
                                        .ceil(TimeIntervalUnit.MINUTE)
                                        .cast(STRING()),
                                "CAST(CEIL(CAST(f3 AS TIMESTAMP_LTZ(3)) TO MINUTE) AS STRING)",
                                LocalDateTime.of(2021, 9, 24, 9, 21, 0, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f3").cast(TIMESTAMP_LTZ(3))
                                        .ceil(TimeIntervalUnit.SECOND)
                                        .cast(STRING()),
                                "CAST(CEIL(CAST(f3 AS TIMESTAMP_LTZ(3)) TO SECOND) AS STRING)",
                                LocalDateTime.of(2021, 9, 24, 9, 20, 51, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f3").cast(TIMESTAMP_LTZ(3))
                                        .ceil(TimeIntervalUnit.MILLISECOND)
                                        .cast(STRING()),
                                "CAST(CEIL(CAST(f3 AS TIMESTAMP_LTZ(3)) TO MILLISECOND) AS STRING)",
                                LocalDateTime.of(2021, 9, 24, 9, 20, 50, 924_000_000)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable()));
    }

    private Stream<TestSetSpec> floorTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.FLOOR)
                        .onFieldsWithData(
                                LocalTime.of(11, 22, 33, 123_456_789),
                                LocalDate.of(1990, 10, 14),
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 987654321))
                        .andDataTypes(TIME(3), DATE(), TIMESTAMP())
                        .testResult(
                                $("f0").floor(TimeIntervalUnit.MILLISECOND),
                                "FLOOR(f0 TO MILLISECOND)",
                                LocalTime.of(11, 22, 33, 123_000_000),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.MILLISECOND),
                                "FLOOR(f1 TO MILLISECOND)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.MILLISECOND),
                                "FLOOR(f2 TO MILLISECOND)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 987_000_000),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").floor(TimeIntervalUnit.SECOND),
                                "FLOOR(f0 TO SECOND)",
                                LocalTime.of(11, 22, 33),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.SECOND),
                                "FLOOR(f1 TO SECOND)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.SECOND),
                                "FLOOR(f2 TO SECOND)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").floor(TimeIntervalUnit.MINUTE),
                                "FLOOR(f0 TO MINUTE)",
                                LocalTime.of(11, 22),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.MINUTE),
                                "FLOOR(f1 TO MINUTE)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.MINUTE),
                                "FLOOR(f2 TO MINUTE)",
                                LocalDateTime.of(2020, 2, 29, 1, 56),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f0").floor(TimeIntervalUnit.HOUR),
                                "FLOOR(f0 TO HOUR)",
                                LocalTime.of(11, 0),
                                TIME(3).nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.HOUR),
                                "FLOOR(f1 TO HOUR)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.HOUR),
                                "FLOOR(f2 TO HOUR)",
                                LocalDateTime.of(2020, 2, 29, 1, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.DAY),
                                "FLOOR(f1 TO DAY)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.DAY),
                                "FLOOR(f2 TO DAY)",
                                LocalDateTime.of(2020, 2, 29, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.WEEK),
                                "FLOOR(f1 TO WEEK)",
                                LocalDate.of(1990, 10, 14),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.WEEK),
                                "FLOOR(f2 TO WEEK)",
                                LocalDateTime.of(2020, 2, 23, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.MONTH),
                                "FLOOR(f1 TO MONTH)",
                                LocalDate.of(1990, 10, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.MONTH),
                                "FLOOR(f2 TO MONTH)",
                                LocalDateTime.of(2020, 2, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.QUARTER),
                                "FLOOR(f1 TO QUARTER)",
                                LocalDate.of(1990, 10, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.QUARTER),
                                "FLOOR(f2 TO QUARTER)",
                                LocalDateTime.of(2020, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.YEAR),
                                "FLOOR(f1 TO YEAR)",
                                LocalDate.of(1990, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.YEAR),
                                "FLOOR(f2 TO YEAR)",
                                LocalDateTime.of(2020, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.DECADE),
                                "FLOOR(f1 TO DECADE)",
                                LocalDate.of(1990, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.DECADE),
                                "FLOOR(f2 TO DECADE)",
                                LocalDateTime.of(2020, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.CENTURY),
                                "FLOOR(f1 TO CENTURY)",
                                LocalDate.of(1901, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.CENTURY),
                                "FLOOR(f2 TO CENTURY)",
                                LocalDateTime.of(2001, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f1").floor(TimeIntervalUnit.MILLENNIUM),
                                "FLOOR(f1 TO MILLENNIUM)",
                                LocalDate.of(1001, 1, 1),
                                DATE().nullable())
                        .testResult(
                                $("f2").floor(TimeIntervalUnit.MILLENNIUM),
                                "FLOOR(f2 TO MILLENNIUM)",
                                LocalDateTime.of(2001, 1, 1, 0, 0),
                                TIMESTAMP().nullable())
                        .testResult(
                                $("f2").cast(TIMESTAMP_LTZ(3))
                                        .floor(TimeIntervalUnit.SECOND)
                                        .cast(STRING()),
                                "CAST(FLOOR(CAST(f2 AS TIMESTAMP_LTZ(3)) TO SECOND) AS STRING)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f2").cast(TIMESTAMP_LTZ(3))
                                        .floor(TimeIntervalUnit.MINUTE)
                                        .cast(STRING()),
                                "CAST(FLOOR(CAST(f2 AS TIMESTAMP_LTZ(3)) TO MINUTE) AS STRING)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 0, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f2").cast(TIMESTAMP_LTZ(3))
                                        .floor(TimeIntervalUnit.HOUR)
                                        .cast(STRING()),
                                "CAST(FLOOR(CAST(f2 AS TIMESTAMP_LTZ(3)) TO HOUR) AS STRING)",
                                LocalDateTime.of(2020, 2, 29, 1, 0, 0, 0)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable())
                        .testResult(
                                $("f2").cast(TIMESTAMP_LTZ(3))
                                        .floor(TimeIntervalUnit.MILLISECOND)
                                        .cast(STRING()),
                                "CAST(FLOOR(CAST(f2 AS TIMESTAMP_LTZ(3)) TO MILLISECOND) AS STRING)",
                                LocalDateTime.of(2020, 2, 29, 1, 56, 59, 987_000_000)
                                        .format(TIMESTAMP_FORMATTER),
                                STRING().nullable()));
    }

    private Stream<TestSetSpec> toTimestampTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TO_TIMESTAMP)
                        .onFieldsWithData(
                                "unparsable",
                                null,
                                "2023-01-01 12:30:00.123456",
                                "yyyy-MM-dd HH:mm:ss.SSSSSS",
                                "02-30",
                                "2023-01-01 12:30:00.12348")
                        .andDataTypes(
                                STRING(),
                                STRING().nullable(),
                                STRING(),
                                STRING(),
                                STRING(),
                                STRING())
                        .testResult(
                                toTimestamp("2023-01-01 12:30:00"),
                                "TO_TIMESTAMP('2023-01-01 12:30:00')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0),
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp("1970-01-01 00:00:00.123456789"),
                                "TO_TIMESTAMP('1970-01-01 00:00:00.123456789')",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123000000),
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp(
                                        "2023-01-01 12:30:00.123456", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
                                "TO_TIMESTAMP('2023-01-01 12:30:00.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 123456000),
                                TIMESTAMP(6).nullable())
                        .testResult(
                                toTimestamp(
                                        "1970-01-01 00:00:00.123456789",
                                        "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"),
                                "TO_TIMESTAMP('1970-01-01 00:00:00.123456789', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS')",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123456789),
                                TIMESTAMP(9).nullable())
                        // fewer than 3 'S' are clamped to precision 3
                        .testResult(
                                toTimestamp("2023-01-01 12:30:00.12", "yyyy-MM-dd HH:mm:ss.SS"),
                                "TO_TIMESTAMP('2023-01-01 12:30:00.12', 'yyyy-MM-dd HH:mm:ss.SS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 120000000),
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp(
                                        "2023-01-01 12:30:00.12345", "yyyy-MM-dd HH:mm:ss.SSSSS"),
                                "TO_TIMESTAMP('2023-01-01 12:30:00.12345', 'yyyy-MM-dd HH:mm:ss.SSSSS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 123450000),
                                TIMESTAMP(5).nullable())
                        .testResult(
                                toTimestamp(
                                        "2023-01-01 12:30:00.1234567",
                                        "yyyy-MM-dd HH:mm:ss.SSSSSSS"),
                                "TO_TIMESTAMP('2023-01-01 12:30:00.1234567', 'yyyy-MM-dd HH:mm:ss.SSSSSSS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 123456700),
                                TIMESTAMP(7).nullable())
                        .testResult(
                                toTimestamp("2017-09-15 00:00:00.12345", "yyyy-MM-dd HH:mm:ss.SSS"),
                                "TO_TIMESTAMP('2017-09-15 00:00:00.12345', 'yyyy-MM-dd HH:mm:ss.SSS')",
                                LocalDateTime.of(2017, 9, 15, 0, 0, 0, 123000000),
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp("2017-09-15 00:00:00.12345", "yyyy-MM-dd HH:mm:ss.SSS")
                                        .cast(STRING()),
                                "CAST(TO_TIMESTAMP('2017-09-15 00:00:00.12345', 'yyyy-MM-dd HH:mm:ss.SSS') AS STRING)",
                                "2017-09-15 00:00:00.123",
                                STRING().nullable())
                        // a column isn't folded at planning time, so the parse runs per row
                        .testResult(
                                toTimestamp($("f5"), "yyyy-MM-dd HH:mm:ss.SSSS"),
                                "TO_TIMESTAMP(f5, 'yyyy-MM-dd HH:mm:ss.SSSS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 123400000),
                                TIMESTAMP(4).nullable())
                        // fewer digits than the format asks for fall back to a lenient parse
                        .testResult(
                                toTimestamp("2023-01-01 00:00:00.1", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
                                "TO_TIMESTAMP('2023-01-01 00:00:00.1', 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 100000000),
                                TIMESTAMP(6).nullable())
                        // a format column gives TIMESTAMP(3), so the value keeps 3 digits only
                        .testResult(
                                toTimestamp($("f2"), $("f3"))
                                        .isEqual(
                                                lit(
                                                        LocalDateTime.of(
                                                                2023, 1, 1, 12, 30, 0, 123000000))),
                                "TO_TIMESTAMP(f2, f3) = TIMESTAMP '2023-01-01 12:30:00.123'",
                                true,
                                BOOLEAN().nullable())
                        .testResult(
                                toTimestamp($("f0")),
                                "TO_TIMESTAMP(f0)",
                                null,
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp($("f1")),
                                "TO_TIMESTAMP(f1)",
                                null,
                                TIMESTAMP(3).nullable())
                        .testResult(
                                toTimestamp($("f2"), $("f1")),
                                "TO_TIMESTAMP(f2, f1)",
                                null,
                                TIMESTAMP(3).nullable())
                        // February 30 parses but is not a valid date
                        .testResult(
                                toTimestamp($("f4"), "MM-dd"),
                                "TO_TIMESTAMP(f4, 'MM-dd')",
                                null,
                                TIMESTAMP(3).nullable()));
    }

    private Stream<TestSetSpec> toTimestampLtzTestCases() {
        return Stream.of(
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TO_TIMESTAMP_LTZ)
                        .onFieldsWithData(
                                100.0d,
                                1234L,
                                -100L,
                                DecimalDataUtils.castFrom(-Double.MAX_VALUE, 38, 18),
                                100.01f,
                                "unparsable",
                                null,
                                "2023-01-01 12:30:00.12348")
                        .andDataTypes(
                                DOUBLE(),
                                BIGINT(),
                                BIGINT(),
                                DataTypes.DECIMAL(38, 18),
                                FLOAT(),
                                STRING(),
                                STRING().nullable(),
                                STRING())
                        .testResult(
                                toTimestampLtz($("f0")),
                                "TO_TIMESTAMP_LTZ(f0)",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f1"), literal(3)),
                                "TO_TIMESTAMP_LTZ(f1, 3)",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 1, 234000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f2"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f2, 0)",
                                LocalDateTime.of(1969, 12, 31, 23, 58, 20)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f3"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f3, 0)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(-Double.MAX_VALUE, literal(0)),
                                "TO_TIMESTAMP_LTZ(-" + Double.MAX_VALUE + ", 0)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f4"), literal(3)),
                                "TO_TIMESTAMP_LTZ(f4, 3)",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz("2023-01-01 00:00:00"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz("01/01/2023 00:00:00", "dd/MM/yyyy HH:mm:ss"),
                                "TO_TIMESTAMP_LTZ('01/01/2023 00:00:00', 'dd/MM/yyyy HH:mm:ss')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz("1970-01-01 00:00:00.123456789"),
                                "TO_TIMESTAMP_LTZ('1970-01-01 00:00:00.123456789')",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "1970-01-01 00:00:00.12345", "yyyy-MM-dd HH:mm:ss.SSSSS"),
                                "TO_TIMESTAMP_LTZ('1970-01-01 00:00:00.12345', 'yyyy-MM-dd HH:mm:ss.SSSSS')",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123450000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(5).nullable())
                        .testResult(
                                toTimestampLtz("20000202 59:59.1234567", "yyyyMMdd mm:ss.SSSSSSS"),
                                "TO_TIMESTAMP_LTZ('20000202 59:59.1234567', 'yyyyMMdd mm:ss.SSSSSSS')",
                                LocalDateTime.of(2000, 2, 2, 0, 59, 59, 123456700)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(7).nullable())
                        .testResult(
                                toTimestampLtz("1234567", "SSSSSSS"),
                                "TO_TIMESTAMP_LTZ('1234567', 'SSSSSSS')",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 0, 123456700)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(7).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2017-09-15 00:00:00.12345", "yyyy-MM-dd HH:mm:ss.SSS"),
                                "TO_TIMESTAMP_LTZ('2017-09-15 00:00:00.12345', 'yyyy-MM-dd HH:mm:ss.SSS')",
                                LocalDateTime.of(2017, 9, 15, 0, 0, 0, 123000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        // a column isn't folded at planning time, so the parse runs per row
                        .testResult(
                                toTimestampLtz($("f7"), "yyyy-MM-dd HH:mm:ss.SSSS"),
                                "TO_TIMESTAMP_LTZ(f7, 'yyyy-MM-dd HH:mm:ss.SSSS')",
                                LocalDateTime.of(2023, 1, 1, 12, 30, 0, 123400000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(4).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00.1", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.1', 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 100000000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(6).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00",
                                        "yyyy-MM-dd HH:mm:ss",
                                        "Asia/Shanghai"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss', 'Asia/Shanghai')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0)
                                        .atZone(ZoneId.of("Asia/Shanghai"))
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz("2023-01-01 00:00:00", "yyyy-MM-dd HH:mm:ss", "UTC"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss', 'UTC')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "01/01/2023 08:00:00",
                                        "dd/MM/yyyy HH:mm:ss",
                                        "America/Los_Angeles"),
                                "TO_TIMESTAMP_LTZ('01/01/2023 08:00:00', 'dd/MM/yyyy HH:mm:ss', 'America/Los_Angeles')",
                                LocalDateTime.of(2023, 1, 1, 8, 0, 0)
                                        .atZone(ZoneId.of("America/Los_Angeles"))
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "01/01/2023 08:00:00",
                                        literal("yyyy-MM-dd HH:mm:ss"),
                                        $("f5")),
                                "TO_TIMESTAMP_LTZ('01/01/2023 08:00:00', 'yyyy-MM-dd HH:mm:ss', f5)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testSqlValidationError(
                                "TO_TIMESTAMP_LTZ('01/01/2023 08:00:00', 'yyyy-MM-dd HH:mm:ss', 'un-parsable timezone')",
                                "Invalid timezone for parsing TIMESTAMP_LTZ: Invalid ID for region-based ZoneId, invalid format: un-parsable timezone")
                        .testTableApiValidationError(
                                toTimestampLtz(
                                        "01/01/2023 08:00:00",
                                        literal("yyyy-MM-dd HH:mm:ss"),
                                        literal("un-parsable timezone")),
                                "Invalid timezone for parsing TIMESTAMP_LTZ: Invalid ID for region-based ZoneId, invalid format: un-parsable timezone")
                        .testResult(
                                toTimestampLtz("01/01/2023 08:00:00", $("f5"), literal("UTC")),
                                "TO_TIMESTAMP_LTZ('01/01/2023 08:00:00', f5, 'UTC')",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testTableApiValidationError(
                                toTimestampLtz(
                                        "01/01/2023 08:00:00",
                                        literal("un-parsable format"),
                                        literal("UTC")),
                                "Invalid pattern for parsing TIMESTAMP_LTZ: Unknown pattern letter: r")
                        .testSqlValidationError(
                                "TO_TIMESTAMP_LTZ('01/01/2023 08:00:00', 'un-parsable format', 'UTC')",
                                "Invalid pattern for parsing TIMESTAMP_LTZ: Unknown pattern letter: r")
                        .testResult(
                                toTimestampLtz(
                                        "un-parsable timestamp",
                                        literal("yyyy-MM-dd HH:mm:ss"),
                                        literal("UTC")),
                                "TO_TIMESTAMP_LTZ('un-parsable timestamp', 'yyyy-MM-dd HH:mm:ss', 'UTC')",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(lit(123L), lit(null, DataTypes.INT())),
                                "TO_TIMESTAMP_LTZ(123, CAST(NULL AS INTEGER))",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(lit(null, DataTypes.INT()), 3),
                                "TO_TIMESTAMP_LTZ(123, CAST(NULL AS INTEGER))",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(null),
                                "TO_TIMESTAMP_LTZ(NULL)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(null, "yyyy-MM-dd HH:mm:ss.SSS"),
                                "TO_TIMESTAMP_LTZ(NULL, 'yyyy-MM-dd HH:mm:ss.SSS')",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz("1970-01-01 00:00:00.12345", $("f6")),
                                "TO_TIMESTAMP_LTZ('1970-01-01 00:00:00.12345', f6)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testTableApiValidationError(
                                toTimestampLtz("1970-01-01 00:00:00.12345", null),
                                "Pattern can not be a null literal")
                        .testResult(
                                toTimestampLtz(null, "dd/MM/yyyy HH:mm:ss", "America/Los_Angeles"),
                                "TO_TIMESTAMP_LTZ(NULL, 'dd/MM/yyyy HH:mm:ss', 'America/Los_Angeles')",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00", $("f6"), "America/Los_Angeles"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00', f6, 'America/Los_Angeles')",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testTableApiValidationError(
                                toTimestampLtz(
                                        "1970-01-01 00:00:00.12345", null, "America/Los_Angeles"),
                                "Pattern can not be a null literal")
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00", "dd/MM/yyyy HH:mm:ss", $("f6")),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00', 'dd/MM/yyyy HH:mm:ss', f6)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testTableApiValidationError(
                                toTimestampLtz(
                                        "1970-01-01 00:00:00.12345", "dd/MM/yyyy HH:mm:ss", null),
                                "Timezone can not be a null literal")
                        .testResult(
                                toTimestampLtz(null),
                                "TO_TIMESTAMP_LTZ(NULL)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00.123456 Z",
                                        "yyyy-MM-dd HH:mm:ss.SSSSSS X"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.123456 Z', 'yyyy-MM-dd HH:mm:ss.SSSSSS X')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_456_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(6).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00.123456789 Z",
                                        "yyyy-MM-dd HH:mm:ss.SSSSSSSSS X"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.123456789 Z', 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS X')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_456_789)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(9).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00.1234Z", "yyyy-MM-dd HH:mm:ss.SSSS'Z'"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.1234Z', 'yyyy-MM-dd HH:mm:ss.SSSS''Z''')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_400_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(4).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01 00:00:00.1234'+0000'",
                                        "yyyy-MM-dd HH:mm:ss.SSSS''Z''"),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.1234''+0000''', 'yyyy-MM-dd HH:mm:ss.SSSS''''Z''''')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_400_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(4).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01T00:00:00.123456",
                                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
                                "TO_TIMESTAMP_LTZ('2023-01-01T00:00:00.123456', 'yyyy-MM-dd''T''HH:mm:ss.SSSSSS')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_456_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(6).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01T00:00:00.123456789Z",
                                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSX"),
                                "TO_TIMESTAMP_LTZ('2023-01-01T00:00:00.123456789Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSSSSSSSX')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_456_789)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(9).nullable())
                        .testResult(
                                toTimestampLtz(
                                        "2023-01-01T00:00:00.123456789Z",
                                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS'Z'"),
                                "TO_TIMESTAMP_LTZ('2023-01-01T00:00:00.123456789Z', 'yyyy-MM-dd''T''HH:mm:ss.SSSSSSSSS''Z''')",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_456_789)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(9).nullable()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TO_TIMESTAMP_LTZ)
                        .onFieldsWithData("yyyy-MM-dd HH:mm:ss.SSSSSSSSS")
                        .andDataTypes(STRING())
                        .testResult(
                                toTimestampLtz("2023-01-01 00:00:00.123456789", $("f0")),
                                "TO_TIMESTAMP_LTZ('2023-01-01 00:00:00.123456789', f0)",
                                LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123_000_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable()),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TO_TIMESTAMP_LTZ)
                        .onFieldsWithData(-1, 3, 6, 10, 1234567L)
                        .andDataTypes(INT(), INT(), INT(), INT(), BIGINT())
                        .testTableApiRuntimeError(
                                toTimestampLtz($("f4"), $("f0")),
                                "Precision for TO_TIMESTAMP_LTZ must be between 0 and 9 but was -1.")
                        .testSqlRuntimeError(
                                "TO_TIMESTAMP_LTZ(f4, f0)",
                                "Precision for TO_TIMESTAMP_LTZ must be between 0 and 9 but was -1.")
                        .testResult(
                                toTimestampLtz($("f4"), $("f1")),
                                "TO_TIMESTAMP_LTZ(f4, f1)",
                                LocalDateTime.of(1970, 1, 1, 0, 20, 34, 567_000_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f4"), $("f2")),
                                "TO_TIMESTAMP_LTZ(f4, f2)",
                                LocalDateTime.of(1970, 1, 1, 0, 0, 1, 234_000_000)
                                        .atZone(ZoneOffset.UTC)
                                        .toInstant(),
                                TIMESTAMP_LTZ(3).nullable())
                        .testTableApiRuntimeError(
                                toTimestampLtz($("f4"), $("f3")),
                                "Precision for TO_TIMESTAMP_LTZ must be between 0 and 9 but was 10.")
                        .testSqlRuntimeError(
                                "TO_TIMESTAMP_LTZ(f4, f3)",
                                "Precision for TO_TIMESTAMP_LTZ must be between 0 and 9 but was 10."),
                TestSetSpec.forFunction(BuiltInFunctionDefinitions.TO_TIMESTAMP_LTZ)
                        .onFieldsWithData(
                                (double) DateTimeUtils.MAX_EPOCH_SECONDS,
                                (double) DateTimeUtils.MIN_EPOCH_SECONDS,
                                Double.MAX_VALUE,
                                -Double.MAX_VALUE)
                        .andDataTypes(DOUBLE(), DOUBLE(), DOUBLE(), DOUBLE())
                        .testResult(
                                toTimestampLtz($("f0"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f0, 0)",
                                Instant.ofEpochSecond(DateTimeUtils.MAX_EPOCH_SECONDS),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f1"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f1, 0)",
                                Instant.ofEpochSecond(DateTimeUtils.MIN_EPOCH_SECONDS),
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f2"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f2, 0)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz($("f3"), literal(0)),
                                "TO_TIMESTAMP_LTZ(f3, 0)",
                                null,
                                TIMESTAMP_LTZ(3).nullable())
                        .testResult(
                                toTimestampLtz(lit("NaN").cast(DOUBLE()), literal(0)),
                                "TO_TIMESTAMP_LTZ(CAST('NaN' AS DOUBLE), 0)",
                                null,
                                TIMESTAMP_LTZ(3).nullable()));
    }
}
