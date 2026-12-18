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

package org.apache.flink.table.runtime.functions;

import org.apache.flink.table.types.logical.utils.LogicalTypeParser;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.types.variant.VariantBuilder;
import org.apache.flink.types.variant.VariantBuilder.VariantArrayBuilder;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** Tests the type that {@link VariantSchema} shows for a value, and how it merges types. */
class VariantSchemaTest {

    private static final VariantBuilder BUILDER = Variant.newBuilder();

    private static final LocalDateTime MICROS = LocalDateTime.parse("2026-01-01T10:00:00.123456");
    private static final LocalDateTime NANOS = LocalDateTime.parse("2026-01-01T10:00:00.123456789");

    private static Stream<Arguments> typesOfOneValue() {
        return Stream.of(
                arguments(json("{\"b\": 1, \"a\": \"x\"}"), "ROW<`a` STRING, `b` BIGINT>"),
                arguments(json("{}"), "ROW<>"),
                arguments(json("{\"a`b\": 1}"), "ROW<`a``b` BIGINT>"),
                // a ROW field can't have a blank name
                arguments(json("{\"\": 1, \"a\": 2}"), "MAP<STRING, BIGINT>"),
                arguments(json("{\" \": 1, \"a\": \"x\"}"), "MAP<STRING, VARIANT>"),
                arguments(json("[4, 5]"), "ARRAY<BIGINT>"),
                arguments(json("[]"), "ARRAY<VARIANT>"),
                arguments(json("null"), "VARIANT"),
                arguments(json("true"), "BOOLEAN"),
                arguments(BUILDER.of((byte) 1), "BIGINT"),
                arguments(BUILDER.of((short) 1000), "BIGINT"),
                arguments(BUILDER.of(100000), "BIGINT"),
                arguments(BUILDER.of(10000000000L), "BIGINT"),
                arguments(BUILDER.of(1.5f), "FLOAT"),
                arguments(json("1.5e3"), "DOUBLE"),
                arguments(json("123.4"), "DECIMAL(4, 1)"),
                arguments(json("0.05"), "DECIMAL(2, 2)"),
                // without the trailing zeros
                arguments(json("1.50"), "DECIMAL(2, 1)"),
                arguments(json("100.0"), "DECIMAL(3, 0)"),
                arguments(json("0.0"), "DECIMAL(1, 0)"),
                arguments(json("\"x\""), "STRING"),
                arguments(BUILDER.of(LocalDate.of(2026, 1, 1)), "DATE"),
                arguments(BUILDER.of(LocalTime.of(10, 15, 30)), "TIME(6)"),
                arguments(BUILDER.of(MICROS), "TIMESTAMP(6)"),
                arguments(BUILDER.of(NANOS), "TIMESTAMP(9)"),
                arguments(BUILDER.of(Instant.parse("2026-01-01T10:00:00Z")), "TIMESTAMP_LTZ(6)"),
                arguments(
                        BUILDER.of(Instant.parse("2026-01-01T10:00:00.123456789Z")),
                        "TIMESTAMP_LTZ(9)"),
                arguments(BUILDER.of(new byte[] {1, 2}), "BYTES"),
                arguments(
                        BUILDER.of(UUID.fromString("0e1f2a3b-4c5d-6e7f-8091-a2b3c4d5e6f7")),
                        "UUID"));
    }

    private static Stream<Arguments> mergedTypes() {
        return Stream.of(
                // numbers widen, and some merges round
                arguments(json("[1, 1.5e0]"), "ARRAY<DOUBLE>"),
                arguments(array(BUILDER.of(1L), BUILDER.of(1.5f)), "ARRAY<FLOAT>"),
                arguments(array(BUILDER.of(1.5f), BUILDER.of(1.5d)), "ARRAY<DOUBLE>"),
                arguments(
                        array(BUILDER.of(new BigDecimal("1.5")), BUILDER.of(1.5f)),
                        "ARRAY<DOUBLE>"),
                arguments(json("[1.5, 1.5e0]"), "ARRAY<DOUBLE>"),
                // a BIGINT counts as DECIMAL(19, 0)
                arguments(json("[1, 2.5]"), "ARRAY<DECIMAL(20, 1)>"),
                arguments(json("[2.5, 1]"), "ARRAY<DECIMAL(20, 1)>"),
                arguments(json("[123.45, 6.789]"), "ARRAY<DECIMAL(6, 3)>"),
                // DECIMAL(5, 2) and DECIMAL(38, 0) need 40 digits
                arguments(json("[123.45, 1" + "0".repeat(37) + "]"), "ARRAY<DOUBLE>"),
                arguments(json("[1, 2, 1]"), "ARRAY<BIGINT>"),
                // timestamps take the larger precision, and one with a time zone wins
                arguments(array(BUILDER.of(MICROS), BUILDER.of(NANOS)), "ARRAY<TIMESTAMP(9)>"),
                arguments(
                        array(BUILDER.of(NANOS), BUILDER.of(Instant.parse("2026-01-01T10:00:00Z"))),
                        "ARRAY<TIMESTAMP_LTZ(9)>"),
                arguments(
                        array(
                                BUILDER.of(Instant.parse("2026-01-01T10:00:00Z")),
                                BUILDER.of(MICROS)),
                        "ARRAY<TIMESTAMP_LTZ(6)>"),
                // a variant null leaves the other type
                arguments(json("[null, 1]"), "ARRAY<BIGINT>"),
                arguments(json("[1, null]"), "ARRAY<BIGINT>"),
                arguments(json("[null, null]"), "ARRAY<VARIANT>"),
                arguments(json("[{\"a\": null}, {\"a\": 1}]"), "ARRAY<ROW<`a` BIGINT>>"),
                // arrays merge their elements
                arguments(json("[[1], [2.5], []]"), "ARRAY<ARRAY<DECIMAL(20, 1)>>"),
                // objects merge their fields by name
                arguments(
                        json("[{\"a\": 1}, {\"b\": \"x\"}]"), "ARRAY<ROW<`a` BIGINT, `b` STRING>>"),
                arguments(
                        json("[{\"a\": {\"b\": 1}}, {\"a\": {\"c\": [true]}}, {}]"),
                        "ARRAY<ROW<`a` ROW<`b` BIGINT, `c` ARRAY<BOOLEAN>>>>"),
                arguments(json("[{\"a\": 1}, {\"a\": \"x\"}]"), "ARRAY<ROW<`a` VARIANT>>"),
                // an object with a blank key makes the merge a MAP
                arguments(json("[{\"\": 1}, {\"a\": 2}]"), "ARRAY<MAP<STRING, BIGINT>>"),
                arguments(json("[{\"a\": 2}, {\"\": 1}]"), "ARRAY<MAP<STRING, BIGINT>>"),
                arguments(json("[{\"\": 1}, {\"\": 2.5}]"), "ARRAY<MAP<STRING, DECIMAL(20, 1)>>"),
                arguments(json("[{\"\": 1}, {\"a\": \"x\"}]"), "ARRAY<MAP<STRING, VARIANT>>"),
                // no common type
                arguments(json("[1, \"x\"]"), "ARRAY<VARIANT>"),
                arguments(json("[1, \"x\", 1]"), "ARRAY<VARIANT>"),
                arguments(json("[true, 1]"), "ARRAY<VARIANT>"),
                arguments(json("{\"data\": [{\"a\": \"a\"}, 5]}"), "ROW<`data` ARRAY<VARIANT>>"),
                arguments(json("[[1], {\"a\": 1}]"), "ARRAY<VARIANT>"),
                arguments(json("[{\"\": 1}, [1]]"), "ARRAY<VARIANT>"),
                arguments(
                        array(BUILDER.of(LocalDate.of(2026, 1, 1)), BUILDER.of(MICROS)),
                        "ARRAY<VARIANT>"),
                arguments(
                        array(BUILDER.of(LocalTime.of(10, 0)), BUILDER.of(MICROS)),
                        "ARRAY<VARIANT>"),
                arguments(array(BUILDER.of(new byte[] {1}), json("\"x\"")), "ARRAY<VARIANT>"));
    }

    @ParameterizedTest
    @MethodSource({"typesOfOneValue", "mergedTypes"})
    void testSchemaOf(final Variant variant, final String expected) {
        assertThat(VariantSchema.of(variant)).hasToString(expected);
        // the result is a type that Flink parses back to the same string
        assertThat(
                        LogicalTypeParser.parse(expected, VariantSchemaTest.class.getClassLoader())
                                .asSummaryString())
                .isEqualTo(expected);
    }

    private static Variant json(final String json) {
        try {
            return BinaryVariantInternalBuilder.parseJson(json, false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Variant array(final Variant... elements) {
        final VariantArrayBuilder array = BUILDER.array();
        for (final Variant element : elements) {
            array.add(element);
        }
        return array.build();
    }
}
