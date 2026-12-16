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

package org.apache.flink.table.runtime.typeutils.benchmark;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.table.data.BoxedWrapperRowData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.binary.NestedRowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.Schema;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.variant.BinaryVariant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.IntSummaryStatistics;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationBenchmark.DISTINCT_ROWS;
import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationBenchmark.PAGE_SIZE;
import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationBenchmark.ROWS_PER_INVOCATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** Tests that {@link RowDataSerializationBenchmark} measures what it claims to measure. */
class RowDataSerializationBenchmarkTest {

    private RowDataSerializationBenchmark benchmark;

    @BeforeEach
    void setUp() {
        benchmark = new RowDataSerializationBenchmark();
        benchmark.setUp();
    }

    @Test
    void copyRowsReturnsEqualRows() {
        final RowDataSerializer serializer = serializer(SqlSerializationBenchmarkData.MIXED);
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] copies = benchmark.copyRows();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final RowData input = benchmark.copyInputs()[start + i];
                assertThat(copies[i]).isNotSameAs(input);
                assertThat(binary(serializer, (RowData) copies[i]))
                        .isEqualTo(binary(serializer, input));
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("serializeBenchmarks")
    void serializedRowsReadBackAsTheirBinaryForm(
            Schema schema,
            Function<RowDataSerializationBenchmark, RowData[]> inputs,
            SerializeInvocation serializeInvocation)
            throws IOException {
        final RowDataSerializer serializer = serializer(schema);
        final RowData[] rows = inputs.apply(benchmark);
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final int length = serializeInvocation.run(benchmark);
            final DataInputDeserializer input =
                    new DataInputDeserializer(benchmark.output().getSharedBuffer(), 0, length);
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                assertThat(serializer.deserialize(input))
                        .isEqualTo(binary(serializer, rows[start + i]));
            }
            assertThat(input.available()).isZero();
        }
    }

    @Test
    void binaryRowsRoundTrip() throws IOException {
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] rows = benchmark.serializeAndDeserializeBinaryRows();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                assertThat(rows[i]).isEqualTo(benchmark.binaryInputs()[start + i]);
            }
        }
    }

    @Test
    void readRowsReturnEveryFieldOfTheirInput() throws IOException {
        final Schema schema = SqlSerializationBenchmarkData.VAR_LEN;
        final RowDataSerializer serializer = serializer(schema);
        final int fieldCount = schema.rowType.getFieldCount();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] fields = benchmark.readVarLenRows();
            assertThat(fields).hasSize(ROWS_PER_INVOCATION * fieldCount);
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final GenericRowData read =
                        GenericRowData.of(
                                Arrays.copyOfRange(fields, i * fieldCount, (i + 1) * fieldCount));
                assertThat(binary(serializer, read))
                        .isEqualTo(binary(serializer, benchmark.varLenReadInputs()[start + i]));
            }
        }
    }

    @Test
    void variantRowsReadBackTheirDocuments() throws IOException {
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] documents = benchmark.serializeAndReadVariantRows();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final RowData input = benchmark.variantInputs()[start + i];
                if (input.isNullAt(1)) {
                    assertThat(documents[i]).isNull();
                } else {
                    assertThat(documents[i])
                            .isNotSameAs(input.getVariant(1))
                            .isEqualTo(input.getVariant(1));
                }
            }
        }
    }

    @Test
    void variantDocumentsRangeFromSmallToAboutOneKilobyte() {
        final IntSummaryStatistics sizes =
                Arrays.stream(benchmark.variantInputs())
                        .filter(row -> !row.isNullAt(1))
                        .map(row -> (BinaryVariant) row.getVariant(1))
                        .mapToInt(doc -> doc.getValue().length + doc.getMetadata().length)
                        .summaryStatistics();
        assertThat(sizes.getMin()).isLessThan(64);
        assertThat(sizes.getMax()).isBetween(800, 1500);
        assertThat(
                        Arrays.stream(benchmark.variantInputs())
                                .filter(row -> !row.isNullAt(1))
                                .map(row -> (BinaryVariant) row.getVariant(1))
                                .mapToInt(doc -> doc.getValue().length + doc.getMetadata().length)
                                .filter(size -> size > 100 && size < 400))
                .isNotEmpty();
    }

    @Test
    void pagedRowsAreAllMappedAndSpanSeveralPages() throws IOException {
        final RowDataSerializer serializer = serializer(SqlSerializationBenchmarkData.MIXED);
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            int expectedBytes = 0;
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                expectedBytes +=
                        binary(serializer, benchmark.pagedInputs()[start + i]).getSizeInBytes();
            }
            assertThat(expectedBytes).isGreaterThan(PAGE_SIZE);
            assertThat(benchmark.serializeAndMapPagedRows()).isEqualTo(expectedBytes);
        }
    }

    @Test
    void copyInputsMixRowDataImplementations() {
        assertThat(countByClass(benchmark.copyInputs()))
                .containsOnlyKeys(
                        GenericRowData.class,
                        BoxedWrapperRowData.class,
                        JoinedRowData.class,
                        BinaryRowData.class)
                .allSatisfy((type, count) -> assertThat(count).isEqualTo(DISTINCT_ROWS / 4L));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nonBinaryInputs")
    void nonBinaryInputsMixRowDataImplementations(
            Function<RowDataSerializationBenchmark, RowData[]> inputs) {
        assertThat(countByClass(inputs.apply(benchmark)))
                .containsOnlyKeys(
                        GenericRowData.class, BoxedWrapperRowData.class, JoinedRowData.class);
    }

    @Test
    void copyInputsContainNestedRowData() {
        final RowType mixedType = SqlSerializationBenchmarkData.MIXED.rowType;
        final int nestedPos = mixedType.getFieldCount() - 1;
        final long nestedRowData =
                Arrays.stream(benchmark.copyInputs())
                        .filter(row -> row instanceof GenericRowData)
                        .map(row -> ((GenericRowData) row).getField(nestedPos))
                        .filter(field -> field instanceof NestedRowData)
                        .count();
        assertThat(nestedRowData).isPositive();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("schemas")
    void nullableFieldsAreSometimesNull(Schema schema) {
        final GenericRowData[] rows =
                SqlSerializationBenchmarkData.genericRows(
                        schema,
                        DISTINCT_ROWS,
                        SqlSerializationBenchmarkData.StringBacking.JAVA_STRING);
        long nullable = 0;
        long nulls = 0;
        for (GenericRowData row : rows) {
            for (int i = 0; i < row.getArity(); i++) {
                if (schema.rowType.getTypeAt(i).isNullable()) {
                    nullable++;
                    nulls += row.isNullAt(i) ? 1 : 0;
                }
            }
        }
        assertThat((double) nulls / nullable).isBetween(0.05, 0.15);
    }

    @Test
    void varLenStringsAreEncodedAgainOnEveryInvocation() throws IOException {
        final int name = SqlSerializationBenchmarkData.VAR_LEN.rowType.getFieldIndex("name");
        final RowData row = firstRowWithValue(benchmark.varLenInputs(), name);
        final StringData before = row.getString(name);
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            benchmark.serializeVarLenRows();
        }
        final StringData after = row.getString(name);
        assertThat(after).isNotSameAs(before).isEqualTo(before);
        assertThat(((BinaryStringData) after).getJavaObject()).isEqualTo(before.toString());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("preEncodedInputs")
    void otherInputsHoldEncodedStrings(
            Schema schema, Function<RowDataSerializationBenchmark, RowData[]> inputs) {
        assertEncodedStrings(schema, inputs.apply(benchmark));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("varLenInputs")
    void varLenDecimalsCoverBothNonCompactRepresentations(
            Function<RowDataSerializationBenchmark, RowData[]> inputs) {
        final RowType type = SqlSerializationBenchmarkData.VAR_LEN.rowType;
        final int fitsLong = type.getFieldIndex("price");
        final int big = type.getFieldIndex("total");
        for (RowData row : inputs.apply(benchmark)) {
            if (!row.isNullAt(fitsLong)) {
                final DecimalData value = row.getDecimal(fitsLong, 30, 8);
                assertThat(value.toBigDecimal().unscaledValue().bitLength()).isLessThan(64);
            }
            if (!row.isNullAt(big)) {
                final DecimalData value = row.getDecimal(big, 38, 10);
                assertThat(value.toBigDecimal().unscaledValue().bitLength())
                        .isGreaterThanOrEqualTo(64);
            }
        }
    }

    private static Stream<Arguments> serializeBenchmarks() {
        return Stream.of(
                arguments(
                        named("fixed", SqlSerializationBenchmarkData.FIXED),
                        inputs(RowDataSerializationBenchmark::fixedInputs),
                        (SerializeInvocation) RowDataSerializationBenchmark::serializeFixedRows),
                arguments(
                        named("varLen", SqlSerializationBenchmarkData.VAR_LEN),
                        inputs(RowDataSerializationBenchmark::varLenInputs),
                        (SerializeInvocation) RowDataSerializationBenchmark::serializeVarLenRows),
                arguments(
                        named("nested", SqlSerializationBenchmarkData.NESTED),
                        inputs(RowDataSerializationBenchmark::nestedInputs),
                        (SerializeInvocation) RowDataSerializationBenchmark::serializeNestedRows));
    }

    private static Stream<Arguments> nonBinaryInputs() {
        return Stream.of(
                arguments(named("fixed", inputs(RowDataSerializationBenchmark::fixedInputs))),
                arguments(named("varLen", inputs(RowDataSerializationBenchmark::varLenInputs))),
                arguments(named("nested", inputs(RowDataSerializationBenchmark::nestedInputs))),
                arguments(named("paged", inputs(RowDataSerializationBenchmark::pagedInputs))),
                arguments(
                        named(
                                "readVarLen",
                                inputs(RowDataSerializationBenchmark::varLenReadInputs))),
                arguments(named("variant", inputs(RowDataSerializationBenchmark::variantInputs))));
    }

    private static Stream<Arguments> varLenInputs() {
        return Stream.of(
                arguments(named("serialize", inputs(RowDataSerializationBenchmark::varLenInputs))),
                arguments(named("read", inputs(RowDataSerializationBenchmark::varLenReadInputs))));
    }

    private static Stream<Arguments> schemas() {
        return Stream.of(
                arguments(named("fixed", SqlSerializationBenchmarkData.FIXED)),
                arguments(named("varLen", SqlSerializationBenchmarkData.VAR_LEN)),
                arguments(named("nested", SqlSerializationBenchmarkData.NESTED)),
                arguments(named("mixed", SqlSerializationBenchmarkData.MIXED)),
                arguments(named("variant", SqlSerializationBenchmarkData.VARIANT)));
    }

    private static Stream<Arguments> preEncodedInputs() {
        return Stream.of(
                arguments(
                        named("copy", SqlSerializationBenchmarkData.MIXED),
                        inputs(RowDataSerializationBenchmark::copyInputs)),
                arguments(
                        named("paged", SqlSerializationBenchmarkData.MIXED),
                        inputs(RowDataSerializationBenchmark::pagedInputs)),
                arguments(
                        named("fixed", SqlSerializationBenchmarkData.FIXED),
                        inputs(RowDataSerializationBenchmark::fixedInputs)),
                arguments(
                        named("nested", SqlSerializationBenchmarkData.NESTED),
                        inputs(RowDataSerializationBenchmark::nestedInputs)),
                arguments(
                        named("readVarLen", SqlSerializationBenchmarkData.VAR_LEN),
                        inputs(RowDataSerializationBenchmark::varLenReadInputs)));
    }

    private static Function<RowDataSerializationBenchmark, RowData[]> inputs(
            Function<RowDataSerializationBenchmark, RowData[]> accessor) {
        return accessor;
    }

    private static RowData firstRowWithValue(RowData[] rows, int pos) {
        return Arrays.stream(rows).filter(row -> !row.isNullAt(pos)).findFirst().orElseThrow();
    }

    private static void assertEncodedStrings(Schema schema, RowData[] rows) {
        for (RowData row : rows) {
            for (int i = 0; i < schema.rowType.getFieldCount(); i++) {
                if (schema.rowType.getTypeAt(i).getTypeRoot() == LogicalTypeRoot.VARCHAR
                        && !row.isNullAt(i)) {
                    assertThat(((BinaryStringData) row.getString(i)).getBinarySection())
                            .isNotNull();
                }
            }
        }
    }

    private static RowDataSerializer serializer(Schema schema) {
        return new RowDataSerializer(schema.rowType);
    }

    private static BinaryRowData binary(RowDataSerializer serializer, RowData row) {
        return serializer.toBinaryRow(row).copy();
    }

    private static Map<Class<?>, Long> countByClass(RowData[] rows) {
        return Arrays.stream(rows)
                .collect(
                        Collectors.groupingBy(
                                row -> (Class<?>) row.getClass(), Collectors.counting()));
    }

    /** One invocation of a serialization benchmark method, returning the serialized length. */
    @FunctionalInterface
    private interface SerializeInvocation {
        int run(RowDataSerializationBenchmark benchmark) throws IOException;
    }
}
