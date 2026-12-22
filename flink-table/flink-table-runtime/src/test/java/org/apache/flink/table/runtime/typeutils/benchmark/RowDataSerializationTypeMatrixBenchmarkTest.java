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
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.LazyBinaryFormat;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark.TypeCase;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark.DISTINCT_ROWS;
import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark.ROWS_PER_INVOCATION;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RowDataSerializationTypeMatrixBenchmark}. */
class RowDataSerializationTypeMatrixBenchmarkTest {

    /** Type roots without a case of their own, and why. */
    private static final Map<LogicalTypeRoot, String> NOT_COVERED =
            new EnumMap<>(LogicalTypeRoot.class);

    static {
        NOT_COVERED.put(
                LogicalTypeRoot.DISTINCT_TYPE,
                "InternalSerializers delegates to the serializer of the source type");
        NOT_COVERED.put(
                LogicalTypeRoot.STRUCTURED_TYPE,
                "serialized internally by RowDataSerializer like ROW");
        for (LogicalTypeRoot root :
                EnumSet.of(
                        LogicalTypeRoot.TIMESTAMP_WITH_TIME_ZONE,
                        LogicalTypeRoot.NULL,
                        LogicalTypeRoot.SYMBOL,
                        LogicalTypeRoot.UNRESOLVED,
                        LogicalTypeRoot.DESCRIPTOR)) {
            NOT_COVERED.put(root, "InternalSerializers has no serializer for it");
        }
    }

    /**
     * Fails when Flink adds a logical type, so that the benchmark gets a case for it or a reason
     * why it does not need one.
     */
    @Test
    void everyLogicalTypeRootIsCoveredOrExplained() {
        final Set<LogicalTypeRoot> covered =
                Arrays.stream(TypeCase.values())
                        .map(TypeCase::typeRoot)
                        .collect(
                                Collectors.toCollection(
                                        () -> EnumSet.noneOf(LogicalTypeRoot.class)));
        assertThat(covered).doesNotContainAnyElementsOf(NOT_COVERED.keySet());
        final Set<LogicalTypeRoot> all = EnumSet.allOf(LogicalTypeRoot.class);
        all.removeAll(covered);
        assertThat(all).containsExactlyInAnyOrderElementsOf(NOT_COVERED.keySet());
    }

    @ParameterizedTest
    @EnumSource(TypeCase.class)
    void serializedRowsReadBackAsTheirBinaryForm(TypeCase typeCase) throws IOException {
        final RowDataSerializationTypeMatrixBenchmark benchmark = benchmark(typeCase);
        final RowDataSerializer serializer = benchmark.rowSerializer();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final int length = benchmark.serializeRows();
            final DataInputDeserializer input =
                    new DataInputDeserializer(benchmark.output().getSharedBuffer(), 0, length);
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                assertThat(serializer.deserialize(input))
                        .isEqualTo(serializer.toBinaryRow(benchmark.rows()[start + i]).copy());
            }
            assertThat(input.available()).isZero();
        }
    }

    /**
     * A case is lazy exactly when its values hold a string or raw value that is not yet encoded,
     * and only lazy cases give every invocation a new value, so that each one pays the encoding.
     */
    @ParameterizedTest
    @EnumSource(TypeCase.class)
    void lazyCasesStartEveryInvocationFromNewUnencodedValues(TypeCase typeCase) throws IOException {
        final RowDataSerializationTypeMatrixBenchmark benchmark = benchmark(typeCase);
        final GenericRowData[] rows = benchmark.rows();
        assertThat(Arrays.stream(rows).anyMatch(row -> holdsUnencodedValue(row.getField(1))))
                .isEqualTo(typeCase.lazy);

        final Object[] generated = Arrays.stream(rows).map(row -> row.getField(1)).toArray();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            benchmark.serializeRows();
        }
        for (int i = 0; i < rows.length; i++) {
            if (typeCase.lazy) {
                assertThat(rows[i].getField(1)).isNotSameAs(generated[i]);
            } else {
                assertThat(rows[i].getField(1)).isSameAs(generated[i]);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(TypeCase.class)
    void copiedRowsEqualTheirInputs(TypeCase typeCase) {
        final RowDataSerializationTypeMatrixBenchmark benchmark = benchmark(typeCase);
        final RowDataSerializer serializer = benchmark.rowSerializer();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] copies = benchmark.copyRows();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final GenericRowData input = benchmark.rows()[start + i];
                assertThat(copies[i]).isNotSameAs(input);
                assertThat(serializer.toBinaryRow((RowData) copies[i]).copy())
                        .isEqualTo(serializer.toBinaryRow(input).copy());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(TypeCase.class)
    void copiedFieldsEqualTheirInputs(TypeCase typeCase) {
        final RowDataSerializationTypeMatrixBenchmark benchmark = benchmark(typeCase);
        final RowDataSerializer serializer = benchmark.rowSerializer();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] copies = benchmark.copyFields();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final GenericRowData input = benchmark.rows()[start + i];
                final GenericRowData copied = GenericRowData.of(input.getLong(0), copies[i]);
                assertThat(serializer.toBinaryRow(copied).copy())
                        .isEqualTo(serializer.toBinaryRow(input).copy());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(TypeCase.class)
    void deserializedFieldsEqualTheirInputs(TypeCase typeCase) throws IOException {
        final RowDataSerializationTypeMatrixBenchmark benchmark = benchmark(typeCase);
        final RowDataSerializer serializer = benchmark.rowSerializer();
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] read = benchmark.serializeAndDeserializeFields();
            assertThat(benchmark.input().available()).isZero();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                final GenericRowData input = benchmark.rows()[start + i];
                final GenericRowData readBack = GenericRowData.of(input.getLong(0), read[i]);
                assertThat(serializer.toBinaryRow(readBack).copy())
                        .isEqualTo(serializer.toBinaryRow(input).copy());
            }
        }
    }

    private static boolean holdsUnencodedValue(Object value) {
        if (value instanceof LazyBinaryFormat) {
            return ((LazyBinaryFormat<?>) value).getBinarySection() == null;
        } else if (value instanceof GenericArrayData) {
            final GenericArrayData array = (GenericArrayData) value;
            return !array.isPrimitiveArray()
                    && Arrays.stream(array.toObjectArray())
                            .anyMatch(
                                    RowDataSerializationTypeMatrixBenchmarkTest
                                            ::holdsUnencodedValue);
        } else if (value instanceof GenericMapData) {
            final GenericMapData map = (GenericMapData) value;
            return holdsUnencodedValue(map.keyArray()) || holdsUnencodedValue(map.valueArray());
        } else if (value instanceof GenericRowData) {
            final GenericRowData row = (GenericRowData) value;
            for (int i = 0; i < row.getArity(); i++) {
                if (holdsUnencodedValue(row.getField(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static RowDataSerializationTypeMatrixBenchmark benchmark(TypeCase typeCase) {
        final RowDataSerializationTypeMatrixBenchmark benchmark =
                new RowDataSerializationTypeMatrixBenchmark();
        benchmark.setUp(typeCase);
        return benchmark;
    }
}
