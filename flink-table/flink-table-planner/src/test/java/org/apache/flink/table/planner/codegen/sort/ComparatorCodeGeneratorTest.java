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

package org.apache.flink.table.planner.codegen.sort;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction.GeneratedComparator;
import org.apache.flink.table.functions.TableSemantics.SortDirection;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.DistinctType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.utils.TypeConversions;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ComparatorCodeGenerator#genComparator}. */
class ComparatorCodeGeneratorTest {

    @Test
    void testRowOrdersFieldByFieldWithNullFirst() {
        final GeneratedComparator comparator =
                open(
                        DataTypes.ROW(
                                        DataTypes.FIELD("a", DataTypes.INT()),
                                        DataTypes.FIELD("b", DataTypes.STRING()))
                                .toInternal());

        assertThat(comparator.compare(row(1, "b"), row(2, "a"))).isNegative();
        assertThat(comparator.compare(row(1, "b"), row(1, "a"))).isPositive();
        assertThat(comparator.compare(row(1, "a"), row(1, "a"))).isZero();
        assertThat(comparator.compare(row(null, "z"), row(0, "a"))).isNegative();
        assertThat(comparator.compare(row(1, null), row(1, "a"))).isNegative();
        assertThat(comparator.compare(row(null, null), row(null, null))).isZero();
        assertThat(comparator.compare(null, row(1, "a"))).isNegative();
        assertThat(comparator.compare(row(1, "a"), null)).isPositive();
        assertThat(comparator.compare(null, null)).isZero();
    }

    @Test
    void testStructuredTypeOrdersFieldByField() {
        final GeneratedComparator comparator =
                open(
                        DataTypes.STRUCTURED(
                                        Point.class,
                                        DataTypes.FIELD("a", DataTypes.INT()),
                                        DataTypes.FIELD("b", DataTypes.STRING()))
                                .toInternal());

        assertThat(comparator.compare(row(1, "b"), row(2, "a"))).isNegative();
        assertThat(comparator.compare(row(1, "b"), row(1, "a"))).isPositive();
        assertThat(comparator.compare(row(null, "z"), row(0, "a"))).isNegative();
        assertThat(comparator.compare(null, row(1, "a"))).isNegative();
    }

    @Test
    void testNonRowIsComparedAsRowOfOneField() {
        final GeneratedComparator comparator = open(DataTypes.BIGINT().toInternal());

        assertThat(comparator.compare(1L, 2L)).isNegative();
        assertThat(comparator.compare(2L, 1L)).isPositive();
        assertThat(comparator.compare(null, 1L)).isNegative();
    }

    @Test
    void testOrderSetsDirectionAndNullPosition() {
        final DataType rowType = DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT())).toInternal();

        final GeneratedComparator ascNullsLast = open(rowType, SortDirection.ASC_NULLS_LAST);
        assertThat(ascNullsLast.compare(row(1, null), row(2, null))).isNegative();
        assertThat(ascNullsLast.compare(row(null, null), row(1, null))).isPositive();
        assertThat(ascNullsLast.compare(null, row(1, null))).isPositive();

        final GeneratedComparator descNullsFirst = open(rowType, SortDirection.DESC_NULLS_FIRST);
        assertThat(descNullsFirst.compare(row(1, null), row(2, null))).isPositive();
        assertThat(descNullsFirst.compare(row(null, null), row(1, null))).isNegative();
        assertThat(descNullsFirst.compare(null, row(1, null))).isNegative();

        final GeneratedComparator descNullsLast =
                open(DataTypes.BIGINT().toInternal(), SortDirection.DESC_NULLS_LAST);
        assertThat(descNullsLast.compare(1L, 2L)).isPositive();
        assertThat(descNullsLast.compare(null, 1L)).isPositive();
    }

    @Test
    void testBinaryOrdersUnsignedInBinaryAndGenericRows() {
        final DataType rowType =
                DataTypes.ROW(DataTypes.FIELD("a", DataTypes.BYTES())).toInternal();
        final GeneratedComparator comparator = open(rowType);
        final byte[] small = {1, 2, 0x7f};
        final byte[] large = {1, 2, (byte) 0x80};

        assertThat(comparator.compare(binaryRow(small), binaryRow(large))).isNegative();
        assertThat(comparator.compare(binaryRow(large), GenericRowData.of((Object) small)))
                .isPositive();
        assertThat(comparator.compare(GenericRowData.of((Object) small), binaryRow(small)))
                .isZero();
        assertThat(comparator.compare(binaryRow(new byte[] {1, 2}), binaryRow(small))).isNegative();

        final GeneratedComparator desc = open(rowType, SortDirection.DESC_NULLS_LAST);
        assertThat(desc.compare(binaryRow(small), binaryRow(large))).isPositive();
    }

    @Test
    void testDistinctTypeOfBinaryOrdersLikeItsSourceType() {
        final DistinctType distinctType =
                DistinctType.newBuilder(
                                ObjectIdentifier.of("cat", "db", "Bytes"),
                                new VarBinaryType(VarBinaryType.MAX_LENGTH))
                        .build();
        final GeneratedComparator comparator =
                open(
                        DataTypes.ROW(
                                        DataTypes.FIELD(
                                                "a",
                                                TypeConversions.fromLogicalToDataType(
                                                        distinctType)))
                                .toInternal());

        assertThat(
                        comparator.compare(
                                binaryRow(new byte[] {0x7f}), binaryRow(new byte[] {(byte) 0x80})))
                .isNegative();
    }

    @Test
    void testUnorderableTypeIsRejected() {
        assertThatThrownBy(
                        () ->
                                ComparatorCodeGenerator.genComparator(
                                        new Configuration(),
                                        Thread.currentThread().getContextClassLoader(),
                                        DataTypes.MAP(DataTypes.INT(), DataTypes.INT())
                                                .toInternal(),
                                        SortDirection.ASC_NULLS_FIRST))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Type 'MAP<INT, INT>' cannot be ordered, so it cannot be used as a key "
                                + "for sorting, grouping, or joining (for example in ORDER BY, "
                                + "GROUP BY, DISTINCT, or a join condition). Remove it from the "
                                + "key, or replace it with a value that can be ordered.");
    }

    private static GeneratedComparator open(final DataType dataType) {
        return open(dataType, SortDirection.ASC_NULLS_FIRST);
    }

    private static GeneratedComparator open(
            final DataType dataType, final SortDirection direction) {
        final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        final GeneratedComparator comparator =
                ComparatorCodeGenerator.genComparator(
                        new Configuration(), classLoader, dataType, direction);
        comparator.open(new FunctionContext(null, classLoader, null));
        return comparator;
    }

    private static BinaryRowData binaryRow(final byte[] value) {
        final BinaryRowData row = new BinaryRowData(1);
        final BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeBinary(0, value);
        writer.complete();
        return row;
    }

    private static GenericRowData row(final Integer a, final String b) {
        return GenericRowData.of(a, b == null ? null : StringData.fromString(b));
    }

    /** Structured type under test. */
    public static class Point {
        public Integer a;
        public String b;
    }
}
