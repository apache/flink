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

package org.apache.flink.table.planner.calcite;

import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.legacy.types.logical.TypeInformationRawType;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BitmapType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DayTimeIntervalType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.GeographyType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.NullType;
import org.apache.flink.table.types.logical.RawType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.UuidType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.types.logical.utils.LogicalTypeMerging;

import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.DayOfWeek;
import java.time.Month;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlinkTypeFactory}. */
@Execution(ExecutionMode.CONCURRENT)
class FlinkTypeFactoryTest {

    static Stream<LogicalType> testInternalToRelType() {
        return Stream.of(
                new BooleanType(),
                new TinyIntType(),
                VarCharType.STRING_TYPE,
                new DoubleType(),
                new FloatType(),
                new IntType(),
                new BigIntType(),
                new SmallIntType(),
                new VarBinaryType(VarBinaryType.MAX_LENGTH),
                new DateType(),
                new TimeType(),
                new TimestampType(3),
                new LocalZonedTimestampType(3),
                new UuidType(),
                new ArrayType(new DoubleType()),
                new MapType(new DoubleType(), VarCharType.STRING_TYPE),
                RowType.of(new DoubleType(), VarCharType.STRING_TYPE),
                new RawType<>(
                        DayOfWeek.class,
                        new KryoSerializer<>(DayOfWeek.class, new SerializerConfigImpl())));
    }

    @MethodSource("testInternalToRelType")
    @ParameterizedTest
    void testInternalToRelType(LogicalType logicalType) {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(logicalType.copy(true))))
                .isEqualTo(logicalType.copy(true));
        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(
                                        logicalType.copy(false))))
                .isEqualTo(logicalType.copy(false));
        // twice for cache.
        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(logicalType.copy(true))))
                .isEqualTo(logicalType.copy(true));
        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(
                                        logicalType.copy(false))))
                .isEqualTo(logicalType.copy(false));
    }

    @Test
    void testInternalToRelTypeNull() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        LogicalType logicalType = new NullType();

        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(logicalType.copy(true))))
                .isEqualTo(logicalType.copy(true));

        assertThat(
                        FlinkTypeFactory.toLogicalType(
                                typeFactory.createFieldTypeFromLogicalType(logicalType.copy(true))))
                .isEqualTo(logicalType.copy(true));
    }

    @Test
    void testDayTimeIntervalLeadingPrecisionUpToMaxIsSupported() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        RelDataType intervalType =
                typeFactory.createSqlIntervalType(
                        new SqlIntervalQualifier(
                                TimeUnit.DAY,
                                DayTimeIntervalType.MAX_DAY_PRECISION,
                                TimeUnit.SECOND,
                                RelDataType.PRECISION_NOT_SPECIFIED,
                                SqlParserPos.ZERO));

        assertThat(FlinkTypeFactory.toLogicalType(intervalType))
                .isEqualTo(DataTypes.INTERVAL(DataTypes.SECOND(3)).notNull().getLogicalType());
    }

    @Test
    void testDayTimeIntervalLeadingPrecisionAboveMaxIsRejected() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        RelDataType intervalType =
                typeFactory.createSqlIntervalType(
                        new SqlIntervalQualifier(
                                TimeUnit.DAY,
                                DayTimeIntervalType.MAX_DAY_PRECISION + 1,
                                TimeUnit.SECOND,
                                RelDataType.PRECISION_NOT_SPECIFIED,
                                SqlParserPos.ZERO));

        assertThatThrownBy(() -> FlinkTypeFactory.toLogicalType(intervalType))
                .isInstanceOf(TableException.class)
                .hasMessageContaining(
                        "DAY_INTERVAL_TYPES precision is not supported: "
                                + (DayTimeIntervalType.MAX_DAY_PRECISION + 1));
    }

    @Test
    void testDecimalInferType() {
        assertThat(LogicalTypeMerging.findSumAggType(new DecimalType(10, 5)))
                .isEqualTo(new DecimalType(38, 5));
        assertThat(LogicalTypeMerging.findAvgAggType(new DecimalType(10, 5)))
                .isEqualTo(new DecimalType(38, 6));
    }

    @Test
    void testCanonizeType() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        TypeInformation<?> genericTypeInfo = Types.GENERIC(TestClass.class);
        TypeInformation<?> genericTypeInfo2 = Types.GENERIC(TestClass2.class);
        RelDataType genericRelType =
                typeFactory.createFieldTypeFromLogicalType(
                        new TypeInformationRawType(genericTypeInfo));
        RelDataType genericRelType2 =
                typeFactory.createFieldTypeFromLogicalType(
                        new TypeInformationRawType(genericTypeInfo));
        RelDataType genericRelType3 =
                typeFactory.createFieldTypeFromLogicalType(
                        new TypeInformationRawType(genericTypeInfo2));

        assertThat(genericRelType).as("The type expect to be canonized").isEqualTo(genericRelType2);
        assertThat(genericRelType)
                .as("The type expect to be not canonized")
                .isNotEqualTo(genericRelType3);
        assertThat(typeFactory.builder().add("f0", genericRelType).build())
                .as("The type expect to be not canonized")
                .isNotEqualTo(typeFactory.builder().add("f0", genericRelType3).build());
    }

    static Stream<Arguments> testLeastRestrictive() {
        return Stream.of(
                // Since the problem is actual for collection
                // then tests are for array, map, multiset
                // Also as https://issues.apache.org/jira/browse/CALCITE-4603 says
                // before Calcite 1.27.0  it derived the type of nested collection based on the last
                // element, for that reason the type of the last element is narrower
                // than the type of element in the middle
                Arguments.of(
                        Arrays.asList(
                                new ArrayType(new VarCharType(6)),
                                new ArrayType(VarCharType.STRING_TYPE),
                                new ArrayType(new CharType(1))),
                        new ArrayType(VarCharType.STRING_TYPE)),
                Arguments.of(
                        Arrays.asList(
                                new MultisetType(new VarCharType(6)),
                                new MultisetType(VarCharType.STRING_TYPE),
                                new MultisetType(new CharType(1))),
                        new MultisetType(VarCharType.STRING_TYPE)),
                Arguments.of(
                        Arrays.asList(
                                new MapType(new CharType(1), new CharType(1)),
                                new MapType(VarCharType.STRING_TYPE, VarCharType.STRING_TYPE),
                                new MapType(new CharType(1), new CharType(1))),
                        new MapType(VarCharType.STRING_TYPE, VarCharType.STRING_TYPE)),
                Arguments.of(
                        Arrays.asList(
                                new MapType(new CharType(1), new VarCharType(6)),
                                new MapType(VarCharType.STRING_TYPE, VarCharType.STRING_TYPE),
                                new MapType(new CharType(1), new CharType(1))),
                        new MapType(VarCharType.STRING_TYPE, VarCharType.STRING_TYPE)));
    }

    @MethodSource("testLeastRestrictive")
    @ParameterizedTest
    void testLeastRestrictive(List<LogicalType> input, LogicalType expected) {
        assertLeastRestrictive(input, expected);
    }

    static Stream<Arguments> testLeastRestrictiveGeographyCases() {
        return Stream.of(
                Arguments.of(
                        Arrays.asList(new GeographyType(false), new GeographyType(false)),
                        new GeographyType(false)),
                Arguments.of(
                        Arrays.asList(new GeographyType(false), new GeographyType(true)),
                        new GeographyType(true)),
                Arguments.of(
                        Arrays.asList(new GeographyType(false), new NullType()),
                        new GeographyType(true)),
                Arguments.of(
                        Arrays.asList(new NullType(), new GeographyType(false)),
                        new GeographyType(true)));
    }

    @MethodSource("testLeastRestrictiveGeographyCases")
    @ParameterizedTest
    void testLeastRestrictiveGeographyCases(List<LogicalType> input, LogicalType expected) {
        assertLeastRestrictive(input, expected);
    }

    static Stream<Arguments> testLeastRestrictiveIncompatibleGeographyCases() {
        return Stream.of(
                Arguments.of(Arrays.asList(new GeographyType(), new BitmapType())),
                Arguments.of(Arrays.asList(new GeographyType(), new IntType())));
    }

    static Stream<Arguments> testRowNullCommonType() {
        return Stream.of(
                Arguments.of(false, new GeographyType(false)),
                Arguments.of(true, new GeographyType(false)),
                Arguments.of(false, new IntType(false)),
                Arguments.of(true, new IntType(false)));
    }

    @MethodSource("testRowNullCommonType")
    @ParameterizedTest
    void testRowNullCommonType(boolean nullFirst, LogicalType leaf) {
        final FlinkTypeFactory typeFactory = createTypeFactory();
        final RelDataType record =
                typeFactory.createFieldTypeFromLogicalType(RowType.of(false, leaf));
        final RelDataType nullType = typeFactory.createFieldTypeFromLogicalType(new NullType());
        final RelDataType result =
                typeFactory.leastRestrictive(
                        nullFirst
                                ? Arrays.asList(nullType, record)
                                : Arrays.asList(record, nullType));
        assertThat(result).isNotNull();
        assertThat(result.isStruct()).isTrue();
        assertThat(result.isNullable()).isTrue();
        final RelDataType field = result.getFieldList().get(0).getType();
        assertThat(field.getSqlTypeName())
                .isEqualTo(record.getFieldList().get(0).getType().getSqlTypeName());
        assertThat(field.isNullable())
                .isEqualTo(record.getFieldList().get(0).getType().isNullable());
        final FlinkRexBuilder rex = new FlinkRexBuilder(typeFactory);
        final RelDataType accessType =
                rex.makeFieldAccess(rex.makeInputRef(result, 0), 0).getType();
        assertThat(accessType.isNullable()).isTrue();
        assertThat(accessType.getSqlTypeName()).isEqualTo(field.getSqlTypeName());
    }

    @MethodSource("testLeastRestrictiveIncompatibleGeographyCases")
    @ParameterizedTest
    void testLeastRestrictiveIncompatibleGeographyCases(List<LogicalType> input) {
        assertLeastRestrictiveIsNull(input);
    }

    static Stream<Arguments> testLeastRestrictiveBitmapRegressionCases() {
        return Stream.of(
                Arguments.of(
                        Arrays.asList(new BitmapType(false), new BitmapType(false)),
                        new BitmapType(false)),
                Arguments.of(Arrays.asList(new BitmapType(false), new BitmapType(true)), null),
                Arguments.of(Arrays.asList(new BitmapType(false), new NullType()), null));
    }

    @MethodSource("testLeastRestrictiveBitmapRegressionCases")
    @ParameterizedTest
    void testLeastRestrictiveBitmapRegressionCases(List<LogicalType> input, LogicalType expected) {
        if (expected == null) {
            assertLeastRestrictiveIsNull(input);
        } else {
            assertLeastRestrictive(input, expected);
        }
    }

    static Stream<Arguments> testLeastRestrictiveRawRegressionCases() {
        return Stream.of(
                Arguments.of(
                        Arrays.asList(
                                rawType(DayOfWeek.class, false), rawType(DayOfWeek.class, false)),
                        rawType(DayOfWeek.class, false)),
                Arguments.of(
                        Arrays.asList(
                                rawType(DayOfWeek.class, false), rawType(DayOfWeek.class, true)),
                        null),
                Arguments.of(Arrays.asList(rawType(DayOfWeek.class, false), new NullType()), null),
                Arguments.of(
                        Arrays.asList(rawType(DayOfWeek.class, false), rawType(Month.class, false)),
                        null));
    }

    @MethodSource("testLeastRestrictiveRawRegressionCases")
    @ParameterizedTest
    void testLeastRestrictiveRawRegressionCases(List<LogicalType> input, LogicalType expected) {
        if (expected == null) {
            assertLeastRestrictiveIsNull(input);
        } else {
            assertLeastRestrictive(input, expected);
        }
    }

    private static void assertLeastRestrictive(List<LogicalType> input, LogicalType expected) {
        FlinkTypeFactory typeFactory = createTypeFactory();

        assertThat(
                        typeFactory.leastRestrictive(
                                input.stream()
                                        .map(typeFactory::createFieldTypeFromLogicalType)
                                        .collect(Collectors.toList())))
                .isEqualTo(typeFactory.createFieldTypeFromLogicalType(expected));
    }

    @Test
    void testLeastRestrictiveGeographyNullability() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        assertThat(
                        typeFactory.leastRestrictive(
                                Stream.of(
                                                new GeographyType(false),
                                                new GeographyType(true),
                                                new NullType())
                                        .map(typeFactory::createFieldTypeFromLogicalType)
                                        .collect(Collectors.toList())))
                .isEqualTo(typeFactory.createFieldTypeFromLogicalType(new GeographyType(true)));
    }

    @Test
    void testLeastRestrictiveIncompatibleExtensionTypes() {
        FlinkTypeFactory typeFactory =
                new FlinkTypeFactory(
                        Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);

        assertThat(
                        typeFactory.leastRestrictive(
                                Stream.of(new GeographyType(), new BitmapType())
                                        .map(typeFactory::createFieldTypeFromLogicalType)
                                        .collect(Collectors.toList())))
                .isNull();
    }

    private static void assertLeastRestrictiveIsNull(List<LogicalType> input) {
        FlinkTypeFactory typeFactory = createTypeFactory();

        assertThat(
                        typeFactory.leastRestrictive(
                                input.stream()
                                        .map(typeFactory::createFieldTypeFromLogicalType)
                                        .collect(Collectors.toList())))
                .isNull();
    }

    private static FlinkTypeFactory createTypeFactory() {
        return new FlinkTypeFactory(
                Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    }

    private static <T> RawType<T> rawType(Class<T> clazz, boolean nullable) {
        return (RawType<T>)
                new RawType<>(clazz, new KryoSerializer<>(clazz, new SerializerConfigImpl()))
                        .copy(nullable);
    }

    public static class TestClass {
        public int f0;
        public String f1;
    }

    public static class TestClass2 {
        public int f0;
        public String f1;
    }
}
