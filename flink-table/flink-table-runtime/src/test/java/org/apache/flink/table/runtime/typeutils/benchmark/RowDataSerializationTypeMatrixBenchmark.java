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

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.GeographyData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.FieldGenerator;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.StringBacking;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.bitmap.Bitmap;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;

import static org.apache.flink.table.api.DataTypes.FIELD;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.bytes;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.decimal;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.intArray;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.string;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.stringArray;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.stringLongMap;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.timestamp;

/**
 * Diagnostic benchmark with one case per logical type and per cost branch inside a type, for
 * locating a regression reported by {@link RowDataSerializationBenchmark}. Each case uses a row of
 * a BIGINT key and the field under test. It does not run nightly: run it by hand on the commits
 * before and after a nightly regression, or before and after a change to the serializer of one
 * type.
 */
public class RowDataSerializationTypeMatrixBenchmark {

    public static final int ROWS_PER_INVOCATION = 256;

    static final int DISTINCT_ROWS = 1024;

    private static final char[] ASCII = "abcdefghijklmnopqrstuvwxyz0123456789".toCharArray();

    private static final char[] NON_ASCII = "йцукенгшщзхъфывапролджэ的是不了人我在有他这为之大来".toCharArray();

    /** A field type, or a cost branch within one, together with its value generator. */
    public enum TypeCase {
        BOOLEAN(DataTypes.BOOLEAN(), (r, b) -> r.nextBoolean()),
        TINYINT(DataTypes.TINYINT(), (r, b) -> (byte) r.nextInt()),
        SMALLINT(DataTypes.SMALLINT(), (r, b) -> (short) r.nextInt()),
        INTEGER(DataTypes.INT(), (r, b) -> r.nextInt()),
        BIGINT(DataTypes.BIGINT(), (r, b) -> r.nextLong()),
        FLOAT(DataTypes.FLOAT(), (r, b) -> (float) r.nextDouble()),
        DOUBLE(DataTypes.DOUBLE(), (r, b) -> r.nextDouble()),
        DATE(DataTypes.DATE(), (r, b) -> r.nextInt(20_000)),
        TIME(DataTypes.TIME(0), (r, b) -> r.nextInt(86_400_000)),
        INTERVAL_YEAR_MONTH(
                DataTypes.INTERVAL(DataTypes.YEAR(), DataTypes.MONTH()), (r, b) -> r.nextInt(240)),
        INTERVAL_DAY_TIME(
                DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)),
                (r, b) -> r.nextLong(86_400_000_000L)),
        CHAR(DataTypes.CHAR(5), (r, b) -> string(r, b, ASCII, 5, 5), true),
        STRING_INLINE(DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 1, 7), true),
        STRING_ASCII(DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 64, 128), true),
        STRING_NON_ASCII(DataTypes.STRING(), (r, b) -> string(r, b, NON_ASCII, 32, 64), true),
        STRING_UTF8_BYTES(
                DataTypes.STRING(), (r, b) -> string(r, StringBacking.UTF8_BYTES, ASCII, 64, 128)),
        BINARY(DataTypes.BINARY(7), (r, b) -> bytes(r, 7, 7)),
        VARBINARY(DataTypes.BYTES(), (r, b) -> bytes(r, 32, 128)),
        UUID(DataTypes.UUID(), (r, b) -> bytes(r, 16, 16)),
        DECIMAL_COMPACT(DataTypes.DECIMAL(18, 2), (r, b) -> decimal(r, 18, 2, 15)),
        DECIMAL_FITS_LONG(DataTypes.DECIMAL(30, 8), (r, b) -> decimal(r, 30, 8, 12)),
        DECIMAL_BIG(DataTypes.DECIMAL(38, 10), (r, b) -> decimal(r, 38, 10, 36)),
        TIMESTAMP_COMPACT(DataTypes.TIMESTAMP(3), (r, b) -> timestamp(r, false)),
        TIMESTAMP_NANOS(DataTypes.TIMESTAMP(9), (r, b) -> timestamp(r, true)),
        TIMESTAMP_LTZ_COMPACT(DataTypes.TIMESTAMP_LTZ(3), (r, b) -> timestamp(r, false)),
        TIMESTAMP_LTZ_NANOS(DataTypes.TIMESTAMP_LTZ(9), (r, b) -> timestamp(r, true)),
        ARRAY_INT_FIXED_SIZE(
                DataTypes.ARRAY(DataTypes.INT().notNull()), (r, b) -> intArray(r, 8, 8)),
        ARRAY_INT_VARYING_SIZE(
                DataTypes.ARRAY(DataTypes.INT().notNull()), (r, b) -> intArray(r, 0, 16)),
        ARRAY_STRING(DataTypes.ARRAY(DataTypes.STRING()), (r, b) -> stringArray(r, b, 0, 8), true),
        MAP(
                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.BIGINT()),
                (r, b) -> stringLongMap(r, b, 0, 8)),
        MULTISET(DataTypes.MULTISET(DataTypes.STRING().notNull()), TypeCase::multiset),
        ROW(
                DataTypes.ROW(FIELD("x", DataTypes.INT()), FIELD("y", DataTypes.STRING())),
                (r, b) -> GenericRowData.of(r.nextInt(), string(r, b, ASCII, 8, 24)),
                true),
        RAW(
                DataTypes.RAW(String.class, StringSerializer.INSTANCE),
                (r, b) -> RawValueData.fromObject(new String(bytes(r, 16, 48))),
                true),
        VARIANT(DataTypes.VARIANT(), (r, b) -> SqlSerializationBenchmarkData.variant(r)),
        GEOGRAPHY(DataTypes.GEOGRAPHY(), TypeCase::geography),
        BITMAP(DataTypes.BITMAP(), TypeCase::bitmap);

        final DataType dataType;
        final FieldGenerator generator;

        /**
         * Whether values are created lazily from a Java object and materialize on first use, so
         * that each operation has to start from a fresh value. Never true for maps: hashing a
         * string key encodes it.
         */
        final boolean lazy;

        TypeCase(DataType dataType, FieldGenerator generator) {
            this(dataType, generator, false);
        }

        TypeCase(DataType dataType, FieldGenerator generator, boolean lazy) {
            this.dataType = dataType;
            this.generator = generator;
            this.lazy = lazy;
        }

        public LogicalTypeRoot typeRoot() {
            return dataType.getLogicalType().getTypeRoot();
        }

        private static Object multiset(SplittableRandom random, StringBacking backing) {
            final Map<Object, Object> counts = new HashMap<>();
            final int size = random.nextInt(9);
            for (int i = 0; i < size; i++) {
                counts.put(string(random, backing, ASCII, 4, 12), 1 + random.nextInt(5));
            }
            return new GenericMapData(counts);
        }

        private static Object geography(SplittableRandom random, StringBacking backing) {
            return GeographyData.fromBytes(
                    ByteBuffer.allocate(21)
                            .order(ByteOrder.LITTLE_ENDIAN)
                            .put((byte) 1)
                            .putInt(GeographyData.POINT)
                            .putDouble(random.nextDouble(-180, 180))
                            .putDouble(random.nextDouble(-90, 90))
                            .array());
        }

        private static Object bitmap(SplittableRandom random, StringBacking backing) {
            final int[] values = new int[1 + random.nextInt(32)];
            for (int i = 0; i < values.length; i++) {
                values[i] = random.nextInt(1 << 20);
            }
            return Bitmap.fromArray(values);
        }
    }

    private final Object[] results = new Object[ROWS_PER_INVOCATION];

    private final DataOutputSerializer output = new DataOutputSerializer(1024 * 1024);

    private final DataInputDeserializer input = new DataInputDeserializer();

    private int offset;

    private TypeCase typeCase;
    private RowDataSerializer rowSerializer;
    private TypeSerializer<Object> fieldSerializer;
    private GenericRowData[] rows;
    private Object[] fields;
    private UnaryOperator<Object> refresh;

    public void setUp(TypeCase typeCase) {
        this.typeCase = typeCase;
        final LogicalType fieldType = typeCase.dataType.getLogicalType();
        final RowType rowType =
                RowType.of(DataTypes.BIGINT().notNull().getLogicalType(), fieldType);
        rowSerializer = new RowDataSerializer(rowType);
        fieldSerializer = (TypeSerializer<Object>) InternalSerializers.create(fieldType);

        final SplittableRandom random = new SplittableRandom(SqlSerializationBenchmarkData.SEED);
        rows = new GenericRowData[DISTINCT_ROWS];
        fields = new Object[DISTINCT_ROWS];
        for (int i = 0; i < DISTINCT_ROWS; i++) {
            final Object value = typeCase.generator.next(random, StringBacking.JAVA_STRING);
            fields[i] = value;
            rows[i] = GenericRowData.of(random.nextLong(), value);
        }
        refresh = typeCase.lazy ? fresh(fieldType) : UnaryOperator.identity();
    }

    public int serializeRows() throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            final GenericRowData row = rows[start + i];
            row.setField(1, refresh.apply(fields[start + i]));
            rowSerializer.serialize(row, output);
        }
        return output.length();
    }

    public Object[] copyRows() {
        final int start = nextOffset();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            final GenericRowData row = rows[start + i];
            row.setField(1, refresh.apply(fields[start + i]));
            results[i] = rowSerializer.copy(row);
        }
        return results;
    }

    /**
     * Copies only the field, as aggregate functions do when they keep a value in an accumulator.
     */
    public Object[] copyFields() {
        final int start = nextOffset();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = fieldSerializer.copy(refresh.apply(fields[start + i]));
        }
        return results;
    }

    /**
     * Writes and reads back only the field, as for a state value of the field's type. The values
     * read back are not accessed, so for nested types the decoding of their elements is left out.
     */
    public Object[] serializeAndDeserializeFields() throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            fieldSerializer.serialize(refresh.apply(fields[start + i]), output);
        }
        input.setBuffer(output.getSharedBuffer(), 0, output.length());
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = fieldSerializer.deserialize(input);
        }
        return results;
    }

    private int nextOffset() {
        final int start = offset;
        offset = (offset + ROWS_PER_INVOCATION) % DISTINCT_ROWS;
        return start;
    }

    /**
     * Returns a function that wraps a value into a new, not yet materialized instance. Strings and
     * raw values created from Java objects encode themselves in place on the first copy, which
     * would otherwise turn every later iteration into a copy of bytes. The cost of the wrapping is
     * part of the measurement; it does not depend on the serializers under test.
     */
    private static UnaryOperator<Object> fresh(LogicalType type) {
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return value -> StringData.fromString(value.toString());
            case RAW:
                return value ->
                        RawValueData.fromObject(
                                ((RawValueData<String>) value).toObject(StringSerializer.INSTANCE));
            case ARRAY:
            case ROW:
                return value -> refreshStrings(value);
            default:
                throw new IllegalArgumentException("Type " + type + " has no lazy values");
        }
    }

    private static Object refreshStrings(Object value) {
        if (value instanceof StringData) {
            return StringData.fromString(value.toString());
        } else if (value instanceof GenericArrayData) {
            final GenericArrayData array = (GenericArrayData) value;
            if (array.isPrimitiveArray()) {
                return array;
            }
            final Object[] elements = array.toObjectArray();
            final Object[] refreshed = new Object[elements.length];
            for (int i = 0; i < elements.length; i++) {
                refreshed[i] = elements[i] == null ? null : refreshStrings(elements[i]);
            }
            return new GenericArrayData(refreshed);
        } else if (value instanceof GenericRowData) {
            final GenericRowData row = (GenericRowData) value;
            final GenericRowData refreshed = new GenericRowData(row.getArity());
            for (int i = 0; i < row.getArity(); i++) {
                final Object field = row.getField(i);
                refreshed.setField(i, field == null ? null : refreshStrings(field));
            }
            return refreshed;
        }
        return value;
    }

    TypeCase typeCase() {
        return typeCase;
    }

    GenericRowData[] rows() {
        return rows;
    }

    RowDataSerializer rowSerializer() {
        return rowSerializer;
    }

    DataOutputSerializer output() {
        return output;
    }

    DataInputDeserializer input() {
        return input;
    }
}
