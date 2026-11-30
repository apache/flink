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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.BoxedWrapperRowData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.types.variant.VariantBuilder;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

import static org.apache.flink.table.api.DataTypes.FIELD;

/**
 * Deterministic input rows for the SQL serialization benchmarks.
 *
 * <p>The schemas and the {@link RowData} implementations used as input follow what SQL jobs hand to
 * the serializers at runtime: sources and accumulators produce {@link GenericRowData}, Calc
 * produces {@link BoxedWrapperRowData}, joins and aggregations produce {@link JoinedRowData}, and
 * state and forwarding operators pass {@link BinaryRowData} along.
 */
final class SqlSerializationBenchmarkData {

    static final long SEED = 23072L;

    static final double NULL_RATIO = 0.1;

    private static final char[] ASCII =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".toCharArray();

    private static final char[] NON_ASCII =
            "йцукенгшщзхъфывапролджэячсмитьбю的是不了人我在有他这为之大来以个中上们到国说和地也子要时道".toCharArray();

    /** The {@link RowData} implementation an input row is built as. */
    enum InputKind {
        GENERIC,
        BOXED_WRAPPER,
        JOINED,
        BINARY
    }

    /** Whether generated strings are backed by a Java {@link String} or by UTF-8 bytes. */
    enum StringBacking {
        JAVA_STRING,
        UTF8_BYTES
    }

    /** Creates the internal value of one field. */
    @FunctionalInterface
    interface FieldGenerator {
        Object next(SplittableRandom random, StringBacking backing);
    }

    /** A field of a benchmark schema with its value generator. */
    static final class Field {
        final String name;
        final DataType dataType;
        final FieldGenerator generator;

        Field(String name, DataType dataType, FieldGenerator generator) {
            this.name = name;
            this.dataType = dataType;
            this.generator = generator;
        }
    }

    /** A row schema with generators for its fields. */
    static final class Schema {
        final List<Field> fields;
        final RowType rowType;

        Schema(Field... fields) {
            this.fields = List.of(fields);
            final DataTypes.Field[] dataTypeFields = new DataTypes.Field[fields.length];
            for (int i = 0; i < fields.length; i++) {
                dataTypeFields[i] = FIELD(fields[i].name, fields[i].dataType);
            }
            this.rowType = (RowType) DataTypes.ROW(dataTypeFields).getLogicalType();
        }

        GenericRowData nextRow(SplittableRandom random, StringBacking backing) {
            final GenericRowData row = new GenericRowData(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                final Field field = fields.get(i);
                final boolean nullable = field.dataType.getLogicalType().isNullable();
                if (nullable && random.nextDouble() < NULL_RATIO) {
                    row.setField(i, null);
                } else {
                    row.setField(i, field.generator.next(random, backing));
                }
            }
            return row;
        }
    }

    /**
     * Fixed-length fields and values that fit the fixed-length part of a binary row: primitives,
     * compact DECIMAL and TIMESTAMP, and strings of at most 7 bytes.
     */
    static final Schema FIXED =
            new Schema(
                    new Field("id", DataTypes.INT().notNull(), (r, b) -> r.nextInt()),
                    new Field("tiny", DataTypes.TINYINT(), (r, b) -> (byte) r.nextInt()),
                    new Field("small", DataTypes.SMALLINT(), (r, b) -> (short) r.nextInt()),
                    new Field("big", DataTypes.BIGINT(), (r, b) -> r.nextLong()),
                    new Field("flag", DataTypes.BOOLEAN(), (r, b) -> r.nextBoolean()),
                    new Field("ratio", DataTypes.FLOAT(), (r, b) -> (float) r.nextDouble()),
                    new Field("score", DataTypes.DOUBLE(), (r, b) -> r.nextDouble()),
                    new Field("day", DataTypes.DATE(), (r, b) -> r.nextInt(20_000)),
                    new Field("amount", DataTypes.DECIMAL(18, 2), (r, b) -> decimal(r, 18, 2, 15)),
                    new Field("ts", DataTypes.TIMESTAMP(3), (r, b) -> timestamp(r, false)),
                    new Field("code", DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 1, 7)),
                    new Field("bin", DataTypes.BYTES(), (r, b) -> bytes(r, 1, 7)));

    /**
     * Values stored in the variable-length part of a binary row: longer ASCII and non-ASCII
     * strings, binary data, non-compact DECIMAL both fitting and not fitting a long, and
     * non-compact TIMESTAMP.
     */
    static final Schema VAR_LEN =
            new Schema(
                    new Field("id", DataTypes.BIGINT().notNull(), (r, b) -> r.nextLong()),
                    new Field("name", DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 8, 32)),
                    new Field(
                            "comment", DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 64, 200)),
                    new Field(
                            "label", DataTypes.STRING(), (r, b) -> string(r, b, NON_ASCII, 8, 32)),
                    new Field("payload", DataTypes.BYTES(), (r, b) -> bytes(r, 16, 64)),
                    new Field("uuid", DataTypes.UUID(), (r, b) -> bytes(r, 16, 16)),
                    new Field("price", DataTypes.DECIMAL(30, 8), (r, b) -> decimal(r, 30, 8, 12)),
                    new Field("total", DataTypes.DECIMAL(38, 10), (r, b) -> decimal(r, 38, 10, 36)),
                    new Field("eventTime", DataTypes.TIMESTAMP(6), (r, b) -> timestamp(r, true)),
                    new Field(
                            "ingestTime",
                            DataTypes.TIMESTAMP_LTZ(6),
                            (r, b) -> timestamp(r, true)));

    /** Nested fields: arrays of varying size, maps and nested rows. */
    static final Schema NESTED =
            new Schema(
                    new Field("id", DataTypes.BIGINT().notNull(), (r, b) -> r.nextLong()),
                    new Field(
                            "ints",
                            DataTypes.ARRAY(DataTypes.INT().notNull()),
                            (r, b) -> intArray(r, 0, 8)),
                    new Field(
                            "tags",
                            DataTypes.ARRAY(DataTypes.STRING()),
                            (r, b) -> stringArray(r, b, 0, 8)),
                    new Field(
                            "counts",
                            DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.BIGINT()),
                            (r, b) -> stringLongMap(r, b, 0, 8)),
                    new Field(
                            "address",
                            DataTypes.ROW(
                                    FIELD("zip", DataTypes.INT()),
                                    FIELD("street", DataTypes.STRING())),
                            (r, b) -> GenericRowData.of(r.nextInt(), string(r, b, ASCII, 8, 24))));

    /**
     * A row shaped like the records SQL operators copy between chained operators: a key, short and
     * medium strings, numbers, a compact and a non-compact DECIMAL, a timestamp, a small array and
     * a nested row.
     */
    static final Schema MIXED =
            new Schema(
                    new Field("k", DataTypes.INT().notNull(), (r, b) -> r.nextInt(1000)),
                    new Field("s", DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 16, 24)),
                    new Field("code", DataTypes.STRING(), (r, b) -> string(r, b, ASCII, 1, 7)),
                    new Field("b", DataTypes.BIGINT(), (r, b) -> r.nextLong()),
                    new Field("f", DataTypes.DOUBLE(), (r, b) -> r.nextDouble()),
                    new Field("d", DataTypes.DECIMAL(10, 2), (r, b) -> decimal(r, 10, 2, 8)),
                    new Field("dw", DataTypes.DECIMAL(30, 5), (r, b) -> decimal(r, 30, 5, 20)),
                    new Field("ts", DataTypes.TIMESTAMP(3), (r, b) -> timestamp(r, false)),
                    new Field(
                            "arr",
                            DataTypes.ARRAY(DataTypes.INT().notNull()),
                            (r, b) -> intArray(r, 4, 4)),
                    new Field(
                            "nested",
                            DataTypes.ROW(
                                    FIELD("x", DataTypes.INT()), FIELD("y", DataTypes.STRING())),
                            (r, b) -> GenericRowData.of(r.nextInt(), string(r, b, ASCII, 4, 12))));

    /**
     * A key and a VARIANT document. A binary row stores the document as opaque bytes, so its size
     * is what matters: half are small flat objects, a third nested objects with an array, the rest
     * wide objects of about 1 KB.
     */
    static final Schema VARIANT =
            new Schema(
                    new Field("id", DataTypes.BIGINT().notNull(), (r, b) -> r.nextLong()),
                    new Field("doc", DataTypes.VARIANT(), (r, b) -> variant(r)));

    private SqlSerializationBenchmarkData() {}

    /**
     * Generates {@code count} rows of the schema, cycling through {@code kinds} so that the
     * serializer sees every input implementation in the same run.
     */
    static RowData[] rows(Schema schema, int count, StringBacking backing, InputKind... kinds) {
        final SplittableRandom random = new SplittableRandom(SEED);
        final RowDataSerializer serializer = new RowDataSerializer(schema.rowType);
        final RowData[] rows = new RowData[count];
        for (int i = 0; i < count; i++) {
            final GenericRowData generic = schema.nextRow(random, backing);
            rows[i] = as(kinds[i % kinds.length], generic, schema.rowType, serializer);
        }
        return rows;
    }

    static RowData as(
            InputKind kind, GenericRowData row, RowType rowType, RowDataSerializer serializer) {
        switch (kind) {
            case GENERIC:
                return row;
            case BOXED_WRAPPER:
                return boxed(row, rowType);
            case JOINED:
                return joined(row);
            case BINARY:
                return serializer.toBinaryRow(row).copy();
            default:
                throw new IllegalArgumentException("Unknown input kind " + kind);
        }
    }

    private static BoxedWrapperRowData boxed(GenericRowData row, RowType rowType) {
        final BoxedWrapperRowData boxed = new BoxedWrapperRowData(row.getArity());
        boxed.setRowKind(row.getRowKind());
        for (int i = 0; i < row.getArity(); i++) {
            final Object value = row.getField(i);
            if (value == null) {
                boxed.setNullAt(i);
                continue;
            }
            final LogicalType type = rowType.getTypeAt(i);
            switch (type.getTypeRoot()) {
                case BOOLEAN:
                    boxed.setBoolean(i, (Boolean) value);
                    break;
                case TINYINT:
                    boxed.setByte(i, (Byte) value);
                    break;
                case SMALLINT:
                    boxed.setShort(i, (Short) value);
                    break;
                case INTEGER:
                case DATE:
                case TIME_WITHOUT_TIME_ZONE:
                case INTERVAL_YEAR_MONTH:
                    boxed.setInt(i, (Integer) value);
                    break;
                case BIGINT:
                case INTERVAL_DAY_TIME:
                    boxed.setLong(i, (Long) value);
                    break;
                case FLOAT:
                    boxed.setFloat(i, (Float) value);
                    break;
                case DOUBLE:
                    boxed.setDouble(i, (Double) value);
                    break;
                default:
                    boxed.setNonPrimitiveValue(i, value);
            }
        }
        return boxed;
    }

    private static JoinedRowData joined(GenericRowData row) {
        final GenericRowData[] halves = split(row);
        return new JoinedRowData(row.getRowKind(), halves[0], halves[1]);
    }

    private static GenericRowData[] split(GenericRowData row) {
        final int split = row.getArity() / 2;
        final GenericRowData left = new GenericRowData(split);
        final GenericRowData right = new GenericRowData(row.getArity() - split);
        for (int i = 0; i < row.getArity(); i++) {
            if (i < split) {
                left.setField(i, row.getField(i));
            } else {
                right.setField(i - split, row.getField(i));
            }
        }
        return new GenericRowData[] {left, right};
    }

    /**
     * Turns the nested row in the last field of every other row into a {@link
     * org.apache.flink.table.data.binary.NestedRowData}, which is what reading a ROW field from a
     * binary row returns.
     */
    static void useNestedRowData(GenericRowData[] rows, RowType nestedType) {
        final RowDataSerializer nestedSerializer = new RowDataSerializer(nestedType);
        final int pos = rows[0].getArity() - 1;
        for (int i = 0; i < rows.length; i += 2) {
            final RowData nested = rows[i].getRow(pos, nestedType.getFieldCount());
            if (nested == null) {
                continue;
            }
            final BinaryRowData holder = new BinaryRowData(1);
            final BinaryRowWriter writer = new BinaryRowWriter(holder);
            writer.writeRow(0, nested, nestedSerializer);
            writer.complete();
            rows[i].setField(pos, holder.getRow(0, nestedType.getFieldCount()));
        }
    }

    static StringData string(
            SplittableRandom random,
            StringBacking backing,
            char[] alphabet,
            int minLength,
            int maxLength) {
        final int length = minLength + random.nextInt(maxLength - minLength + 1);
        final char[] chars = new char[length];
        for (int i = 0; i < length; i++) {
            chars[i] = alphabet[random.nextInt(alphabet.length)];
        }
        final String value = new String(chars);
        return backing == StringBacking.JAVA_STRING
                ? StringData.fromString(value)
                : BinaryStringData.fromBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    static byte[] bytes(SplittableRandom random, int minLength, int maxLength) {
        final byte[] bytes = new byte[minLength + random.nextInt(maxLength - minLength + 1)];
        random.nextBytes(bytes);
        return bytes;
    }

    /** A DECIMAL value with up to {@code digits} digits, which decides whether it fits a long. */
    static DecimalData decimal(SplittableRandom random, int precision, int scale, int digits) {
        final StringBuilder unscaled = new StringBuilder();
        unscaled.append(1 + random.nextInt(9));
        for (int i = 1; i < digits; i++) {
            unscaled.append(random.nextInt(10));
        }
        final BigDecimal value = new BigDecimal(new BigInteger(unscaled.toString()), scale);
        return DecimalData.fromBigDecimal(
                random.nextBoolean() ? value : value.negate(), precision, scale);
    }

    static Variant variant(SplittableRandom random) {
        final VariantBuilder builder = Variant.newBuilder();
        final double shape = random.nextDouble();
        if (shape < 0.5) {
            return builder.object()
                    .add("id", builder.of(random.nextLong()))
                    .add("name", builder.of(text(random, 4, 12)))
                    .add("score", builder.of(random.nextDouble()))
                    .build();
        }
        if (shape < 0.85) {
            final VariantBuilder.VariantArrayBuilder tags = builder.array();
            final int tagCount = random.nextInt(9);
            for (int i = 0; i < tagCount; i++) {
                tags.add(builder.of(text(random, 4, 12)));
            }
            final Variant user =
                    builder.object()
                            .add("id", builder.of(random.nextLong()))
                            .add("name", builder.of(text(random, 8, 24)))
                            .add("tags", tags.build())
                            .build();
            return builder.object()
                    .add("user", user)
                    .add("ts", builder.of(random.nextLong()))
                    .add("active", builder.of(random.nextBoolean()))
                    .build();
        }
        final VariantBuilder.VariantObjectBuilder wide = builder.object();
        for (int i = 0; i < 32; i++) {
            wide.add(
                    "field" + i,
                    i % 2 == 0 ? builder.of(text(random, 16, 32)) : builder.of(random.nextLong()));
        }
        return wide.build();
    }

    private static String text(SplittableRandom random, int minLength, int maxLength) {
        return string(random, StringBacking.JAVA_STRING, ASCII, minLength, maxLength).toString();
    }

    static TimestampData timestamp(SplittableRandom random, boolean withNanos) {
        final long millis = 1_700_000_000_000L + random.nextInt(1_000_000_000);
        return withNanos
                ? TimestampData.fromEpochMillis(millis, random.nextInt(1_000_000))
                : TimestampData.fromEpochMillis(millis);
    }

    static GenericArrayData intArray(SplittableRandom random, int minSize, int maxSize) {
        final int[] values = new int[minSize + random.nextInt(maxSize - minSize + 1)];
        for (int i = 0; i < values.length; i++) {
            values[i] = random.nextInt();
        }
        return new GenericArrayData(values);
    }

    static GenericArrayData stringArray(
            SplittableRandom random, StringBacking backing, int minSize, int maxSize) {
        final Object[] values = new Object[minSize + random.nextInt(maxSize - minSize + 1)];
        for (int i = 0; i < values.length; i++) {
            values[i] =
                    random.nextDouble() < NULL_RATIO ? null : string(random, backing, ASCII, 4, 16);
        }
        return new GenericArrayData(values);
    }

    static GenericMapData stringLongMap(
            SplittableRandom random, StringBacking backing, int minSize, int maxSize) {
        final int size = minSize + random.nextInt(maxSize - minSize + 1);
        final Map<Object, Object> values = new HashMap<>();
        for (int i = 0; i < size; i++) {
            values.put(
                    string(random, backing, ASCII, 4, 12),
                    random.nextDouble() < NULL_RATIO ? null : random.nextLong());
        }
        return new GenericMapData(values);
    }

    /**
     * Non-binary rows whose top-level string fields are replaced by new, not yet encoded {@link
     * StringData} before each use.
     *
     * <p>A {@link BinaryStringData} created from a Java {@link String} encodes itself to UTF-8 in
     * place the first time a serializer or copy reads it. Sources that produce Java strings, such
     * as the JSON and Avro formats, therefore pay one encoding per record; without fresh values
     * only the warm-up would.
     */
    static final class FreshStringRows {
        final RowData[] rows;
        private final int[] firstSlot;
        private final Object[] holders;
        private final int[] positions;
        private final String[] values;

        private FreshStringRows(
                RowData[] rows,
                int[] firstSlot,
                Object[] holders,
                int[] positions,
                String[] values) {
            this.rows = rows;
            this.firstSlot = firstSlot;
            this.holders = holders;
            this.positions = positions;
            this.values = values;
        }

        /** Replaces the string fields of the given row with new, not yet encoded values. */
        void refresh(int row) {
            for (int slot = firstSlot[row]; slot < firstSlot[row + 1]; slot++) {
                final StringData fresh = StringData.fromString(values[slot]);
                final Object holder = holders[slot];
                if (holder instanceof GenericRowData) {
                    ((GenericRowData) holder).setField(positions[slot], fresh);
                } else {
                    ((BoxedWrapperRowData) holder).setNonPrimitiveValue(positions[slot], fresh);
                }
            }
        }
    }

    static FreshStringRows freshStringRows(Schema schema, int count, InputKind... kinds) {
        final SplittableRandom random = new SplittableRandom(SEED);
        final RowData[] rows = new RowData[count];
        final int[] firstSlot = new int[count + 1];
        final List<Object> holders = new ArrayList<>();
        final List<Integer> positions = new ArrayList<>();
        final List<String> values = new ArrayList<>();
        for (int r = 0; r < count; r++) {
            final GenericRowData generic = schema.nextRow(random, StringBacking.JAVA_STRING);
            final InputKind kind = kinds[r % kinds.length];
            final GenericRowData[] halves = kind == InputKind.JOINED ? split(generic) : null;
            final RowData row;
            switch (kind) {
                case GENERIC:
                    row = generic;
                    break;
                case BOXED_WRAPPER:
                    row = boxed(generic, schema.rowType);
                    break;
                case JOINED:
                    row = new JoinedRowData(generic.getRowKind(), halves[0], halves[1]);
                    break;
                default:
                    throw new IllegalArgumentException(kind + " rows have no Java strings");
            }
            rows[r] = row;
            firstSlot[r] = holders.size();
            for (int i = 0; i < generic.getArity(); i++) {
                if (!(generic.getField(i) instanceof StringData)) {
                    continue;
                }
                values.add(generic.getField(i).toString());
                if (halves == null) {
                    holders.add(row);
                    positions.add(i);
                } else {
                    final int split = halves[0].getArity();
                    holders.add(i < split ? halves[0] : halves[1]);
                    positions.add(i < split ? i : i - split);
                }
            }
        }
        firstSlot[count] = holders.size();
        return new FreshStringRows(
                rows,
                firstSlot,
                holders.toArray(),
                positions.stream().mapToInt(Integer::intValue).toArray(),
                values.toArray(new String[0]));
    }

    static GenericRowData[] genericRows(Schema schema, int count, StringBacking backing) {
        final SplittableRandom random = new SplittableRandom(SEED);
        final List<GenericRowData> rows = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            rows.add(schema.nextRow(random, backing));
        }
        return rows.toArray(new GenericRowData[0]);
    }
}
