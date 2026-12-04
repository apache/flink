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

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.UuidType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.types.variant.VariantTypeException;
import org.apache.flink.util.StringUtils;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getScale;
import static org.apache.flink.table.utils.EncodingUtils.escapeIdentifier;

/**
 * The schema of VARIANT values: the type of one value, or the merge of the types of several. Its
 * string form is a Flink type, such as {@code ROW<`a` BIGINT>} for {@code {"a": 1}}, and every type
 * in it is nullable.
 *
 * <p>The type holds the values without loss, except that numbers merge like SQL widens them, so a
 * {@code BIGINT} and a {@code DOUBLE} merge to {@code DOUBLE}. Objects merge their fields by name.
 * A variant null merges into any schema without changing it. Two schemas without a common type
 * merge to {@code VARIANT}.
 *
 * <p>An object shows a {@code ROW} with its fields ordered by name, unless it has a blank key. A
 * {@code ROW} field can't have a blank name, so such an object shows a {@code MAP} of the merge of
 * its values, and merges with a {@code ROW} to a {@code MAP} as well.
 */
@Internal
public abstract class VariantSchema {

    /** The schema of a variant null, which merges into any schema without changing it. */
    private static final VariantSchema NULL = new Untyped();

    /** The schema of values without a common type. */
    private static final VariantSchema ANY = new Untyped();

    private static final Leaf BOOLEAN = new Leaf(new BooleanType());
    private static final Leaf BIGINT = new Leaf(new BigIntType());
    private static final Leaf FLOAT = new Leaf(new FloatType());
    private static final Leaf DOUBLE = new Leaf(new DoubleType());
    private static final Leaf STRING = new Leaf(VarCharType.STRING_TYPE);
    private static final Leaf DATE = new Leaf(new DateType());
    private static final Leaf TIME = new Leaf(new TimeType(6));
    private static final Leaf TIMESTAMP = new Leaf(new TimestampType(6));
    private static final Leaf TIMESTAMP_NS = new Leaf(new TimestampType(9));
    private static final Leaf TIMESTAMP_LTZ = new Leaf(new LocalZonedTimestampType(6));
    private static final Leaf TIMESTAMP_LTZ_NS = new Leaf(new LocalZonedTimestampType(9));
    private static final Leaf BYTES = new Leaf(VarBinaryType.BYTES_TYPE);
    private static final Leaf UUID = new Leaf(new UuidType());

    /** Every {@code DECIMAL(p, s)}, so that equal leaves are the same instance. */
    private static final Leaf[][] DECIMALS = new Leaf[DecimalType.MAX_PRECISION + 1][];

    static {
        for (int precision = DecimalType.MIN_PRECISION;
                precision <= DecimalType.MAX_PRECISION;
                precision++) {
            DECIMALS[precision] = new Leaf[precision + 1];
            for (int scale = 0; scale <= precision; scale++) {
                DECIMALS[precision][scale] = new Leaf(new DecimalType(precision, scale));
            }
        }
    }

    private VariantSchema() {}

    /**
     * Returns the schema of a value.
     *
     * @throws VariantTypeException if the value is malformed or holds a type that this version
     *     doesn't know
     */
    public static VariantSchema of(final Variant variant) {
        switch (variant.getType()) {
            case OBJECT:
                return ofObject(variant);
            case ARRAY:
                return ofArray(variant);
            case NULL:
                return NULL;
            case BOOLEAN:
                return BOOLEAN;
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
                return BIGINT;
            case FLOAT:
                return FLOAT;
            case DOUBLE:
                return DOUBLE;
            case DECIMAL:
                return decimal(variant.getDecimal());
            case STRING:
                return STRING;
            case DATE:
                return DATE;
            case TIME:
                return TIME;
            case TIMESTAMP:
                return TIMESTAMP;
            case TIMESTAMP_NS:
                return TIMESTAMP_NS;
            case TIMESTAMP_LTZ:
                return TIMESTAMP_LTZ;
            case TIMESTAMP_LTZ_NS:
                return TIMESTAMP_LTZ_NS;
            case BYTES:
                return BYTES;
            case UUID:
                return UUID;
            default:
                throw new IllegalStateException("Unsupported variant type: " + variant.getType());
        }
    }

    /**
     * Returns the schema of the values of both schemas. The result can reuse and change either
     * schema, so the caller uses neither of them afterwards.
     */
    public final VariantSchema merge(final VariantSchema other) {
        if (this == NULL) {
            return other;
        }
        if (other == NULL) {
            return this;
        }
        return mergeTyped(other);
    }

    /** Merges two schemas of which neither is a variant null. */
    abstract VariantSchema mergeTyped(VariantSchema other);

    abstract void appendTo(StringBuilder builder);

    /** Returns the schema as a Flink type, such as {@code ROW<`a` BIGINT>}. */
    @Override
    public final String toString() {
        final StringBuilder builder = new StringBuilder();
        appendTo(builder);
        return builder.toString();
    }

    private static VariantSchema ofArray(final Variant array) {
        VariantSchema element = NULL;
        for (int i = 0, size = array.getArraySize(); i < size; i++) {
            element = element.merge(of(array.getElement(i)));
        }
        return new ArraySchema(element);
    }

    private static VariantSchema ofObject(final Variant object) {
        final List<String> names = object.getFieldNames();
        if (hasBlankName(names)) {
            VariantSchema value = NULL;
            for (final String name : names) {
                value = value.merge(of(object.getField(name)));
            }
            return new MapSchema(value);
        }
        final TreeMap<String, VariantSchema> fields = new TreeMap<>();
        for (final String name : names) {
            fields.merge(name, of(object.getField(name)), VariantSchema::merge);
        }
        return new RowSchema(fields);
    }

    private static boolean hasBlankName(final List<String> names) {
        for (final String name : names) {
            if (StringUtils.isNullOrWhitespaceOnly(name)) {
                return true;
            }
        }
        return false;
    }

    /** Returns the schema of a decimal without its trailing zeros, so 1.50 shows DECIMAL(2, 1). */
    private static Leaf decimal(final BigDecimal value) {
        // a negative scale, as for 1E+2, counts as digits before the point
        final int scale = Math.max(value.scale(), 0);
        final int precision = Math.max(value.precision() - Math.min(value.scale(), 0), scale);
        return DECIMALS[precision][scale];
    }

    private static VariantSchema mergeLeaves(final Leaf left, final Leaf right) {
        if (left == right) {
            return left;
        }
        if (isNumber(left.type) && isNumber(right.type)) {
            return mergeNumbers(left.type, right.type);
        }
        if (isTimestamp(left.type) && isTimestamp(right.type)) {
            final boolean local =
                    left.type.is(LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
                            || right.type.is(LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            final boolean nanos = getPrecision(left.type) == 9 || getPrecision(right.type) == 9;
            if (local) {
                return nanos ? TIMESTAMP_LTZ_NS : TIMESTAMP_LTZ;
            }
            return nanos ? TIMESTAMP_NS : TIMESTAMP;
        }
        return ANY;
    }

    /** Merges two different number types, which may round, as SQL does when it widens. */
    private static Leaf mergeNumbers(final LogicalType left, final LogicalType right) {
        if (left.is(LogicalTypeRoot.DOUBLE) || right.is(LogicalTypeRoot.DOUBLE)) {
            return DOUBLE;
        }
        if (left.is(LogicalTypeRoot.FLOAT) || right.is(LogicalTypeRoot.FLOAT)) {
            final boolean decimal =
                    left.is(LogicalTypeRoot.DECIMAL) || right.is(LogicalTypeRoot.DECIMAL);
            return decimal ? DOUBLE : FLOAT;
        }
        // A BIGINT counts as DECIMAL(19, 0), the digits it holds.
        final int scale = Math.max(getScale(left), getScale(right));
        final int integerDigits =
                Math.max(
                        getPrecision(left) - getScale(left), getPrecision(right) - getScale(right));
        if (integerDigits + scale > DecimalType.MAX_PRECISION) {
            return DOUBLE;
        }
        return DECIMALS[integerDigits + scale][scale];
    }

    private static boolean isNumber(final LogicalType type) {
        return type.is(LogicalTypeRoot.BIGINT)
                || type.is(LogicalTypeRoot.FLOAT)
                || type.is(LogicalTypeRoot.DOUBLE)
                || type.is(LogicalTypeRoot.DECIMAL);
    }

    private static boolean isTimestamp(final LogicalType type) {
        return type.is(LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE)
                || type.is(LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    }

    // --------------------------------------------------------------------------------------------

    /** A variant null or values without a common type, both shown as {@code VARIANT}. */
    private static final class Untyped extends VariantSchema {

        @Override
        VariantSchema mergeTyped(final VariantSchema other) {
            return ANY;
        }

        @Override
        void appendTo(final StringBuilder builder) {
            builder.append("VARIANT");
        }
    }

    /** A scalar type. There is one instance per type, so equal leaves are the same instance. */
    private static final class Leaf extends VariantSchema {

        private final LogicalType type;
        private final String typeString;

        private Leaf(final LogicalType type) {
            this.type = type;
            this.typeString = type.asSummaryString();
        }

        @Override
        VariantSchema mergeTyped(final VariantSchema other) {
            return other instanceof Leaf ? mergeLeaves(this, (Leaf) other) : ANY;
        }

        @Override
        void appendTo(final StringBuilder builder) {
            builder.append(typeString);
        }
    }

    private static final class ArraySchema extends VariantSchema {

        private VariantSchema element;

        private ArraySchema(final VariantSchema element) {
            this.element = element;
        }

        @Override
        VariantSchema mergeTyped(final VariantSchema other) {
            if (!(other instanceof ArraySchema)) {
                return ANY;
            }
            element = element.merge(((ArraySchema) other).element);
            return this;
        }

        @Override
        void appendTo(final StringBuilder builder) {
            builder.append("ARRAY<");
            element.appendTo(builder);
            builder.append('>');
        }
    }

    private static final class RowSchema extends VariantSchema {

        private final TreeMap<String, VariantSchema> fields;

        private RowSchema(final TreeMap<String, VariantSchema> fields) {
            this.fields = fields;
        }

        @Override
        VariantSchema mergeTyped(final VariantSchema other) {
            if (other instanceof MapSchema) {
                return other.mergeTyped(this);
            }
            if (!(other instanceof RowSchema)) {
                return ANY;
            }
            for (final Map.Entry<String, VariantSchema> field :
                    ((RowSchema) other).fields.entrySet()) {
                fields.merge(field.getKey(), field.getValue(), VariantSchema::merge);
            }
            return this;
        }

        @Override
        void appendTo(final StringBuilder builder) {
            builder.append("ROW<");
            boolean first = true;
            for (final Map.Entry<String, VariantSchema> field : fields.entrySet()) {
                if (!first) {
                    builder.append(", ");
                }
                first = false;
                builder.append(escapeIdentifier(field.getKey())).append(' ');
                field.getValue().appendTo(builder);
            }
            builder.append('>');
        }
    }

    private static final class MapSchema extends VariantSchema {

        private VariantSchema value;

        private MapSchema(final VariantSchema value) {
            this.value = value;
        }

        @Override
        VariantSchema mergeTyped(final VariantSchema other) {
            if (other instanceof MapSchema) {
                value = value.merge(((MapSchema) other).value);
                return this;
            }
            if (!(other instanceof RowSchema)) {
                return ANY;
            }
            for (final VariantSchema field : ((RowSchema) other).fields.values()) {
                value = value.merge(field);
            }
            return this;
        }

        @Override
        void appendTo(final StringBuilder builder) {
            builder.append("MAP<STRING, ");
            value.appendTo(builder);
            builder.append('>');
        }
    }
}
