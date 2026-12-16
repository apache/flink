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

package org.apache.flink.table.types.inference.strategies;

import org.apache.flink.api.common.typeinfo.BasicArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.logical.BinaryType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LegacyTypeInformationType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.types.logical.utils.LogicalTypeCasts;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.table.utils.DateTimeUtils;

import javax.annotation.Nullable;

import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import static org.apache.flink.table.types.logical.LogicalTypeFamily.APPROXIMATE_NUMERIC;
import static org.apache.flink.table.types.logical.LogicalTypeFamily.EXACT_NUMERIC;
import static org.apache.flink.table.types.logical.LogicalTypeRoot.BINARY;
import static org.apache.flink.table.types.logical.LogicalTypeRoot.CHAR;
import static org.apache.flink.table.types.logical.LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE;
import static org.apache.flink.table.types.logical.utils.LogicalTypeCasts.supportsImplicitCast;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getLength;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision;
import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getScale;

/** Utilities for shared logic in classes of this package. */
final class StrategyUtils {

    /**
     * Finds a data type that is close to the given data type in terms of nullability and conversion
     * class but of the given logical root.
     */
    static Optional<DataType> findDataType(
            CallContext callContext,
            boolean throwOnFailure,
            DataType actualDataType,
            LogicalTypeRoot expectedRoot,
            @Nullable Boolean expectedNullability) {
        final LogicalType actualType = actualDataType.getLogicalType();
        return Optional.ofNullable(findDataTypeOfRoot(actualDataType, expectedRoot))
                // set nullability
                .map(
                        newDataType -> {
                            if (Objects.equals(expectedNullability, Boolean.TRUE)) {
                                return newDataType.nullable();
                            } else if (Objects.equals(expectedNullability, Boolean.FALSE)) {
                                return newDataType.notNull();
                            } else if (actualType.isNullable()) {
                                return newDataType.nullable();
                            }
                            return newDataType.notNull();
                        })
                // preserve bridging class if possible
                .map(
                        newDataType -> {
                            final Class<?> clazz = actualDataType.getConversionClass();
                            final LogicalType newType = newDataType.getLogicalType();
                            if (newType.supportsOutputConversion(clazz)) {
                                return newDataType.bridgedTo(clazz);
                            }
                            return newDataType;
                        })
                // check if type can be implicitly casted
                .filter(
                        newDataType -> {
                            if (supportsImplicitCast(actualType, newDataType.getLogicalType())) {
                                return true;
                            }
                            if (throwOnFailure) {
                                throw callContext.newValidationError(
                                        "Unsupported argument type. Expected type root '%s' but actual type was '%s'.",
                                        expectedRoot, actualType);
                            }
                            return false;
                        });
    }

    static boolean isDecimalComputation(LogicalType type1, LogicalType type2) {
        // both must be exact numeric
        if (!type1.is(LogicalTypeFamily.EXACT_NUMERIC)
                || !type2.is(LogicalTypeFamily.EXACT_NUMERIC)) {
            return false;
        }

        // one decimal must be present
        return type1.is(LogicalTypeRoot.DECIMAL) || type2.is(LogicalTypeRoot.DECIMAL);
    }

    /**
     * Returns a data type for the given data type and expected root.
     *
     * <p>This method is aligned with {@link LogicalTypeCasts#supportsImplicitCast(LogicalType,
     * LogicalType)}.
     *
     * <p>The "fallback" data type for each root represents the default data type for a NULL
     * literal. NULL literals will receive the smallest precision possible for having little impact
     * when finding a common type. The output of this method needs to be checked again if an
     * implicit cast is supported.
     */
    private static @Nullable DataType findDataTypeOfRoot(
            DataType actualDataType, LogicalTypeRoot expectedRoot) {
        final LogicalType actualType = actualDataType.getLogicalType();
        if (actualType.is(expectedRoot)) {
            return actualDataType;
        }
        switch (expectedRoot) {
            case CHAR:
                return DataTypes.CHAR(CharType.DEFAULT_LENGTH);
            case VARCHAR:
                if (actualType.is(CHAR)) {
                    return DataTypes.VARCHAR(getLength(actualType));
                }
                return DataTypes.VARCHAR(VarCharType.DEFAULT_LENGTH);
            case BOOLEAN:
                return DataTypes.BOOLEAN();
            case BINARY:
                return DataTypes.BINARY(BinaryType.DEFAULT_LENGTH);
            case VARBINARY:
                if (actualType.is(BINARY)) {
                    return DataTypes.VARBINARY(getLength(actualType));
                }
                return DataTypes.VARBINARY(VarBinaryType.DEFAULT_LENGTH);
            case DECIMAL:
                if (actualType.is(EXACT_NUMERIC)) {
                    return DataTypes.DECIMAL(getPrecision(actualType), getScale(actualType));
                } else if (actualType.is(APPROXIMATE_NUMERIC)) {
                    final int precision = getPrecision(actualType);
                    // we don't know where the precision occurs (before or after the dot)
                    return DataTypes.DECIMAL(precision * 2, precision);
                }
                return DataTypes.DECIMAL(DecimalType.MIN_PRECISION, DecimalType.MIN_SCALE);
            case TINYINT:
                return DataTypes.TINYINT();
            case SMALLINT:
                return DataTypes.SMALLINT();
            case INTEGER:
                return DataTypes.INT();
            case BIGINT:
                return DataTypes.BIGINT();
            case FLOAT:
                return DataTypes.FLOAT();
            case DOUBLE:
                return DataTypes.DOUBLE();
            case DATE:
                return DataTypes.DATE();
            case TIME_WITHOUT_TIME_ZONE:
                if (actualType.is(TIMESTAMP_WITHOUT_TIME_ZONE)) {
                    return DataTypes.TIME(getPrecision(actualType));
                }
                return DataTypes.TIME();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return DataTypes.TIMESTAMP();
            case TIMESTAMP_WITH_TIME_ZONE:
                return DataTypes.TIMESTAMP_WITH_TIME_ZONE();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE();
            case INTERVAL_YEAR_MONTH:
                return DataTypes.INTERVAL(DataTypes.MONTH());
            case INTERVAL_DAY_TIME:
                return DataTypes.INTERVAL(DataTypes.SECOND());
            case NULL:
                return DataTypes.NULL();
            case DESCRIPTOR:
                return DataTypes.DESCRIPTOR();
            case ARRAY:
            case MULTISET:
            case MAP:
            case ROW:
            case DISTINCT_TYPE:
            case STRUCTURED_TYPE:
            case RAW:
            case SYMBOL:
            case UNRESOLVED:
            default:
                return null;
        }
    }

    static Optional<DataType> extractLegacyArrayElement(DataType arrayType) {
        final LogicalType logicalType = arrayType.getLogicalType();
        if (logicalType instanceof LegacyTypeInformationType) {
            final TypeInformation<?> typeInformation =
                    ((LegacyTypeInformationType<?>) logicalType).getTypeInformation();
            if (typeInformation instanceof BasicArrayTypeInfo) {
                return Optional.of(
                        TypeConversions.fromLegacyInfoToDataType(
                                        ((BasicArrayTypeInfo<?, ?>) typeInformation)
                                                .getComponentInfo())
                                .nullable());
            }
        }
        return Optional.empty();
    }

    /**
     * Validates that the argument at {@code regexArgPos} is a literal that compiles as a Java
     * regex. Non-literal or null-literal regex arguments are deferred to runtime.
     *
     * @return {@link Optional#empty()} when the argument is not a literal, is a {@code NULL}
     *     literal, or compiles cleanly; the result of {@link CallContext#fail} otherwise.
     */
    static Optional<List<DataType>> validateLiteralPattern(
            final CallContext callContext, final int regexArgPos, final boolean throwOnFailure) {
        if (!callContext.isArgumentLiteral(regexArgPos)
                || callContext.isArgumentNull(regexArgPos)) {
            return Optional.empty();
        }
        final Optional<String> pattern = callContext.getArgumentValue(regexArgPos, String.class);
        if (pattern.isEmpty()) {
            return Optional.empty();
        }
        try {
            Pattern.compile(pattern.get());
            return Optional.empty();
        } catch (PatternSyntaxException e) {
            return callContext.fail(
                    throwOnFailure,
                    "Invalid regular expression for %s: %s",
                    callContext.getName(),
                    e.getMessage());
        }
    }

    /**
     * Validates that the argument at {@code patternArgPos} is a valid {@link DateTimeFormatter}
     * pattern, if it is a literal. A pattern that is not a literal is left to runtime.
     *
     * @param typeName the parsed type that the error message names
     * @return {@code false} after calling {@link CallContext#fail} if the literal is {@code NULL}
     *     or not a valid pattern, {@code true} otherwise
     */
    static boolean validateLiteralDateTimePattern(
            final CallContext callContext,
            final int patternArgPos,
            final String typeName,
            final boolean throwOnFailure) {
        if (!callContext.isArgumentLiteral(patternArgPos)) {
            return true;
        }
        final Optional<String> pattern = callContext.getArgumentValue(patternArgPos, String.class);
        if (pattern.isEmpty()) {
            callContext.fail(throwOnFailure, "Pattern can not be a null literal");
            return false;
        }
        try {
            DateTimeFormatter.ofPattern(pattern.get());
            return true;
        } catch (IllegalArgumentException e) {
            callContext.fail(
                    throwOnFailure, "Invalid pattern for parsing %s: %s", typeName, e.getMessage());
            return false;
        }
    }

    /**
     * Infers the precision of a timestamp parsed with the format at {@code formatArgPos}, see
     * {@link DateTimeUtils#precisionFromFormat(String)}.
     *
     * <p>The output type is fixed at planning time, so only a literal format can set it. A format
     * that is not a literal, or a {@code NULL} literal, gives {@code defaultPrecision}.
     */
    static int inferPrecisionFromFormatLiteral(
            final CallContext callContext, final int formatArgPos, final int defaultPrecision) {
        if (!callContext.isArgumentLiteral(formatArgPos)) {
            return defaultPrecision;
        }
        return callContext
                .getArgumentValue(formatArgPos, String.class)
                .map(DateTimeUtils::precisionFromFormat)
                .orElse(defaultPrecision);
    }

    private StrategyUtils() {
        // no instantiation
    }
}
