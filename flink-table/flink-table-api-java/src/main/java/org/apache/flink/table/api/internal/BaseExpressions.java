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

package org.apache.flink.table.api.internal;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.typeinfo.SqlTimeTypeInfo;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Expressions;
import org.apache.flink.table.api.JsonExistsOnError;
import org.apache.flink.table.api.JsonQueryOnEmptyOrError;
import org.apache.flink.table.api.JsonQueryWrapper;
import org.apache.flink.table.api.JsonType;
import org.apache.flink.table.api.JsonValueOnEmptyOrError;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.expressions.ApiExpressionUtils;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.expressions.TimeIntervalUnit;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.UnresolvedDataType;

import java.util.Arrays;
import java.util.stream.Stream;

import static org.apache.flink.table.expressions.ApiExpressionUtils.MILLIS_PER_DAY;
import static org.apache.flink.table.expressions.ApiExpressionUtils.MILLIS_PER_HOUR;
import static org.apache.flink.table.expressions.ApiExpressionUtils.MILLIS_PER_MINUTE;
import static org.apache.flink.table.expressions.ApiExpressionUtils.MILLIS_PER_SECOND;
import static org.apache.flink.table.expressions.ApiExpressionUtils.objectToExpression;
import static org.apache.flink.table.expressions.ApiExpressionUtils.tableRef;
import static org.apache.flink.table.expressions.ApiExpressionUtils.toMilliInterval;
import static org.apache.flink.table.expressions.ApiExpressionUtils.toMonthInterval;
import static org.apache.flink.table.expressions.ApiExpressionUtils.typeLiteral;
import static org.apache.flink.table.expressions.ApiExpressionUtils.unresolvedCall;
import static org.apache.flink.table.expressions.ApiExpressionUtils.unresolvedType;
import static org.apache.flink.table.expressions.ApiExpressionUtils.valueLiteral;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ABS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ACOS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.AND;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_APPEND;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_CONCAT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_CONTAINS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_DISTINCT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_ELEMENT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_EXCEPT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_INTERSECT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_MAX;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_MIN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_POSITION;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_PREPEND;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_REMOVE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_REVERSE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_SLICE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ARRAY_UNION;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ASCII;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ASIN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.AT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ATAN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.AVG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BETWEEN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BIN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_AND;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_ANDNOT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_AND_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_AND_CARDINALITY_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_BUILD;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_BUILD_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_BUILD_CARDINALITY_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_CARDINALITY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_FROM_BYTES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_OR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_OR_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_OR_CARDINALITY_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_TO_ARRAY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_TO_BYTES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_TO_STRING;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_XOR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_XOR_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BITMAP_XOR_CARDINALITY_AGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.BTRIM;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CARDINALITY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CAST;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CEIL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CHAR_LENGTH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CHR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.COLLECT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.CONCAT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.COS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.COSH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.COT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.COUNT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.DECODE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.DEGREES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.DISTINCT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.DIVIDE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ELT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ENCODE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ENDS_WITH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.EQUALS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.EXP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.EXTRACT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.FIRST_VALUE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.FLATTEN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.FLOOR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.FROM_BASE64;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.GET;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.GREATER_THAN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.HEX;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IF;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IF_NULL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.INET_ATON;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.INET_NTOA;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.INIT_CAP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.INSTR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_FALSE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_JSON;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_NAN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_NOT_FALSE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_NOT_NULL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_NOT_TRUE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_NULL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_TRUE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_VALID_UTF8;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.IS_VALID_VARIANT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_EXISTS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_LENGTH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_QUERY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_QUOTE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_TYPE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_UNQUOTE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.JSON_VALUE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LAST_VALUE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LEFT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LESS_THAN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LIKE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LISTAGG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LOCATE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LOG;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LOG10;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LOG2;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LOWER;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LPAD;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.LTRIM;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAKE_VALID_UTF8;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_CONTAINS_KEY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_ENTRIES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_FROM_ENTRIES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_KEYS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_UNION;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_VALUES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAX;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MD5;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MIN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MINUS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.MOD;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.NOT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.NOT_BETWEEN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.NOT_EQUALS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.OBJECT_UPDATE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.OR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ORDER_ASC;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ORDER_DESC;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.OVER;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.OVERLAY;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PARSE_JSON;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PARSE_URL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PARSE_XML;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PERCENTILE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PLUS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.POSITION;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.POWER;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PRINTF;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.PROCTIME;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.RADIANS;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_COUNT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_EXTRACT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_EXTRACT_ALL;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_INSTR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_REPLACE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_SPLIT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REGEXP_SUBSTR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REPEAT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REPLACE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.REVERSE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.RIGHT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ROUND;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.ROWTIME;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.RPAD;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.RTRIM;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA1;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA2;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA224;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA256;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA384;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SHA512;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SIGN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SIMILAR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SIN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SINH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SPLIT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SPLIT_INDEX;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SQRT;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.STARTS_WITH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.STDDEV_POP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.STDDEV_SAMP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.STR_TO_MAP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SUBSTR;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SUBSTRING;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SUM;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.SUM0;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TAN;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TANH;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TIMES;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TO_BASE64;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRANSLATE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRIM;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRUNCATE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRY_CAST;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRY_PARSE_JSON;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRY_PARSE_XML;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.TRY_VARIANT_GET;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.UNHEX;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.UPPER;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.URL_DECODE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.URL_ENCODE;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.VARIANT_GET;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.VAR_POP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.VAR_SAMP;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.WINDOW_END;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.WINDOW_START;
import static org.apache.flink.table.functions.BuiltInFunctionDefinitions.XML_STRING;
import static org.apache.flink.table.types.utils.TypeConversions.fromLegacyInfoToDataType;

/**
 * These are Java and Scala common operations that can be used to construct an {@link Expression}
 * AST for expression operations.
 *
 * @param <InType> The accepted type of input expressions, it is {@code Expression} for Scala and
 *     {@code Object} for Java. Generally the expression DSL works on expressions, the reason why
 *     Java accepts Object is to remove cumbersome call to {@code lit()} for literals. Scala
 *     alleviates this problem via implicit conversions.
 * @param <OutType> The produced type of the DSL. It is {@code ApiExpression} for Java and {@code
 *     Expression} for Scala. In Scala the infix operations are included via implicit conversions.
 *     In Java we introduced a wrapper that enables the operations without pulling them through the
 *     whole stack.
 */
@PublicEvolving
public abstract class BaseExpressions<InType, OutType> {
    protected abstract Expression toExpr();

    protected abstract OutType toApiSpecificExpression(Expression expression);

    /**
     * Specifies a name for an expression i.e. a field.
     *
     * @param name name for one field
     * @param extraNames additional names if the expression expands to multiple fields
     */
    public OutType as(String name, String... extraNames) {
        return toApiSpecificExpression(
                ApiExpressionUtils.unresolvedCall(
                        BuiltInFunctionDefinitions.AS,
                        Stream.concat(
                                        Stream.of(toExpr(), ApiExpressionUtils.valueLiteral(name)),
                                        Stream.of(extraNames).map(ApiExpressionUtils::valueLiteral))
                                .toArray(Expression[]::new)));
    }

    /**
     * Converts this expression into a named argument.
     *
     * <p>If the function declares a static signature (usually indicated by the "=>" assignment
     * operator), the framework is able to reorder named arguments and consider optional arguments
     * accordingly, before passing them into the function call.
     *
     * <p>Note: Not every function supports named arguments. Named arguments are not available for
     * signatures that are overloaded, use varargs, or any other kind of input type strategy.
     *
     * <p>Example:
     *
     * <pre>{@code
     * table.select(
     *   Expressions.call(
     *     "MyFunction",
     *     $("my_column").asArgument("input"),
     *     lit(42).asArgument("threshold")
     *   )
     * )
     * }</pre>
     */
    public OutType asArgument(String name) {
        return toApiSpecificExpression(
                ApiExpressionUtils.unresolvedCall(
                        BuiltInFunctionDefinitions.ASSIGNMENT,
                        ApiExpressionUtils.valueLiteral(name),
                        toExpr()));
    }

    /**
     * Returns an ARRAY that contains the elements from array1 that are not in array2. If no
     * elements remain after excluding the elements in array2 from array1, the function returns an
     * empty ARRAY.
     *
     * <p>If one or both arguments are NULL, the function returns NULL. The order of the elements
     * from array1 is kept.
     */
    public OutType arrayExcept(InType array) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_EXCEPT, toExpr(), objectToExpression(array)));
    }

    /**
     * Returns an ARRAY that contains the elements from array1 that are also in array2, without
     * duplicates. If no elements that are both in array1 and array2, the function returns an empty
     * ARRAY.
     *
     * <p>If one or both arguments are NULL, the function returns NULL. The order of the elements
     * from array1 is kept.
     */
    public OutType arrayIntersect(InType array) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_INTERSECT, toExpr(), objectToExpression(array)));
    }

    /**
     * Boolean AND in three-valued logic. This is an infix notation. See also {@link
     * Expressions#and(Object, Object, Object...)} for prefix notation with multiple arguments.
     *
     * @see Expressions#and(Object, Object, Object...)
     */
    public OutType and(InType other) {
        return toApiSpecificExpression(unresolvedCall(AND, toExpr(), objectToExpression(other)));
    }

    /**
     * Boolean OR in three-valued logic. This is an infix notation. See also {@link
     * Expressions#or(Object, Object, Object...)} for prefix notation with multiple arguments.
     *
     * @see Expressions#or(Object, Object, Object...)
     */
    public OutType or(InType other) {
        return toApiSpecificExpression(unresolvedCall(OR, toExpr(), objectToExpression(other)));
    }

    /**
     * Inverts a given boolean expression.
     *
     * <p>This method supports a three-valued logic by preserving {@code NULL}. This means if the
     * input expression is {@code NULL}, the result will also be {@code NULL}.
     *
     * <p>The resulting type is nullable if and only if the input type is nullable.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit(true).not() // false
     * lit(false).not() // true
     * lit(null, DataTypes.BOOLEAN()).not() // null
     * }</pre>
     */
    public OutType not() {
        return toApiSpecificExpression(unresolvedCall(NOT, toExpr()));
    }

    /** Greater than. */
    public OutType isGreater(InType other) {
        return toApiSpecificExpression(
                unresolvedCall(GREATER_THAN, toExpr(), objectToExpression(other)));
    }

    /** Greater than or equal. */
    public OutType isGreaterOrEqual(InType other) {
        return toApiSpecificExpression(
                unresolvedCall(GREATER_THAN_OR_EQUAL, toExpr(), objectToExpression(other)));
    }

    /** Less than. */
    public OutType isLess(InType other) {
        return toApiSpecificExpression(
                unresolvedCall(LESS_THAN, toExpr(), objectToExpression(other)));
    }

    /** Less than or equal. */
    public OutType isLessOrEqual(InType other) {
        return toApiSpecificExpression(
                unresolvedCall(LESS_THAN_OR_EQUAL, toExpr(), objectToExpression(other)));
    }

    /** Equals. */
    public OutType isEqual(InType other) {
        return toApiSpecificExpression(unresolvedCall(EQUALS, toExpr(), objectToExpression(other)));
    }

    /** Not equal. */
    public OutType isNotEqual(InType other) {
        return toApiSpecificExpression(
                unresolvedCall(NOT_EQUALS, toExpr(), objectToExpression(other)));
    }

    /** Returns left plus right. */
    public OutType plus(InType other) {
        return toApiSpecificExpression(unresolvedCall(PLUS, toExpr(), objectToExpression(other)));
    }

    /** Returns left minus right. */
    public OutType minus(InType other) {
        return toApiSpecificExpression(unresolvedCall(MINUS, toExpr(), objectToExpression(other)));
    }

    /** Returns left divided by right. */
    public OutType dividedBy(InType other) {
        return toApiSpecificExpression(unresolvedCall(DIVIDE, toExpr(), objectToExpression(other)));
    }

    /** Returns left multiplied by right. */
    public OutType times(InType other) {
        return toApiSpecificExpression(unresolvedCall(TIMES, toExpr(), objectToExpression(other)));
    }

    /** Concatenates two strings. */
    public OutType concat(InType other) {
        return toApiSpecificExpression(unresolvedCall(CONCAT, toExpr(), objectToExpression(other)));
    }

    /**
     * Returns true if the given expression is between lowerBound and upperBound (both inclusive).
     * False otherwise. The parameters must be numeric types or identical comparable types.
     *
     * @param lowerBound numeric or comparable expression
     * @param upperBound numeric or comparable expression
     */
    public OutType between(InType lowerBound, InType upperBound) {
        return toApiSpecificExpression(
                unresolvedCall(
                        BETWEEN,
                        toExpr(),
                        objectToExpression(lowerBound),
                        objectToExpression(upperBound)));
    }

    /**
     * Returns true if the given expression is not between lowerBound and upperBound (both
     * inclusive). False otherwise. The parameters must be numeric types or identical comparable
     * types.
     *
     * @param lowerBound numeric or comparable expression
     * @param upperBound numeric or comparable expression
     */
    public OutType notBetween(InType lowerBound, InType upperBound) {
        return toApiSpecificExpression(
                unresolvedCall(
                        NOT_BETWEEN,
                        toExpr(),
                        objectToExpression(lowerBound),
                        objectToExpression(upperBound)));
    }

    /**
     * Ternary conditional operator that decides which of two other expressions should be evaluated
     * based on a evaluated boolean condition.
     *
     * <p>e.g. lit(42).isGreater(5).then("A", "B") leads to "A"
     *
     * @param ifTrue expression to be evaluated if condition holds
     * @param ifFalse expression to be evaluated if condition does not hold
     */
    public OutType then(InType ifTrue, InType ifFalse) {
        return toApiSpecificExpression(
                unresolvedCall(
                        IF, toExpr(), objectToExpression(ifTrue), objectToExpression(ifFalse)));
    }

    /**
     * Returns {@code nullReplacement} if the given expression is NULL; otherwise the expression is
     * returned.
     *
     * <p>This function returns a data type that is very specific in terms of nullability. The
     * returned type is the common type of both arguments but only nullable if the {@code
     * nullReplacement} is nullable.
     *
     * <p>The function allows to pass nullable columns into a function or table that is declared
     * with a NOT NULL constraint.
     *
     * <p>E.g., <code>$('nullable_column').ifNull(5)</code> returns never NULL.
     */
    public OutType ifNull(InType nullReplacement) {
        return toApiSpecificExpression(
                unresolvedCall(IF_NULL, toExpr(), objectToExpression(nullReplacement)));
    }

    /** Returns true if the given expression is null. */
    public OutType isNull() {
        return toApiSpecificExpression(unresolvedCall(IS_NULL, toExpr()));
    }

    /** Returns true if the given expression is not null. */
    public OutType isNotNull() {
        return toApiSpecificExpression(unresolvedCall(IS_NOT_NULL, toExpr()));
    }

    /** Returns true if given boolean expression is true. False otherwise (for null and false). */
    public OutType isTrue() {
        return toApiSpecificExpression(unresolvedCall(IS_TRUE, toExpr()));
    }

    /** Returns true if given boolean expression is false. False otherwise (for null and true). */
    public OutType isFalse() {
        return toApiSpecificExpression(unresolvedCall(IS_FALSE, toExpr()));
    }

    /**
     * Returns true if given boolean expression is not true (for null and false). False otherwise.
     */
    public OutType isNotTrue() {
        return toApiSpecificExpression(unresolvedCall(IS_NOT_TRUE, toExpr()));
    }

    /**
     * Returns true if given boolean expression is not false (for null and true). False otherwise.
     */
    public OutType isNotFalse() {
        return toApiSpecificExpression(unresolvedCall(IS_NOT_FALSE, toExpr()));
    }

    /** Returns true if the given numeric expression is NaN (Not-a-Number). Null if null. */
    public OutType isNan() {
        return toApiSpecificExpression(unresolvedCall(IS_NAN, toExpr()));
    }

    /**
     * Similar to a SQL distinct aggregation clause such as COUNT(DISTINCT a), declares that an
     * aggregation function is only applied on distinct input values.
     *
     * <p>For example:
     *
     * <pre>{@code
     * orders
     *  .groupBy($("a"))
     *  .select($("a"), $("b").sum().distinct().as("d"))
     * }</pre>
     */
    public OutType distinct() {
        return toApiSpecificExpression(unresolvedCall(DISTINCT, toExpr()));
    }

    /**
     * Returns the sum of the numeric field across all input values. If all values are null, null is
     * returned.
     */
    public OutType sum() {
        return toApiSpecificExpression(unresolvedCall(SUM, toExpr()));
    }

    /**
     * Returns the sum of the numeric field across all input values. If all values are null, 0 is
     * returned.
     */
    public OutType sum0() {
        return toApiSpecificExpression(unresolvedCall(SUM0, toExpr()));
    }

    /** Returns the minimum value of field across all input values. */
    public OutType min() {
        return toApiSpecificExpression(unresolvedCall(MIN, toExpr()));
    }

    /** Returns the maximum value of field across all input values. */
    public OutType max() {
        return toApiSpecificExpression(unresolvedCall(MAX, toExpr()));
    }

    /** Returns the number of input rows for which the field is not null. */
    public OutType count() {
        return toApiSpecificExpression(unresolvedCall(COUNT, toExpr()));
    }

    /** Returns the average (arithmetic mean) of the numeric field across all input values. */
    public OutType avg() {
        return toApiSpecificExpression(unresolvedCall(AVG, toExpr()));
    }

    /** Returns the first value of field across all input values. */
    public OutType firstValue() {
        return toApiSpecificExpression(unresolvedCall(FIRST_VALUE, toExpr()));
    }

    /** Returns the last value of field across all input values. */
    public OutType lastValue() {
        return toApiSpecificExpression(unresolvedCall(LAST_VALUE, toExpr()));
    }

    /**
     * Concatenates the values of string expressions and places separator(,) values between them.
     * The separator is not added at the end of string.
     */
    public OutType listAgg() {
        return toApiSpecificExpression(unresolvedCall(LISTAGG, toExpr(), valueLiteral(",")));
    }

    /**
     * Concatenates the values of string expressions and places separator values between them. The
     * separator is not added at the end of string. The default value of separator is ‘,’.
     *
     * @param separator string containing the character
     */
    public OutType listAgg(String separator) {
        return toApiSpecificExpression(unresolvedCall(LISTAGG, toExpr(), valueLiteral(separator)));
    }

    /** Returns the population standard deviation of an expression (the square root of varPop()). */
    public OutType stddevPop() {
        return toApiSpecificExpression(unresolvedCall(STDDEV_POP, toExpr()));
    }

    /** Returns the sample standard deviation of an expression (the square root of varSamp()). */
    public OutType stddevSamp() {
        return toApiSpecificExpression(unresolvedCall(STDDEV_SAMP, toExpr()));
    }

    /** Returns the population standard variance of an expression. */
    public OutType varPop() {
        return toApiSpecificExpression(unresolvedCall(VAR_POP, toExpr()));
    }

    /** Returns the sample variance of a given expression. */
    public OutType varSamp() {
        return toApiSpecificExpression(unresolvedCall(VAR_SAMP, toExpr()));
    }

    /** Returns multiset aggregate of a given expression. */
    public OutType collect() {
        return toApiSpecificExpression(unresolvedCall(COLLECT, toExpr()));
    }

    /** Returns array aggregate of a given expression. */
    public OutType arrayAgg() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_AGG, toExpr()));
    }

    /**
     * Returns a new value being cast to {@code toType}.
     *
     * <p>A cast error throws an exception and fails the job. When performing a cast operation that
     * may fail, like {@link DataTypes#STRING()} to {@link DataTypes#INT()}, one should rather use
     * {@link #tryCast(DataType)}, to handle errors.
     *
     * <p>E.g. {@code lit("42").cast(DataTypes.INT())} returns {@code 42}; {@code
     * lit(null).cast(DataTypes.STRING())} returns {@code null} of type {@link DataTypes#STRING()};
     * {@code lit("non-number").cast(DataTypes.INT())} throws an exception and fails the job.
     */
    public OutType cast(DataType toType) {
        return toApiSpecificExpression(unresolvedCall(CAST, toExpr(), typeLiteral(toType)));
    }

    /**
     * Returns a new value being cast to {@code toType}.
     *
     * <p>This method takes {@link UnresolvedDataType} that, for example, originates from {@link
     * DataTypes#of(Class)} or {@link DataTypes#of(String)}. The data type will be resolved to a
     * fully qualified {@link DataType}.
     *
     * @see #cast(DataType)
     */
    public OutType cast(UnresolvedDataType toType) {
        return toApiSpecificExpression(unresolvedCall(CAST, toExpr(), unresolvedType(toType)));
    }

    /**
     * Like {@link #cast(DataType)}, but in case of error, returns {@code null} rather than failing
     * the job.
     *
     * <p>E.g. {@code lit("42").tryCast(DataTypes.INT())} returns {@code 42}; {@code
     * lit(null).tryCast(DataTypes.STRING())} returns {@code null} of type {@link
     * DataTypes#STRING()}; {@code lit("non-number").tryCast(DataTypes.INT())} returns {@code null}
     * of type {@link DataTypes#INT()}; {@code coalesce(lit("non-number").tryCast(DataTypes.INT()),
     * 0)} returns {@code 0} of type {@link DataTypes#INT()}.
     */
    public OutType tryCast(DataType toType) {
        return toApiSpecificExpression(unresolvedCall(TRY_CAST, toExpr(), typeLiteral(toType)));
    }

    /**
     * Like {@link #cast(DataType)}, but in case of error, returns {@code null} rather than failing
     * the job.
     *
     * <p>This method takes {@link UnresolvedDataType} that, for example, originates from {@link
     * DataTypes#of(Class)} or {@link DataTypes#of(String)}. The data type will be resolved to a
     * fully qualified {@link DataType}.
     *
     * @see #tryCast(DataType)
     */
    public OutType tryCast(UnresolvedDataType toType) {
        return toApiSpecificExpression(unresolvedCall(TRY_CAST, toExpr(), unresolvedType(toType)));
    }

    /** Specifies ascending order of an expression i.e. a field for orderBy unresolvedCall. */
    public OutType asc() {
        return toApiSpecificExpression(unresolvedCall(ORDER_ASC, toExpr()));
    }

    /** Specifies descending order of an expression i.e. a field for orderBy unresolvedCall. */
    public OutType desc() {
        return toApiSpecificExpression(unresolvedCall(ORDER_DESC, toExpr()));
    }

    /**
     * Returns true if an expression exists in a given list of expressions. This is a shorthand for
     * multiple OR conditions.
     *
     * <p>If the testing set contains null, the result will be null if the element can not be found
     * and true if it can be found. If the element is null, the result is always null.
     *
     * <p>e.g. lit("42").in(1, 2, 3) leads to false.
     */
    @SafeVarargs
    public final OutType in(InType... elements) {
        Expression[] args =
                Stream.concat(
                                Stream.of(toExpr()),
                                Arrays.stream(elements).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(unresolvedCall(IN, args));
    }

    /**
     * Returns true if an expression exists in a given table sub-query. The sub-query table must
     * consist of one column. This column must have the same data type as the expression.
     *
     * <p>Note: This operation is not supported in a streaming environment yet.
     */
    public OutType in(Table table) {
        return toApiSpecificExpression(
                unresolvedCall(IN, toExpr(), tableRef(table.toString(), table)));
    }

    /** Returns the start time (inclusive) of a window when applied on a window reference. */
    public OutType start() {
        return toApiSpecificExpression(unresolvedCall(WINDOW_START, toExpr()));
    }

    /**
     * Returns the end time (exclusive) of a window when applied on a window reference.
     *
     * <p>e.g. if a window ends at 10:59:59.999 this property will return 11:00:00.000.
     */
    public OutType end() {
        return toApiSpecificExpression(unresolvedCall(WINDOW_END, toExpr()));
    }

    /** Calculates the remainder of division the given number by another one. */
    public OutType mod(InType other) {
        return toApiSpecificExpression(unresolvedCall(MOD, toExpr(), objectToExpression(other)));
    }

    /** Calculates the Euler's number raised to the given power. */
    public OutType exp() {
        return toApiSpecificExpression(unresolvedCall(EXP, toExpr()));
    }

    /** Calculates the base 10 logarithm of the given value. */
    public OutType log10() {
        return toApiSpecificExpression(unresolvedCall(LOG10, toExpr()));
    }

    /** Calculates the base 2 logarithm of the given value. */
    public OutType log2() {
        return toApiSpecificExpression(unresolvedCall(LOG2, toExpr()));
    }

    /** Calculates the natural logarithm of the given value. */
    public OutType ln() {
        return toApiSpecificExpression(unresolvedCall(LN, toExpr()));
    }

    /** Calculates the natural logarithm of the given value. */
    public OutType log() {
        return toApiSpecificExpression(unresolvedCall(LOG, toExpr()));
    }

    /** Calculates the logarithm of the given value to the given base. */
    public OutType log(InType base) {
        return toApiSpecificExpression(unresolvedCall(LOG, objectToExpression(base), toExpr()));
    }

    /** Calculates the given number raised to the power of the other value. */
    public OutType power(InType other) {
        return toApiSpecificExpression(unresolvedCall(POWER, toExpr(), objectToExpression(other)));
    }

    /** Calculates the hyperbolic cosine of a given value. */
    public OutType cosh() {
        return toApiSpecificExpression(unresolvedCall(COSH, toExpr()));
    }

    /** Calculates the square root of a given value. */
    public OutType sqrt() {
        return toApiSpecificExpression(unresolvedCall(SQRT, toExpr()));
    }

    /** Calculates the absolute value of given value. */
    public OutType abs() {
        return toApiSpecificExpression(unresolvedCall(ABS, toExpr()));
    }

    /** Calculates the largest integer less than or equal to a given number. */
    public OutType floor() {
        return toApiSpecificExpression(unresolvedCall(FLOOR, toExpr()));
    }

    /** Calculates the hyperbolic sine of a given value. */
    public OutType sinh() {
        return toApiSpecificExpression(unresolvedCall(SINH, toExpr()));
    }

    /** Calculates the smallest integer greater than or equal to a given number. */
    public OutType ceil() {
        return toApiSpecificExpression(unresolvedCall(CEIL, toExpr()));
    }

    /** Calculates the sine of a given number. */
    public OutType sin() {
        return toApiSpecificExpression(unresolvedCall(SIN, toExpr()));
    }

    /** Calculates the cosine of a given number. */
    public OutType cos() {
        return toApiSpecificExpression(unresolvedCall(COS, toExpr()));
    }

    /** Calculates the tangent of a given number. */
    public OutType tan() {
        return toApiSpecificExpression(unresolvedCall(TAN, toExpr()));
    }

    /** Calculates the cotangent of a given number. */
    public OutType cot() {
        return toApiSpecificExpression(unresolvedCall(COT, toExpr()));
    }

    /** Calculates the arc sine of a given number. */
    public OutType asin() {
        return toApiSpecificExpression(unresolvedCall(ASIN, toExpr()));
    }

    /** Calculates the arc cosine of a given number. */
    public OutType acos() {
        return toApiSpecificExpression(unresolvedCall(ACOS, toExpr()));
    }

    /** Calculates the arc tangent of a given number. */
    public OutType atan() {
        return toApiSpecificExpression(unresolvedCall(ATAN, toExpr()));
    }

    /** Calculates the hyperbolic tangent of a given number. */
    public OutType tanh() {
        return toApiSpecificExpression(unresolvedCall(TANH, toExpr()));
    }

    /** Converts numeric from radians to degrees. */
    public OutType degrees() {
        return toApiSpecificExpression(unresolvedCall(DEGREES, toExpr()));
    }

    /** Converts numeric from degrees to radians. */
    public OutType radians() {
        return toApiSpecificExpression(unresolvedCall(RADIANS, toExpr()));
    }

    /** Calculates the signum of a given number. */
    public OutType sign() {
        return toApiSpecificExpression(unresolvedCall(SIGN, toExpr()));
    }

    /** Rounds the given number to integer places right to the decimal point. */
    public OutType round(InType places) {
        return toApiSpecificExpression(unresolvedCall(ROUND, toExpr(), objectToExpression(places)));
    }

    /**
     * Returns a string representation of an integer numeric value in binary format. Returns null if
     * numeric is null. E.g. "4" leads to "100", "12" leads to "1100".
     */
    public OutType bin() {
        return toApiSpecificExpression(unresolvedCall(BIN, toExpr()));
    }

    /**
     * Returns a string representation of an integer numeric value or a string in hex format.
     * Returns null if numeric or string is null.
     *
     * <p>E.g. a numeric 20 leads to "14", a numeric 100 leads to "64", and a string "hello,world"
     * leads to "68656c6c6f2c776f726c64".
     */
    public OutType hex() {
        return toApiSpecificExpression(unresolvedCall(HEX, toExpr()));
    }

    /**
     * Converts hexadecimal string {@code expr} to BINARY. If the length of {@code expr} is odd, the
     * first character is discarded and the result is left padded with a null byte.
     *
     * @return a BINARY. <br>
     *     null if expr is null or expr contains non-hex characters.
     */
    public OutType unhex() {
        return toApiSpecificExpression(unresolvedCall(UNHEX, toExpr()));
    }

    /**
     * Returns a number of truncated to n decimal places. If n is 0,the result has no decimal point
     * or fractional part. n can be negative to cause n digits left of the decimal point of the
     * value to become zero. E.g. truncate(42.345, 2) to 42.34.
     */
    public OutType truncate(InType n) {
        return toApiSpecificExpression(unresolvedCall(TRUNCATE, toExpr(), objectToExpression(n)));
    }

    /** Returns a number of truncated to 0 decimal places. E.g. truncate(42.345) to 42.0. */
    public OutType truncate() {
        return toApiSpecificExpression(unresolvedCall(TRUNCATE, toExpr()));
    }

    // String operations

    /**
     * Returns whether {@code expr} starts with {@code startExpr}. If {@code startExpr} is empty,
     * the result is true. <br>
     * {@code expr} and {@code startExpr} should have same type.
     *
     * @param startExpr A STRING or BINARY expression.
     * @return A BOOLEAN.
     */
    public OutType startsWith(InType startExpr) {
        return toApiSpecificExpression(
                unresolvedCall(STARTS_WITH, toExpr(), objectToExpression(startExpr)));
    }

    /**
     * Returns whether {@code expr} ends with {@code endExpr}. If {@code endExpr} is empty, the
     * result is true. <br>
     * {@code expr} and {@code endExpr} should have same type.
     *
     * @param endExpr A STRING or BINARY expression.
     * @return A BOOLEAN.
     */
    public OutType endsWith(InType endExpr) {
        return toApiSpecificExpression(
                unresolvedCall(ENDS_WITH, toExpr(), objectToExpression(endExpr)));
    }

    /**
     * Creates a substring of the given string at given index for a given length.
     *
     * @param beginIndex first character of the substring (starting at 1, inclusive)
     * @param length number of characters of the substring
     */
    public OutType substring(InType beginIndex, InType length) {
        return toApiSpecificExpression(
                unresolvedCall(
                        SUBSTRING,
                        toExpr(),
                        objectToExpression(beginIndex),
                        objectToExpression(length)));
    }

    /**
     * Creates a substring of the given string beginning at the given index to the end.
     *
     * @param beginIndex first character of the substring (starting at 1, inclusive)
     */
    public OutType substring(InType beginIndex) {
        return toApiSpecificExpression(
                unresolvedCall(SUBSTRING, toExpr(), objectToExpression(beginIndex)));
    }

    /**
     * Creates a substring of the given string at given index for a given length.
     *
     * @param beginIndex first character of the substring (starting at 1, inclusive)
     * @param length number of characters of the substring
     */
    public OutType substr(InType beginIndex, InType length) {
        return toApiSpecificExpression(
                unresolvedCall(
                        SUBSTR,
                        toExpr(),
                        objectToExpression(beginIndex),
                        objectToExpression(length)));
    }

    /**
     * Creates a substring of the given string beginning at the given index to the end.
     *
     * @param beginIndex first character of the substring (starting at 1, inclusive)
     */
    public OutType substr(InType beginIndex) {
        return toApiSpecificExpression(
                unresolvedCall(SUBSTR, toExpr(), objectToExpression(beginIndex)));
    }

    /**
     * Translate an {@code expr} where all characters in {@code fromStr} have been replaced with
     * those in {@code toStr}. <br>
     * NOTE: If {@code toStr} has a shorter length than {@code fromStr}, unmatched characters are
     * removed.
     *
     * @param fromStr a STRING expression
     * @param toStr a STRING expression
     */
    public OutType translate(InType fromStr, InType toStr) {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRANSLATE,
                        toExpr(),
                        objectToExpression(fromStr),
                        objectToExpression(toStr)));
    }

    /** Removes leading space characters from the given string. */
    public OutType trimLeading() {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM,
                        valueLiteral(true),
                        valueLiteral(false),
                        valueLiteral(" "),
                        toExpr()));
    }

    /**
     * Removes leading characters from the given string.
     *
     * @param character string containing the character
     */
    public OutType trimLeading(InType character) {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM,
                        valueLiteral(true),
                        valueLiteral(false),
                        objectToExpression(character),
                        toExpr()));
    }

    /** Removes trailing space characters from the given string. */
    public OutType trimTrailing() {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM,
                        valueLiteral(false),
                        valueLiteral(true),
                        valueLiteral(" "),
                        toExpr()));
    }

    /**
     * Removes trailing characters from the given string.
     *
     * @param character string containing the character
     */
    public OutType trimTrailing(InType character) {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM,
                        valueLiteral(false),
                        valueLiteral(true),
                        objectToExpression(character),
                        toExpr()));
    }

    /** Removes leading and trailing space characters from the given string. */
    public OutType trim() {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM, valueLiteral(true), valueLiteral(true), valueLiteral(" "), toExpr()));
    }

    /**
     * Removes leading and trailing characters from the given string.
     *
     * @param character string containing the character
     */
    public OutType trim(InType character) {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRIM,
                        valueLiteral(true),
                        valueLiteral(true),
                        objectToExpression(character),
                        toExpr()));
    }

    /**
     * Returns a new string which replaces all the occurrences of the search target with the
     * replacement string (non-overlapping).
     */
    public OutType replace(InType search, InType replacement) {
        return toApiSpecificExpression(
                unresolvedCall(
                        REPLACE,
                        toExpr(),
                        objectToExpression(search),
                        objectToExpression(replacement)));
    }

    /** Returns the length of a string. */
    public OutType charLength() {
        return toApiSpecificExpression(unresolvedCall(CHAR_LENGTH, toExpr()));
    }

    /**
     * Returns all of the characters in a string in upper case using the rules of the default
     * locale.
     */
    public OutType upperCase() {
        return toApiSpecificExpression(unresolvedCall(UPPER, toExpr()));
    }

    /**
     * Returns all of the characters in a string in lower case using the rules of the default
     * locale.
     */
    public OutType lowerCase() {
        return toApiSpecificExpression(unresolvedCall(LOWER, toExpr()));
    }

    /**
     * Converts the initial letter of each word in a string to uppercase. Assumes a string
     * containing only [A-Za-z0-9], everything else is treated as whitespace.
     */
    public OutType initCap() {
        return toApiSpecificExpression(unresolvedCall(INIT_CAP, toExpr()));
    }

    /**
     * Returns true, if a string matches the specified LIKE pattern. There is no default escape
     * character.
     *
     * <p>e.g. "Jo_n%" matches all strings that start with "Jo(arbitrary letter)n"
     */
    public OutType like(InType pattern) {
        return toApiSpecificExpression(unresolvedCall(LIKE, toExpr(), objectToExpression(pattern)));
    }

    /**
     * Returns true, if a string matches the specified LIKE pattern with specified escape character
     * consisting of a single char.
     *
     * <p>e.g. "Jo_n%" matches all strings that start with "Jo(arbitrary letter)n"
     */
    public OutType like(InType pattern, InType escape) {
        return toApiSpecificExpression(
                unresolvedCall(
                        LIKE, toExpr(), objectToExpression(pattern), objectToExpression(escape)));
    }

    /**
     * Returns true, if a string matches the specified SQL regex pattern.
     *
     * <p>e.g. "A+" matches all strings that consist of at least one A
     */
    public OutType similar(InType pattern) {
        return toApiSpecificExpression(
                unresolvedCall(SIMILAR, toExpr(), objectToExpression(pattern)));
    }

    /**
     * Returns the position of string in an other string starting at 1. Returns 0 if string could
     * not be found.
     *
     * <p>e.g. lit("a").position("bbbbba") leads to 6
     */
    public OutType position(InType haystack) {
        return toApiSpecificExpression(
                unresolvedCall(POSITION, toExpr(), objectToExpression(haystack)));
    }

    /**
     * Returns a string left-padded with the given pad string to a length of len characters. If the
     * string is longer than len, the return value is shortened to len characters.
     *
     * <p>e.g. lit("hi").lpad(4, "??") returns "??hi", lit("hi").lpad(1, '??') returns "h"
     */
    public OutType lpad(InType len, InType pad) {
        return toApiSpecificExpression(
                unresolvedCall(LPAD, toExpr(), objectToExpression(len), objectToExpression(pad)));
    }

    /**
     * Returns a string right-padded with the given pad string to a length of len characters. If the
     * string is longer than len, the return value is shortened to len characters.
     *
     * <p>e.g. lit("hi").rpad(4, "??") returns "hi??", lit("hi").rpad(1, '??') returns "h"
     */
    public OutType rpad(InType len, InType pad) {
        return toApiSpecificExpression(
                unresolvedCall(RPAD, toExpr(), objectToExpression(len), objectToExpression(pad)));
    }

    /**
     * Defines an aggregation to be used for a previously specified over window.
     *
     * <p>For example:
     *
     * <pre>{@code
     * table
     *   .window(Over partitionBy 'c orderBy 'rowtime preceding 2.rows following CURRENT_ROW as 'w)
     *   .select('c, 'a, 'a.count over 'w, 'a.sum over 'w)
     * }</pre>
     */
    public OutType over(InType alias) {
        return toApiSpecificExpression(unresolvedCall(OVER, toExpr(), objectToExpression(alias)));
    }

    /**
     * Replaces a substring of string with a string starting at a position (starting at 1).
     *
     * <p>e.g. lit("xxxxxtest").overlay("xxxx", 6) leads to "xxxxxxxxx"
     */
    public OutType overlay(InType newString, InType starting) {
        return toApiSpecificExpression(
                unresolvedCall(
                        OVERLAY,
                        toExpr(),
                        objectToExpression(newString),
                        objectToExpression(starting)));
    }

    /**
     * Replaces a substring of string with a string starting at a position (starting at 1). The
     * length specifies how many characters should be removed.
     *
     * <p>e.g. lit("xxxxxtest").overlay("xxxx", 6, 2) leads to "xxxxxxxxxst"
     */
    public OutType overlay(InType newString, InType starting, InType length) {
        return toApiSpecificExpression(
                unresolvedCall(
                        OVERLAY,
                        toExpr(),
                        objectToExpression(newString),
                        objectToExpression(starting),
                        objectToExpression(length)));
    }

    /**
     * Returns TRUE if any (possibly empty) substring matches the Java regular expression, otherwise
     * FALSE. Returns NULL if any of arguments is NULL.
     */
    public OutType regexp(InType regex) {
        return toApiSpecificExpression(unresolvedCall(REGEXP, toExpr(), objectToExpression(regex)));
    }

    /**
     * Returns the number of times {@code str} matches the {@code regex} pattern. {@code regex} must
     * be a Java regular expression.
     *
     * @param regex A STRING expression with a matching pattern.
     * @return An INTEGER representation of the number of matches. <br>
     *     null if any of the arguments are null or {@code regex} is invalid.
     */
    public OutType regexpCount(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_COUNT, toExpr(), objectToExpression(regex)));
    }

    /**
     * Returns a string with all substrings that match the regular expression consecutively being
     * replaced.
     */
    public OutType regexpReplace(InType regex, InType replacement) {
        return toApiSpecificExpression(
                unresolvedCall(
                        REGEXP_REPLACE,
                        toExpr(),
                        objectToExpression(regex),
                        objectToExpression(replacement)));
    }

    /**
     * Returns a string extracted with a specified regular expression and a regex match group index.
     */
    public OutType regexpExtract(InType regex, InType extractIndex) {
        return toApiSpecificExpression(
                unresolvedCall(
                        REGEXP_EXTRACT,
                        toExpr(),
                        objectToExpression(regex),
                        objectToExpression(extractIndex)));
    }

    /** Returns a string extracted with a specified regular expression. */
    public OutType regexpExtract(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_EXTRACT, toExpr(), objectToExpression(regex)));
    }

    /**
     * Extracts all the substrings in {@code str} that match the {@code regex} expression and
     * correspond to the regex group {@code extractIndex}. <br>
     * {@code regex} may contain multiple groups. {@code extractIndex} indicates which regex group
     * to extract and starts from 1, also the default value if not specified. 0 means matching the
     * entire regular expression.
     *
     * @param regex A STRING expression with a matching pattern.
     * @param extractIndex An optional INTEGER expression with default 1.
     * @return An ARRAY&lt;STRING&gt; of all the matched substrings. <br>
     *     null if any of the arguments are null or invalid.
     */
    public OutType regexpExtractAll(InType regex, InType extractIndex) {
        return toApiSpecificExpression(
                unresolvedCall(
                        REGEXP_EXTRACT_ALL,
                        toExpr(),
                        objectToExpression(regex),
                        objectToExpression(extractIndex)));
    }

    /** Extracts all the strings in str that match the regex expression. */
    public OutType regexpExtractAll(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_EXTRACT_ALL, toExpr(), objectToExpression(regex)));
    }

    /**
     * Returns the position of the first substring in {@code str} that matches {@code regex}. <br>
     * Result indexes begin at 1, 0 if there is no match. <br>
     *
     * @param regex A STRING expression with a matching pattern.
     * @return An INTEGER representation of the first matched substring index. <br>
     *     null if any of the arguments are null or {@code regex} is invalid.
     */
    public OutType regexpInstr(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_INSTR, toExpr(), objectToExpression(regex)));
    }

    /**
     * Returns the first substring in {@code str} that matches {@code regex}.
     *
     * @param regex A STRING expression with a matching pattern.
     * @return A STRING representation of the first matched substring. <br>
     *     null if any of the arguments are null or {@code regex} is invalid or pattern is not
     *     found.
     */
    public OutType regexpSubstr(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_SUBSTR, toExpr(), objectToExpression(regex)));
    }

    /**
     * Returns a string by quotes a string as a JSON value and wrapping it with double quote
     * characters.
     */
    public OutType jsonQuote() {
        return toApiSpecificExpression(unresolvedCall(JSON_QUOTE, objectToExpression(toExpr())));
    }

    /** Returns a string by unquoting JSON value. */
    public OutType jsonUnquote() {
        return toApiSpecificExpression(unresolvedCall(JSON_UNQUOTE, objectToExpression(toExpr())));
    }

    /**
     * Parses a JSON string into a value of type {@link DataTypes#VARIANT()}. If the JSON string is
     * invalid, an error is thrown. To return {@code NULL} instead of an error, use {@link
     * #tryParseJson()}.
     *
     * <p>This is a shortcut for {@code parseJson(false)}. See {@link #parseJson(boolean)}.
     */
    public OutType parseJson() {
        return toApiSpecificExpression(unresolvedCall(PARSE_JSON, objectToExpression(toExpr())));
    }

    /**
     * Parses a JSON string into a value of type {@link DataTypes#VARIANT()}. If the JSON string is
     * invalid, an error is thrown. To return {@code NULL} instead of an error, use {@link
     * #tryParseJson(boolean)}.
     *
     * <p>If there are duplicate keys in the input, {@code allowDuplicateKeys} controls whether the
     * parser keeps the last occurrence of each duplicated key ({@code true}) or throws an error
     * ({@code false}).
     */
    public OutType parseJson(boolean allowDuplicateKeys) {
        return toApiSpecificExpression(
                unresolvedCall(PARSE_JSON, toExpr(), valueLiteral(allowDuplicateKeys)));
    }

    /**
     * Parses a JSON string into a value of type {@link DataTypes#VARIANT()}. If the JSON string is
     * invalid, {@code NULL} is returned. To throw an error instead, use {@link #parseJson()}.
     *
     * <p>This is a shortcut for {@code tryParseJson(false)}. See {@link #tryParseJson(boolean)}.
     */
    public OutType tryParseJson() {
        return toApiSpecificExpression(
                unresolvedCall(TRY_PARSE_JSON, objectToExpression(toExpr())));
    }

    /**
     * Parses a JSON string into a value of type {@link DataTypes#VARIANT()}. If the JSON string is
     * invalid, {@code NULL} is returned. To throw an error instead, use {@link
     * #parseJson(boolean)}.
     *
     * <p>If there are duplicate keys in the input, {@code allowDuplicateKeys} controls whether the
     * parser keeps the last occurrence of each duplicated key ({@code true}) or returns {@code
     * NULL} ({@code false}).
     */
    public OutType tryParseJson(boolean allowDuplicateKeys) {
        return toApiSpecificExpression(
                unresolvedCall(TRY_PARSE_JSON, toExpr(), valueLiteral(allowDuplicateKeys)));
    }

    /**
     * Parses an XML string into a value of type {@link DataTypes#VARIANT()}. If the XML string is
     * invalid, an error is thrown. To return {@code NULL} instead of an error, use {@link
     * #tryParseXml()}.
     *
     * <p>This is a shortcut for {@code parseXml(false)}.
     */
    public OutType parseXml() {
        return toApiSpecificExpression(unresolvedCall(PARSE_XML, objectToExpression(toExpr())));
    }

    /**
     * Parses an XML string into a value of type {@link DataTypes#VARIANT()}. If the XML string is
     * invalid, an error is thrown. To return {@code NULL} instead of an error, use {@code
     * tryParseXml(forceArray)}.
     *
     * <p>If {@code forceArray} is {@code true}, every child element, text, and position in a {@code
     * #} field is stored as an array, even if it occurs only once. {@code forceArray} can be a
     * boolean or a boolean expression, and a {@code NULL} value is treated as {@code false}.
     */
    public OutType parseXml(InType forceArray) {
        return toApiSpecificExpression(
                unresolvedCall(PARSE_XML, toExpr(), objectToExpression(forceArray)));
    }

    /**
     * Parses an XML string into a value of type {@link DataTypes#VARIANT()}. If the XML string is
     * invalid, {@code NULL} is returned. To throw an error instead, use {@link #parseXml()}.
     *
     * <p>This is a shortcut for {@code tryParseXml(false)}.
     */
    public OutType tryParseXml() {
        return toApiSpecificExpression(unresolvedCall(TRY_PARSE_XML, objectToExpression(toExpr())));
    }

    /**
     * Parses an XML string into a value of type {@link DataTypes#VARIANT()}. If the XML string is
     * invalid, {@code NULL} is returned. To throw an error instead, use {@code
     * parseXml(forceArray)}.
     *
     * <p>See {@code parseXml(forceArray)} for the meaning of {@code forceArray}.
     */
    public OutType tryParseXml(InType forceArray) {
        return toApiSpecificExpression(
                unresolvedCall(TRY_PARSE_XML, toExpr(), objectToExpression(forceArray)));
    }

    /**
     * Returns the value of a {@link DataTypes#VARIANT()} at a path as a {@link
     * DataTypes#VARIANT()}. If the variant or the path is {@code NULL}, or nothing is at the path,
     * {@code NULL} is returned. A variant null at the path stays a variant null, which is not
     * {@code NULL}.
     *
     * <p>This is a shortcut for {@code variantGet(path, DataTypes.VARIANT())}. See {@link
     * #variantGet(Object, DataType)}.
     */
    public OutType variantGet(InType path) {
        return toApiSpecificExpression(
                unresolvedCall(VARIANT_GET, toExpr(), objectToExpression(path)));
    }

    /**
     * Returns the value of a {@link DataTypes#VARIANT()} at a path such as {@code $.items[0].qty},
     * cast to the given type. Array indices start at 0. If the variant or the path is {@code NULL},
     * or nothing is at the path, {@code NULL} is returned. If the value cannot be cast to the type,
     * an error is thrown. To return {@code NULL} instead, use {@link #tryVariantGet(Object,
     * DataType)}.
     *
     * <p>The value is cast like {@code CAST}, so a variant null gives {@code NULL} unless the type
     * is {@link DataTypes#VARIANT()}. See the SQL function {@code VARIANT_GET} for the path syntax.
     *
     * @param returnType the type of the result, always nullable.
     */
    public OutType variantGet(InType path, DataType returnType) {
        return toApiSpecificExpression(
                unresolvedCall(
                        VARIANT_GET,
                        toExpr(),
                        objectToExpression(path),
                        valueLiteral(returnType.getLogicalType().asSerializableString())));
    }

    /**
     * Returns the value of a {@link DataTypes#VARIANT()} at a path as a {@link
     * DataTypes#VARIANT()}. If nothing is at the path, or a path that is not a literal is
     * malformed, {@code NULL} is returned.
     *
     * <p>This is a shortcut for {@code tryVariantGet(path, DataTypes.VARIANT())}. See {@link
     * #tryVariantGet(Object, DataType)}.
     */
    public OutType tryVariantGet(InType path) {
        return toApiSpecificExpression(
                unresolvedCall(TRY_VARIANT_GET, toExpr(), objectToExpression(path)));
    }

    /**
     * Returns the value of a {@link DataTypes#VARIANT()} at a path, cast to the given type. Unlike
     * {@link #variantGet(Object, DataType)}, {@code NULL} is returned instead of an error if the
     * value cannot be cast to the type or a path that is not a literal is malformed.
     *
     * @param returnType the type of the result, always nullable.
     */
    public OutType tryVariantGet(InType path, DataType returnType) {
        return toApiSpecificExpression(
                unresolvedCall(
                        TRY_VARIANT_GET,
                        toExpr(),
                        objectToExpression(path),
                        valueLiteral(returnType.getLogicalType().asSerializableString())));
    }

    /**
     * Converts a value of type {@link DataTypes#VARIANT()} into an XML string. This is the inverse
     * of {@link #parseXml()}. Returns NULL if the variant is NULL. If the variant has no XML
     * representation, an error is thrown.
     */
    public OutType xmlString() {
        return toApiSpecificExpression(unresolvedCall(XML_STRING, toExpr()));
    }

    /**
     * Converts a value of type {@link DataTypes#VARIANT()} into an XML string, with the variant as
     * the content of a root element named {@code rootName}. Returns NULL if the variant is NULL. An
     * error is thrown if the variant is an array or has no XML representation, or if {@code
     * rootName} isn't a valid XML element name.
     */
    public OutType xmlString(String rootName) {
        return toApiSpecificExpression(
                unresolvedCall(XML_STRING, toExpr(), valueLiteral(rootName)));
    }

    /**
     * Returns true if a value of type {@link DataTypes#VARIANT()} follows the Parquet Variant
     * encoding, and false if it doesn't, such as when it is malformed. Null if null. See the SQL
     * function {@code IS_VALID_VARIANT} for what is checked.
     */
    public OutType isValidVariant() {
        return toApiSpecificExpression(unresolvedCall(IS_VALID_VARIANT, toExpr()));
    }

    /** Returns the base string decoded with base64. */
    public OutType fromBase64() {
        return toApiSpecificExpression(unresolvedCall(FROM_BASE64, toExpr()));
    }

    /** Returns the base64-encoded result of the input string. */
    public OutType toBase64() {
        return toApiSpecificExpression(unresolvedCall(TO_BASE64, toExpr()));
    }

    /** Returns the numeric value of the first character of the input string. */
    public OutType ascii() {
        return toApiSpecificExpression(unresolvedCall(ASCII, toExpr()));
    }

    /** Returns the ASCII character result of the input integer. */
    public OutType chr() {
        return toApiSpecificExpression(unresolvedCall(CHR, toExpr()));
    }

    /** Decodes the first argument into a String using the provided character set. */
    public OutType decode(InType charset) {
        return toApiSpecificExpression(
                unresolvedCall(DECODE, toExpr(), objectToExpression(charset)));
    }

    /** Encodes the string into a BINARY using the provided character set. */
    public OutType encode(InType charset) {
        return toApiSpecificExpression(
                unresolvedCall(ENCODE, toExpr(), objectToExpression(charset)));
    }

    /** Returns the leftmost integer characters from the input string. */
    public OutType left(InType len) {
        return toApiSpecificExpression(unresolvedCall(LEFT, toExpr(), objectToExpression(len)));
    }

    /** Returns the rightmost integer characters from the input string. */
    public OutType right(InType len) {
        return toApiSpecificExpression(unresolvedCall(RIGHT, toExpr(), objectToExpression(len)));
    }

    /** Returns the position of the first occurrence of the input string. */
    public OutType instr(InType str) {
        return toApiSpecificExpression(unresolvedCall(INSTR, toExpr(), objectToExpression(str)));
    }

    /** Returns the position of the first occurrence in the input string. */
    public OutType locate(InType str) {
        return toApiSpecificExpression(unresolvedCall(LOCATE, toExpr(), objectToExpression(str)));
    }

    /** Returns the position of the first occurrence in the input string after position integer. */
    public OutType locate(InType str, InType pos) {
        return toApiSpecificExpression(
                unresolvedCall(LOCATE, toExpr(), objectToExpression(str), objectToExpression(pos)));
    }

    /**
     * Decodes a given string in 'application/x-www-form-urlencoded' format using the UTF-8 encoding
     * scheme. If the input is null, or there is an issue with the decoding process(such as
     * encountering an illegal escape pattern), or the encoding scheme is not supported, will return
     * null.
     */
    public OutType urlDecode() {
        return toApiSpecificExpression(unresolvedCall(URL_DECODE, toExpr()));
    }

    /**
     * Translates a string into 'application/x-www-form-urlencoded' format using the UTF-8 encoding
     * scheme. If the input is null, or there is an issue with the encoding process, or the encoding
     * scheme is not supported, will return null.
     */
    public OutType urlEncode() {
        return toApiSpecificExpression(unresolvedCall(URL_ENCODE, toExpr()));
    }

    /**
     * Converts an IPv4 address string to its numeric representation. This function follows MySQL
     * INET_ATON behavior.
     *
     * <p>The conversion formula is: A * 256^3 + B * 256^2 + C * 256 + D for an IP address A.B.C.D
     *
     * <p>MySQL-compatible short-form IPv4 addresses are supported:
     *
     * <ul>
     *   <li>a — the value is stored directly as an address (value must be in [0, 255])
     *   <li>a.b — interpreted as a.0.0.b
     *   <li>a.b.c — interpreted as a.b.0.c
     *   <li>a.b.c.d — standard dotted-decimal format
     * </ul>
     *
     * <p>Leading zeros in octets are parsed as decimal (not octal), consistent with MySQL.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>INET_ATON('1') returns 1 (single number)
     *   <li>INET_ATON('127.0.0.1') returns 2130706433
     *   <li>INET_ATON('127.1') returns 2130706433 (short-form: 127.0.0.1)
     *   <li>INET_ATON('0.0.0.0') returns 0
     * </ul>
     *
     * @return the numeric representation of the IP address, or null if the input is null or invalid
     */
    public OutType inetAton() {
        return toApiSpecificExpression(unresolvedCall(INET_ATON, toExpr()));
    }

    /**
     * Converts a numeric IPv4 address representation back to its string format.
     *
     * <p>Accepts any integer numeric type (TINYINT, SMALLINT, INT, BIGINT). The input must be in
     * the valid IPv4 range [0, 4294967295]. Negative values return null, consistent with MySQL's
     * {@code INET_NTOA(-1) = NULL} behavior.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>INET_NTOA(2130706433) returns '127.0.0.1'
     *   <li>INET_NTOA(0) returns '0.0.0.0'
     *   <li>INET_NTOA(-1) returns NULL
     * </ul>
     *
     * @return the IPv4 address string in dotted-decimal notation, or null if the input is null,
     *     negative, or out of valid range
     */
    public OutType inetNtoa() {
        return toApiSpecificExpression(unresolvedCall(INET_NTOA, toExpr()));
    }

    /**
     * Returns {@code true} if the input bytes are a well-formed UTF-8 sequence, {@code false}
     * otherwise. Returns {@code null} if the input is {@code null}.
     *
     * <p>Specifically rejects: truncated multi-byte sequences (missing continuation bytes),
     * "overlong" encodings (using more bytes than necessary for the code point), code points above
     * the Unicode maximum U+10FFFF, and UTF-16 surrogate values U+D800-U+DFFF (which have no UTF-8
     * representation).
     */
    public OutType isValidUtf8() {
        return toApiSpecificExpression(unresolvedCall(IS_VALID_UTF8, toExpr()));
    }

    /**
     * Decodes the input bytes as UTF-8, replacing each invalid sequence with the Unicode
     * replacement character {@code U+FFFD}. The substitution is lossy and irreversible. Returns
     * {@code null} if the input is {@code null}.
     */
    public OutType makeValidUtf8() {
        return toApiSpecificExpression(unresolvedCall(MAKE_VALID_UTF8, toExpr()));
    }

    /**
     * Parse url and return various parameter of the URL. If accept any null arguments, return null.
     */
    public OutType parseUrl(InType partToExtract) {
        return toApiSpecificExpression(
                unresolvedCall(PARSE_URL, toExpr(), objectToExpression(partToExtract)));
    }

    /**
     * Parse url and return various parameter of the URL. If accept any null arguments, return null.
     */
    public OutType parseUrl(InType partToExtract, InType key) {
        return toApiSpecificExpression(
                unresolvedCall(
                        PARSE_URL,
                        toExpr(),
                        objectToExpression(partToExtract),
                        objectToExpression(key)));
    }

    /**
     * Returns a formatted string from printf-style format string. The function exploits the {@link
     * java.util.Formatter} with Locale.US.
     *
     * @param obj any expression
     * @return a formatted string. null if {@code format} is null or invalid.
     */
    public final OutType printf(InType... obj) {
        Expression[] args =
                Stream.concat(
                                Stream.of(toExpr()),
                                Arrays.stream(obj).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(unresolvedCall(PRINTF, args));
    }

    /** Returns a string that removes the left whitespaces from the given string. */
    public OutType ltrim() {
        return toApiSpecificExpression(unresolvedCall(LTRIM, toExpr()));
    }

    /** Returns a string that removes the left chars in trimStr from the given string. */
    public OutType ltrim(InType trimStr) {
        return toApiSpecificExpression(
                unresolvedCall(LTRIM, toExpr(), objectToExpression(trimStr)));
    }

    /** Returns a string that removes the right whitespaces from the given string. */
    public OutType rtrim() {
        return toApiSpecificExpression(unresolvedCall(RTRIM, toExpr()));
    }

    /** Returns a string that removes the right chars in trimStr from the given string. */
    public OutType rtrim(InType trimStr) {
        return toApiSpecificExpression(
                unresolvedCall(RTRIM, toExpr(), objectToExpression(trimStr)));
    }

    /** Returns a string that removes the left and right whitespaces from the given string. */
    public OutType btrim() {
        return toApiSpecificExpression(unresolvedCall(BTRIM, toExpr()));
    }

    /** Returns a string that removes the left and right chars in trimStr from the given string. */
    public OutType btrim(InType trimStr) {
        return toApiSpecificExpression(
                unresolvedCall(BTRIM, toExpr(), objectToExpression(trimStr)));
    }

    /** Returns a string that repeats the base string n times. */
    public OutType repeat(InType n) {
        return toApiSpecificExpression(unresolvedCall(REPEAT, toExpr(), objectToExpression(n)));
    }

    /**
     * Reverse each character in current string.
     *
     * @return a new string which character order is reverse to current string.
     */
    public OutType reverse() {
        return toApiSpecificExpression(unresolvedCall(REVERSE, toExpr()));
    }

    /**
     * Split target string with custom separator and pick the index-th(start with 0) result.
     *
     * @param separator custom separator.
     * @param index index of the result which you want.
     * @return the string at the index of split results.
     */
    public OutType splitIndex(InType separator, InType index) {
        return toApiSpecificExpression(
                unresolvedCall(
                        SPLIT_INDEX,
                        toExpr(),
                        objectToExpression(separator),
                        objectToExpression(index)));
    }

    /**
     * Creates a map by parsing text. Split text into key-value pairs using two delimiters. The
     * first delimiter separates pairs, and the second delimiter separates key and value. If only
     * one parameter is given, default delimiters are used: ',' as delimiter1 and '=' as delimiter2.
     * Both delimiters are treated as regular expressions.
     *
     * @return the map
     */
    public OutType strToMap() {
        return toApiSpecificExpression(unresolvedCall(STR_TO_MAP, toExpr()));
    }

    /**
     * Creates a map by parsing text. Split text into key-value pairs using two delimiters. The
     * first delimiter separates pairs, and the second delimiter separates key and value. Both
     * {@code listDelimiter} and {@code keyValueDelimiter} are treated as regular expressions.
     *
     * @param listDelimiter the delimiter to separates pairs
     * @param keyValueDelimiter the delimiter to separates key and value
     * @return the map
     */
    public OutType strToMap(InType listDelimiter, InType keyValueDelimiter) {
        return toApiSpecificExpression(
                unresolvedCall(
                        STR_TO_MAP,
                        toExpr(),
                        objectToExpression(listDelimiter),
                        objectToExpression(keyValueDelimiter)));
    }

    /**
     * Returns the {@code index}-th expression. {@code index} must be an integer between 1 and the
     * number of expressions.
     *
     * @param expr a STRING or BINARY expression
     * @param exprs a STRING or BINARY expression
     * @return result type is the least common type of all expressions.<br>
     *     null if {@code index} is null or out of range.
     */
    public OutType elt(InType expr, InType... exprs) {
        Expression[] args =
                Stream.concat(
                                Stream.of(toExpr(), objectToExpression(expr)),
                                Arrays.stream(exprs).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(unresolvedCall(ELT, args));
    }

    // Temporal operations

    /** Parses a date string in the form "yyyy-MM-dd" to a SQL Date. */
    public OutType toDate() {
        return toApiSpecificExpression(
                unresolvedCall(
                        CAST,
                        toExpr(),
                        typeLiteral(fromLegacyInfoToDataType(SqlTimeTypeInfo.DATE))));
    }

    /** Parses a time string in the form "HH:mm:ss" to a SQL Time. */
    public OutType toTime() {
        return toApiSpecificExpression(
                unresolvedCall(
                        CAST,
                        toExpr(),
                        typeLiteral(fromLegacyInfoToDataType(SqlTimeTypeInfo.TIME))));
    }

    /** Parses a timestamp string in the form "yyyy-MM-dd HH:mm:ss[.SSS]" to a SQL Timestamp. */
    public OutType toTimestamp() {
        return toApiSpecificExpression(
                unresolvedCall(
                        CAST,
                        toExpr(),
                        typeLiteral(fromLegacyInfoToDataType(SqlTimeTypeInfo.TIMESTAMP))));
    }

    /**
     * Extracts parts of a time point or time interval. Returns the part as a long value.
     *
     * <p>e.g. lit("2006-06-05").toDate().extract(DAY) leads to 5
     */
    public OutType extract(TimeIntervalUnit timeIntervalUnit) {
        return toApiSpecificExpression(
                unresolvedCall(EXTRACT, valueLiteral(timeIntervalUnit), toExpr()));
    }

    /**
     * Rounds down a time point to the given unit.
     *
     * <p>e.g. lit("12:44:31").toDate().floor(MINUTE) leads to 12:44:00
     */
    public OutType floor(TimeIntervalUnit timeIntervalUnit) {
        return toApiSpecificExpression(
                unresolvedCall(FLOOR, toExpr(), valueLiteral(timeIntervalUnit)));
    }

    /**
     * Rounds up a time point to the given unit.
     *
     * <p>e.g. lit("12:44:31").toDate().ceil(MINUTE) leads to 12:45:00
     */
    public OutType ceil(TimeIntervalUnit timeIntervalUnit) {
        return toApiSpecificExpression(
                unresolvedCall(CEIL, toExpr(), valueLiteral(timeIntervalUnit)));
    }

    // Advanced type helper functions

    /**
     * Accesses the field of a Flink composite type (such as Tuple, POJO, etc.) by name and returns
     * it's value.
     *
     * @param name name of the field (similar to Flink's field expressions)
     */
    public OutType get(String name) {
        return toApiSpecificExpression(unresolvedCall(GET, toExpr(), valueLiteral(name)));
    }

    /**
     * Accesses the field of a Flink composite type (such as Tuple, POJO, etc.) by index and returns
     * it's value.
     *
     * @param index position of the field
     */
    public OutType get(int index) {
        return toApiSpecificExpression(unresolvedCall(GET, toExpr(), valueLiteral(index)));
    }

    /**
     * Converts a Flink composite type (such as Tuple, POJO, etc.) and all of its direct subtypes
     * into a flat representation where every subtype is a separate field.
     */
    public OutType flatten() {
        return toApiSpecificExpression(unresolvedCall(FLATTEN, toExpr()));
    }

    /**
     * Accesses the element of an array or map based on a key or an index (starting at 1).
     *
     * @param index key or position of the element (array index starting at 1)
     */
    public OutType at(InType index) {
        return toApiSpecificExpression(unresolvedCall(AT, toExpr(), objectToExpression(index)));
    }

    /** Returns the number of elements of an array or number of entries of a map. */
    public OutType cardinality() {
        return toApiSpecificExpression(unresolvedCall(CARDINALITY, toExpr()));
    }

    /**
     * Returns the sole element of an array with a single element. Returns null if the array is
     * empty. Throws an exception if the array has more than one element.
     */
    public OutType element() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_ELEMENT, toExpr()));
    }

    /**
     * Appends an element to the end of the array and returns the result.
     *
     * <p>If the array itself is null, the function will return null. If an element to add is null,
     * the null element will be added to the end of the array. The given element is cast implicitly
     * to the array's element type if necessary.
     */
    public OutType arrayAppend(InType element) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_APPEND, toExpr(), objectToExpression(element)));
    }

    /**
     * Returns whether the given element exists in an array.
     *
     * <p>Checking for null elements in the array is supported. If the array itself is null, the
     * function will return null. The given element is cast implicitly to the array's element type
     * if necessary.
     */
    public OutType arrayContains(InType needle) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_CONTAINS, toExpr(), objectToExpression(needle)));
    }

    /**
     * Returns an array with unique elements.
     *
     * <p>If the array itself is null, the function will return null. Keeps ordering of elements.
     */
    public OutType arrayDistinct() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_DISTINCT, toExpr()));
    }

    /**
     * Returns the position of the first occurrence of element in the given array as int. Returns 0
     * if the given value could not be found in the array. Returns null if either of the arguments
     * are null
     *
     * <p>NOTE: that this is not zero based, but 1-based index. The first element in the array has
     * index 1.
     */
    public OutType arrayPosition(InType needle) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_POSITION, toExpr(), objectToExpression(needle)));
    }

    /**
     * Appends an element to the beginning of the array and returns the result.
     *
     * <p>If the array itself is null, the function will return null. If an element to add is null,
     * the null element will be added to the beginning of the array. The given element is cast
     * implicitly to the array's element type if necessary.
     */
    public OutType arrayPrepend(InType element) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_PREPEND, toExpr(), objectToExpression(element)));
    }

    /**
     * Removes all elements that equal to element from array.
     *
     * <p>If the array itself is null, the function will return null. Keeps ordering of elements.
     */
    public OutType arrayRemove(InType needle) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_REMOVE, toExpr(), objectToExpression(needle)));
    }

    /**
     * Returns an array in reverse order.
     *
     * <p>If the array itself is null, the function will return null.
     */
    public OutType arrayReverse() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_REVERSE, toExpr()));
    }

    /**
     * Returns a subarray of the input array between 'start_offset' and 'end_offset' inclusive. The
     * offsets are 1-based however 0 is also treated as the beginning of the array. Positive values
     * are counted from the beginning of the array while negative from the end. If 'end_offset' is
     * omitted then this offset is treated as the length of the array. If 'start_offset' is after
     * 'end_offset' or both are out of array bounds an empty array will be returned.
     *
     * <p>Returns null if any input is null.
     */
    public OutType arraySlice(InType startOffset, InType endOffset) {
        return toApiSpecificExpression(
                unresolvedCall(
                        ARRAY_SLICE,
                        toExpr(),
                        objectToExpression(startOffset),
                        objectToExpression(endOffset)));
    }

    public OutType arraySlice(InType startOffset) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_SLICE, toExpr(), objectToExpression(startOffset)));
    }

    /**
     * Returns an array of the elements in the union of array1 and array2, without duplicates.
     *
     * <p>If any of the array is null, the function will return null.
     */
    public OutType arrayUnion(InType array) {
        return toApiSpecificExpression(
                unresolvedCall(ARRAY_UNION, toExpr(), objectToExpression(array)));
    }

    /**
     * Returns an array that is the result of concatenating at least one array. This array contains
     * all the elements in the first array, followed by all the elements in the second array, and so
     * forth, up to the Nth array.
     *
     * <p>If any input array is NULL, the function returns NULL.
     */
    public OutType arrayConcat(InType... arrays) {
        arrays = convertToArrays(arrays);
        Expression[] args =
                Stream.concat(
                                Stream.of(toExpr()),
                                Arrays.stream(arrays).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(unresolvedCall(ARRAY_CONCAT, args));
    }

    private InType[] convertToArrays(InType[] arrays) {
        if (arrays == null || arrays.length == 0) {
            return arrays;
        }
        InType notNullArray = null;
        for (int i = 0; i < arrays.length; ++i) {
            if (arrays[i] != null) {
                notNullArray = arrays[i];
            }
        }
        if (!(notNullArray instanceof Object[])) {
            return (InType[]) new Object[] {arrays};
        } else {
            return arrays;
        }
    }

    /**
     * Returns the maximum value from the array.
     *
     * <p>if array itself is null, the function returns null.
     */
    public OutType arrayMax() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_MAX, toExpr()));
    }

    /**
     * Returns the minimum value from the array.
     *
     * <p>if array itself is null, the function returns null.
     */
    public OutType arrayMin() {
        return toApiSpecificExpression(unresolvedCall(ARRAY_MIN, toExpr()));
    }

    /**
     * Returns an array of substrings by splitting the input string based on a given delimiter.
     *
     * <p>If the delimiter is not found in the string, the original string is returned as the only
     * element in the array. If the delimiter is empty, every character in the string is split. If
     * the string or delimiter is null, a null value is returned. If the delimiter is found at the
     * beginning or end of the string, or there are contiguous delimiters, then an empty string is
     * added to the array.
     */
    public OutType split(InType delimiter) {
        return toApiSpecificExpression(
                unresolvedCall(SPLIT, toExpr(), objectToExpression(delimiter)));
    }

    /**
     * Returns an array of substrings by splitting the input string based on a regular expression
     * pattern.
     *
     * <p>If the pattern is not found in the string, the original string is returned as the only
     * element in the array. If the pattern is empty, a non-empty string is split into single
     * characters while an empty string returns {@code [""]}. If the string or pattern is {@code
     * NULL}, or the pattern is invalid, {@code NULL} is returned. Empty strings are kept for
     * positive-width matches at the beginning of the string, matches at the end of the string, or
     * consecutive matches; a zero-width match at the beginning of the string does not produce a
     * leading empty string.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("Hello123World456").regexpSplit("[0-9]+") // ["Hello", "World", ""]
     * lit("a,b;c").regexpSplit("[,;]") // ["a", "b", "c"]
     * lit("one  two   three").regexpSplit("\\s+") // ["one", "two", "three"]
     * }</pre>
     *
     * @param regex The regular expression pattern to split by.
     * @return An array of substrings.
     */
    public OutType regexpSplit(InType regex) {
        return toApiSpecificExpression(
                unresolvedCall(REGEXP_SPLIT, toExpr(), objectToExpression(regex)));
    }

    /** Returns the keys of the map as an array. */
    public OutType mapKeys() {
        return toApiSpecificExpression(unresolvedCall(MAP_KEYS, toExpr()));
    }

    /** Returns the values of the map as an array. */
    public OutType mapValues() {
        return toApiSpecificExpression(unresolvedCall(MAP_VALUES, toExpr()));
    }

    /** Returns an array of all entries in the given map. */
    public OutType mapEntries() {
        return toApiSpecificExpression(unresolvedCall(MAP_ENTRIES, toExpr()));
    }

    /**
     * Returns {@code TRUE} if the given key exists in the map, {@code FALSE} otherwise. Returns
     * {@code NULL} if the map is {@code NULL}.
     *
     * <p>If the search key is {@code NULL}, the function returns {@code TRUE} when the map contains
     * a {@code NULL} key. The given key is cast implicitly to the map's key type where Flink's
     * implicit casting rules allow it; otherwise the call fails validation.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * map("a", 1, "b", 2).mapContainsKey("a") // TRUE
     * map("a", 1, "b", 2).mapContainsKey("z") // FALSE
     * map(1, "a").mapContainsKey(lit(1).cast(DataTypes.TINYINT())) // TRUE
     * }</pre>
     */
    public OutType mapContainsKey(InType key) {
        return toApiSpecificExpression(
                unresolvedCall(MAP_CONTAINS_KEY, toExpr(), objectToExpression(key)));
    }

    /**
     * Returns a map created from the given array of entries. Each entry must be a row with exactly
     * two fields, where the first field becomes the key and the second one the value.
     *
     * <p>If there are duplicate keys, the value of the last entry with that key wins; null keys are
     * treated as equal and collapse into a single entry. If the array itself or any of its entries
     * is null, null is returned.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * array(row(1, "one"), row(2, "two")).mapFromEntries() // {1=one, 2=two}
     * array(row(1, "one"), row(2, "two"), row(1, "uno")).mapFromEntries() // {1=uno, 2=two}
     * }</pre>
     */
    public OutType mapFromEntries() {
        return toApiSpecificExpression(unresolvedCall(MAP_FROM_ENTRIES, toExpr()));
    }

    /**
     * Returns a map created by merging at least one map. These maps should have a common map type.
     * If there are overlapping keys, the value from 'map2' will overwrite the value from 'map1',
     * the value from 'map3' will overwrite the value from 'map2', the value from 'mapn' will
     * overwrite the value from 'map(n-1)'. If any of maps is null, return null.
     */
    public OutType mapUnion(InType... inputs) {
        Expression[] args =
                Stream.concat(
                                Stream.of(toExpr()),
                                Arrays.stream(inputs).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(unresolvedCall(MAP_UNION, args));
    }

    // Time definition

    /**
     * Declares a field as the rowtime attribute for indicating, accessing, and working in Flink's
     * event time.
     */
    public OutType rowtime() {
        return toApiSpecificExpression(unresolvedCall(ROWTIME, toExpr()));
    }

    /**
     * Declares a field as the proctime attribute for indicating, accessing, and working in Flink's
     * processing time.
     */
    public OutType proctime() {
        return toApiSpecificExpression(unresolvedCall(PROCTIME, toExpr()));
    }

    /**
     * Creates an interval of the given number of years.
     *
     * <p>The produced expression is of type {@code DataTypes.INTERVAL}
     */
    public OutType year() {
        return toApiSpecificExpression(toMonthInterval(toExpr(), 12));
    }

    /** Creates an interval of the given number of years. */
    public OutType years() {
        return year();
    }

    /** Creates an interval of the given number of quarters. */
    public OutType quarter() {
        return toApiSpecificExpression(toMonthInterval(toExpr(), 3));
    }

    /** Creates an interval of the given number of quarters. */
    public OutType quarters() {
        return quarter();
    }

    /** Creates an interval of the given number of months. */
    public OutType month() {
        return toApiSpecificExpression(toMonthInterval(toExpr(), 1));
    }

    /** Creates an interval of the given number of months. */
    public OutType months() {
        return month();
    }

    /** Creates an interval of the given number of weeks. */
    public OutType week() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), 7 * MILLIS_PER_DAY));
    }

    /** Creates an interval of the given number of weeks. */
    public OutType weeks() {
        return week();
    }

    /** Creates an interval of the given number of days. */
    public OutType day() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), MILLIS_PER_DAY));
    }

    /** Creates an interval of the given number of days. */
    public OutType days() {
        return day();
    }

    /** Creates an interval of the given number of hours. */
    public OutType hour() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), MILLIS_PER_HOUR));
    }

    /** Creates an interval of the given number of hours. */
    public OutType hours() {
        return hour();
    }

    /** Creates an interval of the given number of minutes. */
    public OutType minute() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), MILLIS_PER_MINUTE));
    }

    /** Creates an interval of the given number of minutes. */
    public OutType minutes() {
        return minute();
    }

    /** Creates an interval of the given number of seconds. */
    public OutType second() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), MILLIS_PER_SECOND));
    }

    /** Creates an interval of the given number of seconds. */
    public OutType seconds() {
        return second();
    }

    /** Creates an interval of the given number of milliseconds. */
    public OutType milli() {
        return toApiSpecificExpression(toMilliInterval(toExpr(), 1));
    }

    /** Creates an interval of the given number of milliseconds. */
    public OutType millis() {
        return milli();
    }

    // Hash functions

    /**
     * Returns the MD5 hash of the string argument; null if string is null.
     *
     * @return string of 32 hexadecimal digits or null
     */
    public OutType md5() {
        return toApiSpecificExpression(unresolvedCall(MD5, toExpr()));
    }

    /**
     * Returns the SHA-1 hash of the string argument; null if string is null.
     *
     * @return string of 40 hexadecimal digits or null
     */
    public OutType sha1() {
        return toApiSpecificExpression(unresolvedCall(SHA1, toExpr()));
    }

    /**
     * Returns the SHA-224 hash of the string argument; null if string is null.
     *
     * @return string of 56 hexadecimal digits or null
     */
    public OutType sha224() {
        return toApiSpecificExpression(unresolvedCall(SHA224, toExpr()));
    }

    /**
     * Returns the SHA-256 hash of the string argument; null if string is null.
     *
     * @return string of 64 hexadecimal digits or null
     */
    public OutType sha256() {
        return toApiSpecificExpression(unresolvedCall(SHA256, toExpr()));
    }

    /**
     * Returns the SHA-384 hash of the string argument; null if string is null.
     *
     * @return string of 96 hexadecimal digits or null
     */
    public OutType sha384() {
        return toApiSpecificExpression(unresolvedCall(SHA384, toExpr()));
    }

    /**
     * Returns the SHA-512 hash of the string argument; null if string is null.
     *
     * @return string of 128 hexadecimal digits or null
     */
    public OutType sha512() {
        return toApiSpecificExpression(unresolvedCall(SHA512, toExpr()));
    }

    /**
     * Returns the hash for the given string expression using the SHA-2 family of hash functions
     * (SHA-224, SHA-256, SHA-384, or SHA-512).
     *
     * @param hashLength bit length of the result (either 224, 256, 384, or 512)
     * @return string or null if one of the arguments is null.
     */
    public OutType sha2(InType hashLength) {
        return toApiSpecificExpression(
                unresolvedCall(SHA2, toExpr(), objectToExpression(hashLength)));
    }

    // JSON functions

    /**
     * Determine whether a given string is valid JSON.
     *
     * <p>Specifying the optional {@param type} argument puts a constraint on which type of JSON
     * object is allowed. If the string is valid JSON, but not that type, {@code false} is returned.
     * The default is {@link JsonType#VALUE}.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("1").isJson() // true
     * lit("[]").isJson() // true
     * lit("{}").isJson() // true
     *
     * lit("\"abc\"").isJson() // true
     * lit("abc").isJson() // false
     * nullOf(DataTypes.STRING()).isJson() // null
     *
     * lit("1").isJson(JsonType.SCALAR) // true
     * lit("1").isJson(JsonType.ARRAY) // false
     * lit("1").isJson(JsonType.OBJECT) // false
     *
     * lit("{}").isJson(JsonType.SCALAR) // false
     * lit("{}").isJson(JsonType.ARRAY) // false
     * lit("{}").isJson(JsonType.OBJECT) // true
     * }</pre>
     *
     * @param type The type of JSON object to validate against.
     * @return {@code true} if the string is a valid JSON of the given {@param type}, {@code false}
     *     otherwise, or {@code NULL} if the input is {@code NULL}.
     */
    public OutType isJson(JsonType type) {
        return toApiSpecificExpression(unresolvedCall(IS_JSON, toExpr(), valueLiteral(type)));
    }

    /**
     * Determine whether a given string is valid JSON.
     *
     * <p>This is a shortcut for {@code isJson(JsonType.VALUE)}. See {@link #isJson(JsonType)}.
     *
     * @return {@code true} if the string is a valid JSON value, {@code false} otherwise, or {@code
     *     NULL} if the input is {@code NULL}.
     */
    public OutType isJson() {
        return toApiSpecificExpression(unresolvedCall(IS_JSON, toExpr()));
    }

    /**
     * Returns whether a JSON string satisfies a given search criterion.
     *
     * <p>This follows the ISO/IEC TR 19075-6 specification for JSON support in SQL.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * // true
     * lit("{\"a\": true}").jsonExists("$.a")
     * // false
     * lit("{\"a\": true}").jsonExists("$.b")
     * // true
     * lit("{\"a\": [{ \"b\": 1 }]}").jsonExists("$.a[0].b")
     *
     * // true
     * lit("{\"a\": true}").jsonExists("strict $.b", JsonExistsOnError.TRUE)
     * // false
     * lit("{\"a\": true}").jsonExists("strict $.b", JsonExistsOnError.FALSE)
     * }</pre>
     *
     * @param path JSON path to search for.
     * @param onError Behavior in case of an error.
     * @return {@code true} if the JSON string satisfies the search criterion.
     */
    public OutType jsonExists(String path, JsonExistsOnError onError) {
        return toApiSpecificExpression(
                unresolvedCall(JSON_EXISTS, toExpr(), valueLiteral(path), valueLiteral(onError)));
    }

    /**
     * Determines whether a JSON string satisfies a given search criterion.
     *
     * <p>This follows the ISO/IEC TR 19075-6 specification for JSON support in SQL.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * // true
     * lit("{\"a\": true}").jsonExists("$.a")
     * // false
     * lit("{\"a\": true}").jsonExists("$.b")
     * // true
     * lit("{\"a\": [{ \"b\": 1 }]}").jsonExists("$.a[0].b")
     *
     * // true
     * lit("{\"a\": true}").jsonExists("strict $.b", JsonExistsOnError.TRUE)
     * // false
     * lit("{\"a\": true}").jsonExists("strict $.b", JsonExistsOnError.FALSE)
     * }</pre>
     *
     * @param path JSON path to search for.
     * @return {@code true} if the JSON string satisfies the search criterion.
     */
    public OutType jsonExists(String path) {
        return toApiSpecificExpression(unresolvedCall(JSON_EXISTS, toExpr(), valueLiteral(path)));
    }

    /**
     * Extracts a scalar from a JSON string.
     *
     * <p>This method searches a JSON string for a given path expression and returns the value if
     * the value at that path is scalar. Non-scalar values cannot be returned. By default, the value
     * is returned as {@link DataTypes#STRING()}. Using {@param returningType} a different type can
     * be chosen, with the following types being supported:
     *
     * <ul>
     *   <li>{@link DataTypes#STRING()}
     *   <li>{@link DataTypes#BOOLEAN()}
     *   <li>{@link DataTypes#TINYINT()}
     *   <li>{@link DataTypes#SMALLINT()}
     *   <li>{@link DataTypes#INT()}
     *   <li>{@link DataTypes#BIGINT()}
     *   <li>{@link DataTypes#FLOAT()}
     *   <li>{@link DataTypes#DOUBLE()}
     *   <li>{@link DataTypes#DECIMAL(int, int)}
     * </ul>
     *
     * <p>For empty path expressions or errors a behavior can be defined to either return {@code
     * null}, raise an error or return a defined default value instead.
     *
     * <p>See {@link #jsonQuery(String, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)} for extracting non-scalar values from a JSON string.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * // STRING: "true"
     * lit("{\"a\": true}").jsonValue("$.a")
     *
     * // DOUBLE: 0.998
     * lit("{\"a.b\": [0.998,0.996]}").jsonValue("$.['a.b'][0]", DataTypes.DOUBLE())
     *
     * // BOOLEAN: true
     * lit("{\"a\": true}").jsonValue("$.a", DataTypes.BOOLEAN())
     *
     * // BOOLEAN: "false"
     * lit("{\"a\": true}").jsonValue("lax $.b",
     *     JsonValueOnEmptyOrError.DEFAULT, false, JsonValueOnEmptyOrError.NULL, null)
     *
     * // BOOLEAN: "false"
     * lit("{\"a\": true}").jsonValue("strict $.b",
     *     JsonValueOnEmptyOrError.NULL, null, JsonValueOnEmptyOrError.DEFAULT, false)
     * }</pre>
     *
     * @param path JSON path to extract.
     * @param returningType Type to convert the extracted scalar to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @param onEmpty Behavior in case the path expression is empty.
     * @param defaultOnEmpty Default value to return if the path expression is empty and {@param
     *     onEmpty} is set to {@link JsonValueOnEmptyOrError#DEFAULT}.
     * @param onError Behavior in case of an error.
     * @param defaultOnError Default value to return if there is an error and {@param onError} is
     *     set to {@link JsonValueOnEmptyOrError#DEFAULT}.
     * @return The extracted scalar value.
     */
    public OutType jsonValue(
            String path,
            DataType returningType,
            JsonValueOnEmptyOrError onEmpty,
            InType defaultOnEmpty,
            JsonValueOnEmptyOrError onError,
            InType defaultOnError) {
        return toApiSpecificExpression(
                unresolvedCall(
                        JSON_VALUE,
                        toExpr(),
                        valueLiteral(path),
                        typeLiteral(returningType),
                        valueLiteral(onEmpty),
                        objectToExpression(defaultOnEmpty),
                        valueLiteral(onError),
                        objectToExpression(defaultOnError)));
    }

    /**
     * Extracts a scalar from a JSON string.
     *
     * <p>This method searches a JSON string for a given path expression and returns the value if
     * the value at that path is scalar. Non-scalar values cannot be returned. By default, the value
     * is returned as {@link DataTypes#STRING()}.
     *
     * <p>See also {@link #jsonValue(String, DataType, JsonValueOnEmptyOrError, Object,
     * JsonValueOnEmptyOrError, Object)}.
     *
     * @param path JSON path to extract.
     * @param returningType Type to convert the extracted scalar to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @return The extracted scalar value.
     */
    public OutType jsonValue(String path, DataType returningType) {
        return jsonValue(
                path,
                returningType,
                JsonValueOnEmptyOrError.NULL,
                null,
                JsonValueOnEmptyOrError.NULL,
                null);
    }

    /**
     * Extracts a scalar from a JSON string.
     *
     * <p>This method searches a JSON string for a given path expression and returns the value if
     * the value at that path is scalar. Non-scalar values cannot be returned. By default, the value
     * is returned as {@link DataTypes#STRING()}.
     *
     * <p>See also {@link #jsonValue(String, DataType, JsonValueOnEmptyOrError, Object,
     * JsonValueOnEmptyOrError, Object)}.
     *
     * <p>This is a convenience method using {@link JsonValueOnEmptyOrError#DEFAULT} for both empty
     * and error cases with the same default value.
     *
     * @param path JSON path to extract.
     * @param returningType Type to convert the extracted scalar to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @return The extracted scalar value.
     */
    public OutType jsonValue(String path, DataType returningType, InType defaultOnEmptyOrError) {
        return jsonValue(
                path,
                returningType,
                JsonValueOnEmptyOrError.DEFAULT,
                defaultOnEmptyOrError,
                JsonValueOnEmptyOrError.DEFAULT,
                defaultOnEmptyOrError);
    }

    /**
     * Extracts a scalar from a JSON string.
     *
     * <p>This method searches a JSON string for a given path expression and returns the value if
     * the value at that path is scalar. Non-scalar values cannot be returned. By default, the value
     * is returned as {@link DataTypes#STRING()}.
     *
     * <p>See also {@link #jsonValue(String, DataType, JsonValueOnEmptyOrError, Object,
     * JsonValueOnEmptyOrError, Object)}.
     *
     * @param path JSON path to extract.
     * @return The extracted scalar value.
     */
    public OutType jsonValue(String path) {
        return jsonValue(path, DataTypes.STRING());
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>This follows the ISO/IEC TR 19075-6 specification for JSON support in SQL. The result is
     * returned as a {@link DataTypes#STRING()} by default. Using {@param returnType} it can also be
     * returned as an {@link DataTypes#ARRAY(DataType)} whose element type is {@code STRING} or any
     * of the scalar types supported by {@link #jsonValue(String, DataType)} ({@code BOOLEAN},
     * {@code TINYINT}, {@code SMALLINT}, {@code INTEGER}, {@code BIGINT}, {@code FLOAT}, {@code
     * DOUBLE}, {@code DECIMAL}).
     *
     * <p>The {@param wrappingBehavior} determines whether the extracted value should be wrapped
     * into an array, and whether to do so unconditionally or only if the value itself isn't an
     * array already.
     *
     * <p>{@param onEmpty} and {@param onError} determine the behavior in case the path expression
     * is empty, or in case an error was raised, respectively. By default, in both cases {@code
     * null} is returned. Other choices are to use an empty array, an empty object, or to raise an
     * error.
     *
     * <p>See {@link #jsonValue(String, DataType, JsonValueOnEmptyOrError, Object,
     * JsonValueOnEmptyOrError, Object)} for extracting scalars from a JSON string.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("{ \"a\": { \"b\": 1 } }").jsonQuery("$.a") // "{ \"b\": 1 }"
     * lit("[1, 2]").jsonQuery("$") // "[1, 2]"
     * nullOf(DataTypes.STRING()).jsonQuery("$") // null
     *
     * // Wrap result into an array
     * lit("{}").jsonQuery("$", JsonQueryWrapper.CONDITIONAL_ARRAY) // "[{}]"
     * lit("[1, 2]").jsonQuery("$", JsonQueryWrapper.CONDITIONAL_ARRAY) // "[1, 2]"
     * lit("[1, 2]").jsonQuery("$", JsonQueryWrapper.UNCONDITIONAL_ARRAY) // "[[1, 2]]"
     *
     * // Scalars must be wrapped to be returned
     * lit(1).jsonQuery("$") // null
     * lit(1).jsonQuery("$", JsonQueryWrapper.CONDITIONAL_ARRAY) // "[1]"
     *
     * // Behavior if path expression is empty / there is an error
     * // "{}"
     * lit("{}").jsonQuery("lax $.invalid", JsonQueryWrapper.WITHOUT_ARRAY,
     *     JsonQueryOnEmptyOrError.EMPTY_OBJECT, JsonQueryOnEmptyOrError.NULL)
     * // "[]"
     * lit("{}").jsonQuery("strict $.invalid", JsonQueryWrapper.WITHOUT_ARRAY,
     *     JsonQueryOnEmptyOrError.NULL, JsonQueryOnEmptyOrError.EMPTY_ARRAY)
     *
     * // Return results as an array instead of a string
     * lit("[1, 2]").jsonQuery("$", DataTypes.ARRAY(DataTypes.STRING()),
     *     JsonQueryWrapper.CONDITIONAL_ARRAY) // ["1", "2"]
     * lit("[1, 2]").jsonQuery("$", DataTypes.ARRAY(DataTypes.STRING()),
     *     JsonQueryWrapper.UNCONDITIONAL_ARRAY) // ["[1, 2]"]
     * }</pre>
     *
     * @param path JSON path to search for.
     * @param returnType Type to convert the extracted array to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @param wrappingBehavior Determine if and when to wrap the resulting value into an array.
     * @param onEmpty Behavior in case the path expression is empty.
     * @param onError Behavior in case of an error.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(
            String path,
            DataType returnType,
            JsonQueryWrapper wrappingBehavior,
            JsonQueryOnEmptyOrError onEmpty,
            JsonQueryOnEmptyOrError onError) {
        return toApiSpecificExpression(
                unresolvedCall(
                        JSON_QUERY,
                        toExpr(),
                        valueLiteral(path),
                        typeLiteral(returnType),
                        valueLiteral(wrappingBehavior),
                        valueLiteral(onEmpty),
                        valueLiteral(onError)));
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>The result is returned as a {@link DataTypes#STRING()}.
     *
     * <p>See also {@link #jsonQuery(String, DataType, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)}.
     *
     * @param path JSON path to search for.
     * @param wrappingBehavior Determine if and when to wrap the resulting value into an array.
     * @param onEmpty Behavior in case the path expression is empty.
     * @param onError Behavior in case of an error.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(
            String path,
            JsonQueryWrapper wrappingBehavior,
            JsonQueryOnEmptyOrError onEmpty,
            JsonQueryOnEmptyOrError onError) {
        return jsonQuery(path, DataTypes.STRING(), wrappingBehavior, onEmpty, onError);
    }

    /**
     * Returns a string value indicating the type of the input.
     *
     * <p>Potential outputs are as following
     *
     * <ul>
     *   <li>object
     *   <li>array
     *   <li>string
     *   <li>number
     *   <li>boolean
     *   <li>null, for the JSON null literal
     * </ul>
     *
     * <p>Every number is reported as number, whatever its magnitude or precision.
     *
     * <p>Returns SQL NULL if the input is NULL or is not valid JSON.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("{\"a\": true}").jsonType() // "object"
     * lit("[1, 2]").jsonType() // "array"
     * lit("null").jsonType() // "null"
     * lit("\"Hello, World!\"").jsonType() // "string"
     * lit("\"2015-01-01\"").jsonType() // "string"
     * lit("66").jsonType() // "number"
     * lit("11.1").jsonType() // "number"
     * lit("68s").jsonType() // SQL NULL, not valid JSON
     * }</pre>
     */
    public OutType jsonType() {
        return toApiSpecificExpression(unresolvedCall(JSON_TYPE, toExpr()));
    }

    /**
     * Like {@link #jsonType()}, but reads the type at {@code path} instead of the root. A path that
     * does not resolve to exactly one value returns SQL NULL.
     *
     * <pre>{@code
     * lit("{\"a\": [1, 2]}").jsonType("$.a") // "array"
     * }</pre>
     */
    public OutType jsonType(String path) {
        return toApiSpecificExpression(unresolvedCall(JSON_TYPE, toExpr(), valueLiteral(path)));
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>The {@param wrappingBehavior} determines whether the extracted value should be wrapped
     * into an array, and whether to do so unconditionally or only if the value itself isn't an
     * array already.
     *
     * <p>See also {@link #jsonQuery(String, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)}.
     *
     * @param path JSON path to search for.
     * @param wrappingBehavior Determine if and when to wrap the resulting value into an array.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(String path, JsonQueryWrapper wrappingBehavior) {
        return jsonQuery(
                path, wrappingBehavior, JsonQueryOnEmptyOrError.NULL, JsonQueryOnEmptyOrError.NULL);
    }

    /**
     * Returns the number of elements in a JSON document.
     *
     * <p>The result is returned as a {@link DataTypes#INT()}.
     *
     * <p>See also {@link #jsonLength(String)} for determining the length of the value at a given
     * path.
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("{\"1\": \"hello\", \"2\": \"bye bye\"}").jsonLength() // 2
     * lit("[1,2,3,4,5]").jsonLength() // 5
     * lit("\"hello\"").jsonLength() // 1
     * nullOf(DataTypes.STRING()).jsonLength() // NULL
     * lit("invalid").jsonLength() // NULL
     * }</pre>
     *
     * @return The number of elements in the JSON document.
     */
    public OutType jsonLength() {
        return toApiSpecificExpression(unresolvedCall(JSON_LENGTH, toExpr()));
    }

    /**
     * Returns the number of elements in a JSON document, or the length of the value at the
     * specified path if one is provided.
     *
     * <p>The input can be a JSON STRING or a VARIANT. Returns {@code NULL} if the argument is
     * {@code NULL}, the json is invalid, or the path is empty, malformed or does not locate a
     * value.
     *
     * <p>The path must be a plain path literal such as {@code '$.a.b'}. A path carrying a {@code
     * 'lax'}/{@code 'strict'} path mode prefix raises an error.
     *
     * <p>The length is determined as follows:
     *
     * <ul>
     *   <li>Scalar values (number, string, boolean) have length 1.
     *   <li>Arrays have a length equal to the number of their elements.
     *   <li>Objects have a length equal to the number of their key-value pairs.
     * </ul>
     *
     * <p>When provided with a path that uses a wildcard and resolves to 2 or more paths, {@code
     * JSON_LENGTH} resolves to {@code NULL}.
     *
     * <p>JSON_LENGTH also supports input of the VARIANT type; you can pass the output of PARSE_JSON
     * into JSON_LENGTH.
     *
     * <p>Because a {@code NULL} result can mean several different things (the input is not valid
     * JSON, the path does not match anything, or a wildcard path matched 2 or more nodes), it is
     * recommended to pair {@code JSON_LENGTH} with a helper function so invalid input is handled
     * explicitly rather than silently returning {@code NULL}:
     *
     * <ul>
     *   <li>Without a path, guard the call with {@code IS JSON} to separate malformed input from a
     *       real result.
     *   <li>With a path, use {@code JSON_EXISTS} to tell "the path is absent" apart from "the path
     *       matched but was ambiguous / matched 2 or more nodes".
     * </ul>
     *
     * <pre>{@code
     * // returns the length only for valid JSON, otherwise NULL means "invalid input"
     * lit("[1,2,3]").isJson().then(lit("[1,2,3]").jsonLength(), nullOf(DataTypes.INT()))
     *
     * // pathPresent is true even when jsonLength is NULL because of a multi-match wildcard
     * lit("{}").jsonExists("$.items[*]")
     * lit("{}").jsonLength("$.items[*]")
     * }</pre>
     *
     * <p>Examples:
     *
     * <pre>{@code
     * lit("{\"1\": \"hello\", \"2\": \"bye bye\"}").jsonLength("$.1") // 1
     * lit("{\"1\": [1,2,3], \"2\": \"bye bye\"}").jsonLength("$.1") // 3
     * lit("[1,2,3,4,5]").jsonLength("$[3]") // 1
     *
     * lit("[1,2,3,4,5]").jsonLength("$[7]") // NULL
     * }</pre>
     *
     * @param path JSON path to search for.
     * @return The number of elements in the value located at the given path.
     */
    public OutType jsonLength(String path) {
        return toApiSpecificExpression(unresolvedCall(JSON_LENGTH, toExpr(), valueLiteral(path)));
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>The {@param wrappingBehavior} determines whether the extracted value should be wrapped
     * into an array, and whether to do so unconditionally or only if the value itself isn't an
     * array already.
     *
     * <p>See also {@link #jsonQuery(String, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)}.
     *
     * @param path JSON path to search for.
     * @param returnType Type to convert the extracted array to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @param wrappingBehavior Determine if and when to wrap the resulting value into an array.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(String path, DataType returnType, JsonQueryWrapper wrappingBehavior) {
        return jsonQuery(
                path,
                returnType,
                wrappingBehavior,
                JsonQueryOnEmptyOrError.NULL,
                JsonQueryOnEmptyOrError.NULL);
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>See also {@link #jsonQuery(String, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)}.
     *
     * @param path JSON path to search for.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(String path) {
        return jsonQuery(path, JsonQueryWrapper.WITHOUT_ARRAY);
    }

    /**
     * Extracts JSON values from a JSON string.
     *
     * <p>See also {@link #jsonQuery(String, JsonQueryWrapper, JsonQueryOnEmptyOrError,
     * JsonQueryOnEmptyOrError)}.
     *
     * @param path JSON path to search for.
     * @param returnType Type to convert the extracted array to, otherwise defaults to {@link
     *     DataTypes#STRING()}.
     * @return The extracted JSON value.
     */
    public OutType jsonQuery(String path, DataType returnType) {
        return jsonQuery(path, returnType, JsonQueryWrapper.WITHOUT_ARRAY);
    }

    /** See {@link BaseExpressions#percentile(Object, Object)}. */
    public OutType percentile(InType percentage) {
        return toApiSpecificExpression(
                unresolvedCall(PERCENTILE, toExpr(), objectToExpression(percentage)));
    }

    /**
     * Returns the exact percentile value of {@code expr} at the specified {@code percentage} in a
     * group.
     *
     * <p>{@code percentage} must be a literal numeric value between [0.0, 1.0] or an array of such
     * values. If a variable expression is passed to this function, the result will be calculated
     * using any one of them.
     *
     * <p>{@code frequency} describes how many times {@code expr} should be counted, the default
     * value is 1.
     *
     * <p>If no {@code expr} lies exactly at the desired percentile, the result is calculated using
     * linear interpolation of the two nearest exprs. If {@code expr} or {@code frequency} is null,
     * or {@code frequency} is not positive, the input row will be ignored.
     *
     * <p>NOTE: It is recommended to use this function in a window scenario, as it typically offers
     * better performance. In a regular group aggregation scenario, users should be aware of the
     * performance overhead caused by a full sort triggered by each record.
     *
     * @param percentage A NUMERIC NOT NULL or ARRAY&lt;NUMERIC NOT NULL&gt; NOT NULL expression.
     * @param frequency An optional INTEGER_NUMERIC expression.
     * @return A DOUBLE if percentage is numeric, or an ARRAY&lt;DOUBLE&gt; if percentage is an
     *     array. null if percentage is an empty array.
     */
    public OutType percentile(InType percentage, InType frequency) {
        return toApiSpecificExpression(
                unresolvedCall(
                        PERCENTILE,
                        toExpr(),
                        objectToExpression(percentage),
                        objectToExpression(frequency)));
    }

    /**
     * Updates existing fields in a structured object by providing key-value pairs.
     *
     * <p>This function takes a structured object and updates specified fields with new values. The
     * keys must be string literals that correspond to existing fields in the structured type. If a
     * key does not exist in the input object, an exception will be thrown.
     *
     * <p>The function expects alternating key-value pairs where keys are field names (non-null
     * strings) and values are the new values for those fields. At least one key-value pair must be
     * provided.
     *
     * <p>The result type is the same structured type class, with the specified fields updated to
     * their new values.
     *
     * @param kv key-value pairs where even-indexed elements are field names (strings) and
     *     odd-indexed elements are the new values for those fields
     * @return expression representing a new structured object with updated field values
     */
    public OutType objectUpdate(InType... kv) {
        final Expression[] expressions =
                Stream.concat(
                                Stream.of(toExpr()),
                                Stream.of(kv).map(ApiExpressionUtils::objectToExpression))
                        .toArray(Expression[]::new);
        return toApiSpecificExpression(
                ApiExpressionUtils.unresolvedCall(OBJECT_UPDATE, expressions));
    }

    // Bitmap functions

    /**
     * Computes the AND (intersection) of two bitmaps.
     *
     * <p>If any of the inputs are null, the result is null.
     *
     * @param bitmap2 the bitmap to perform AND operation with
     * @return a BITMAP expression
     */
    public OutType bitmapAnd(InType bitmap2) {
        return toApiSpecificExpression(
                unresolvedCall(BITMAP_AND, toExpr(), objectToExpression(bitmap2)));
    }

    /**
     * Computes the AND NOT (difference) of two bitmaps.
     *
     * <p>If any of the inputs are null, the result is null.
     *
     * @param bitmap2 the bitmap to perform AND NOT operation with
     * @return a BITMAP expression
     */
    public OutType bitmapAndnot(InType bitmap2) {
        return toApiSpecificExpression(
                unresolvedCall(BITMAP_ANDNOT, toExpr(), objectToExpression(bitmap2)));
    }

    /**
     * Aggregates the AND (intersection) of multiple bitmaps.
     *
     * <p>NOTE: The retraction variant of this function may have significant performance overhead
     * with large bitmaps.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapAndAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_AND_AGG, toExpr()));
    }

    /**
     * Aggregates the AND (intersection) of multiple bitmaps and returns its 64-bit cardinality.
     *
     * <p>NOTE: The retraction variant of this function may have significant performance overhead
     * with large bitmaps.
     *
     * @return a BIGINT expression
     */
    public OutType bitmapAndCardinalityAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_AND_CARDINALITY_AGG, toExpr()));
    }

    /**
     * Creates a bitmap from an array of 32-bit integers.
     *
     * <p>If the input is null, the result is null.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapBuild() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_BUILD, toExpr()));
    }

    /**
     * Aggregates 32-bit integers into a bitmap.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapBuildAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_BUILD_AGG, toExpr()));
    }

    /**
     * Aggregates 32-bit integers into a bitmap and returns its 64-bit cardinality.
     *
     * @return a BIGINT expression
     */
    public OutType bitmapBuildCardinalityAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_BUILD_CARDINALITY_AGG, toExpr()));
    }

    /**
     * Returns the cardinality of a bitmap.
     *
     * <p>If the input is null, the result is null.
     *
     * @return a BIGINT expression
     */
    public OutType bitmapCardinality() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_CARDINALITY, toExpr()));
    }

    /**
     * Converts an array of bytes to a bitmap.
     *
     * <p>Following the format defined in <a
     * href="https://github.com/RoaringBitmap/RoaringFormatSpec">32-bit RoaringBitmap format
     * specification</a>.
     *
     * <p>If the input is null, the result is null.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapFromBytes() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_FROM_BYTES, toExpr()));
    }

    /**
     * Computes the OR (union) of two bitmaps.
     *
     * <p>If any of the inputs are null, the result is null.
     *
     * @param bitmap2 the bitmap to perform OR operation with
     * @return a BITMAP expression
     */
    public OutType bitmapOr(InType bitmap2) {
        return toApiSpecificExpression(
                unresolvedCall(BITMAP_OR, toExpr(), objectToExpression(bitmap2)));
    }

    /**
     * Aggregates the OR (union) of multiple bitmaps.
     *
     * <p>NOTE: The retraction variant of this function may have significant performance overhead
     * with large bitmaps.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapOrAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_OR_AGG, toExpr()));
    }

    /**
     * Aggregates the OR (union) of multiple bitmaps and returns its 64-bit cardinality.
     *
     * <p>NOTE: The retraction variant of this function may have significant performance overhead
     * with large bitmaps.
     *
     * @return a BIGINT expression
     */
    public OutType bitmapOrCardinalityAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_OR_CARDINALITY_AGG, toExpr()));
    }

    /**
     * Converts a bitmap to an array of 32-bit integers, the values are sorted by {@link
     * Integer#compareUnsigned}.
     *
     * <p>If the input is null, the result is null.
     *
     * @return an ARRAY&lt;INT&gt; expression
     */
    public OutType bitmapToArray() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_TO_ARRAY, toExpr()));
    }

    /**
     * Converts a bitmap to an array of bytes.
     *
     * <p>Following the format defined in <a
     * href="https://github.com/RoaringBitmap/RoaringFormatSpec">32-bit RoaringBitmap format
     * specification</a>.
     *
     * <p>If the input is null, the result is null.
     *
     * @return a VARBINARY expression
     */
    public OutType bitmapToBytes() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_TO_BYTES, toExpr()));
    }

    /**
     * Converts a bitmap to a string, the values are sorted by {@link Integer#compareUnsigned}. The
     * string will be truncated and end with "..." if it is too long.
     *
     * <p>For example:
     *
     * <ul>
     *   <li>{@code "{}"}, {@code "{1,2,3,4,5}"}
     *   <li>Negative values (converted to unsigned): {@code "{0,1,4294967294,4294967295}"}
     *   <li>String too long: {@code "{1,2,3,...}"}
     * </ul>
     *
     * <p>If the input is null, the result is null.
     *
     * @return a STRING expression
     */
    public OutType bitmapToString() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_TO_STRING, toExpr()));
    }

    /**
     * Computes the XOR (symmetric difference) of two bitmaps.
     *
     * <p>If any of the inputs are null, the result is null.
     *
     * @param bitmap2 the bitmap to perform XOR operation with
     * @return a BITMAP expression
     */
    public OutType bitmapXor(InType bitmap2) {
        return toApiSpecificExpression(
                unresolvedCall(BITMAP_XOR, toExpr(), objectToExpression(bitmap2)));
    }

    /**
     * Aggregates the XOR (symmetric difference) of multiple bitmaps.
     *
     * @return a BITMAP expression
     */
    public OutType bitmapXorAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_XOR_AGG, toExpr()));
    }

    /**
     * Aggregates the XOR (symmetric difference) of multiple bitmaps and returns its 64-bit
     * cardinality.
     *
     * @return a BIGINT expression
     */
    public OutType bitmapXorCardinalityAgg() {
        return toApiSpecificExpression(unresolvedCall(BITMAP_XOR_CARDINALITY_AGG, toExpr()));
    }
}
