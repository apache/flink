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

package org.apache.calcite.sql.fun;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.StructKind;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.type.InferTypes;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.util.ImmutableNullableList;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * Copied to keep null semantics of table api and sql in sync.
 *
 * <p>There are differences following:
 *
 * <p>1. The return value about {@code R IS NULL} and {@code R IS NOT NULL}.
 *
 * <p>At the same time SQL standard says that the next about `ROW`:
 *
 * <ul>
 *   <li>The value of {@code R IS NULL} is:
 *       <ul>
 *         <li>If the value of every field of V is the null value, then True.
 *         <li>Otherwise, False.
 *       </ul>
 *   <li>The value of {@code R IS NOT NULL} is:
 *       <ul>
 *         <li>If the value of no field of V is the null value, then True.
 *         <li>Otherwise, False.
 *       </ul>
 * </ul>
 *
 * <p>Calcite applies that logic since <a
 * href="https://issues.apache.org/jira/browse/CALCITE-3627">CALCITE-3627</a> (1.30.0+).
 *
 * <ul>
 *   <li>Thus, with Calcite 1.30.0+
 *       <ul>
 *         <li>{@code SELECT ROW(CAST(NULL AS INT), CAST(NULL AS INT)) IS NOT NULL; -- returns
 *             FALSE}
 *         <li>{@code SELECT ROW(CAST(NULL AS INT), CAST(NULL AS INT)) IS NULL; -- returns TRUE}.
 *       </ul>
 *   <li>With Flink and Calcite before 1.30.0 (current behavior of this class)
 *       <ul>
 *         <li>{@code SELECT ROW(CAST(NULL AS INT), CAST(NULL AS INT)) IS NOT NULL; -- returns TRUE}
 *         <li>{@code SELECT ROW(CAST(NULL AS INT), CAST(NULL AS INT)) IS NULL; -- returns FALSE}
 *       </ul>
 * </ul>
 *
 * <p>Once Flink applies same logic for both table api and sql, this first changes should be
 * removed.
 *
 * <p>2. It uses {@link StructKind#PEEK_FIELDS_NO_EXPAND} with a nested struct type (Flink [[{@link
 * org.apache.flink.table.types.logical.RowType}]]).
 *
 * <p>See more at {@link org.apache.flink.table.planner.typeutils.LogicalRelDataTypeConverter} and
 * {@link org.apache.flink.table.planner.calcite.FlinkTypeFactory}.
 *
 * <p>Changed lines
 *
 * <ol>
 *   <li>Line 106 ~ 137
 * </ol>
 */
public class SqlRowOperator extends SqlSpecialOperator {

    /**
     * Optional explicit field names. When null, field names are auto-generated ({@code EXPR$0},
     * {@code EXPR$1}, …). Individual entries may be null to mix named and unnamed fields.
     */
    private final @Nullable List<@Nullable String> fieldNames;

    /** Constructor for the singleton (no field-name aliases). */
    public SqlRowOperator(String name) {
        this(name, null);
    }

    /**
     * Returns the explicit field-name aliases, or null if none were specified (in which case names
     * are auto-generated as {@code EXPR$0}, etc.).
     */
    public @Nullable List<@Nullable String> getFieldNames() {
        return fieldNames;
    }

    /**
     * Constructor for a named ROW operator with explicit field-name aliases. Field names may be
     * null, in which case they are auto-generated.
     */
    public SqlRowOperator(String name, @Nullable List<? extends @Nullable String> fieldNames) {
        super(
                name,
                SqlKind.ROW,
                MDX_PRECEDENCE,
                false,
                null,
                InferTypes.RETURN_TYPE,
                OperandTypes.VARIADIC);
        if (fieldNames == null) {
            this.fieldNames = null;
        } else {
            this.fieldNames = ImmutableNullableList.copyOf(fieldNames);
        }
    }

    // ~ Methods ----------------------------------------------------------------

    @Override
    public RelDataType inferReturnType(SqlOperatorBinding opBinding) {
        final RelDataTypeFactory.Builder builder =
                opBinding.getTypeFactory().builder().kind(StructKind.PEEK_FIELDS_NO_EXPAND);
        for (int i = 0; i < opBinding.getOperandCount(); i++) {
            final String givenName = fieldNames == null ? null : fieldNames.get(i);
            final String name = givenName == null ? SqlUtil.deriveAliasFromOrdinal(i) : givenName;
            builder.add(name, opBinding.getOperandType(i));
        }
        return builder.build();
    }

    @Override
    public RelDataType deriveType(SqlValidator validator, SqlValidatorScope scope, SqlCall call) {
        if (fieldNames == null) {
            return super.deriveType(validator, scope, call);
        }
        // For named ROW: validate operand types without replacing this operator
        // via lookupRoutine (which would substitute the singleton and lose field names).
        for (SqlNode operand : call.getOperandList()) {
            validator.deriveType(scope, operand);
        }
        return validateOperands(validator, scope, call);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
        if (fieldNames == null) {
            SqlUtil.unparseFunctionSyntax(this, writer, call, false);
            return;
        }
        writer.print("ROW");
        writer.setNeedWhitespace(false);
        final SqlWriter.Frame frame = writer.startList(SqlWriter.FrameTypeEnum.FUN_CALL, "(", ")");
        for (int i = 0; i < call.operandCount(); i++) {
            writer.sep(",");
            call.operand(i).unparse(writer, 0, 0);
            final String name = fieldNames.get(i);
            if (name != null) {
                writer.keyword("AS");
                writer.identifier(name, true);
            }
        }
        writer.endList(frame);
    }

    // override SqlOperator
    @Override
    public boolean requiresDecimalExpansion() {
        return false;
    }
}
