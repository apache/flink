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

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.planner.calcite.RexTableArgCall.OrderByInfo;
import org.apache.flink.table.planner.calcite.RexTableArgCall.SortOrder;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlModelCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlTableFunction;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.fun.SqlJsonQueryFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidatorImpl;
import org.apache.calcite.sql2rel.SqlRexContext;
import org.apache.calcite.sql2rel.SqlRexConvertlet;
import org.apache.calcite.sql2rel.SqlRexConvertletTable;
import org.apache.calcite.sql2rel.StandardConvertletTable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Custom Flink {@link SqlRexConvertletTable} to add custom {@link SqlNode} to {@link RexNode}
 * conversions.
 */
@Internal
public class FlinkConvertletTable implements SqlRexConvertletTable {

    public static final FlinkConvertletTable INSTANCE = new FlinkConvertletTable();

    private FlinkConvertletTable() {}

    @Override
    public SqlRexConvertlet get(SqlCall call) {
        final SqlOperator operator = call.getOperator();
        if (operator == FlinkSqlOperatorTable.TRY_CAST) {
            return this::convertTryCast;
        } else if (operator == FlinkSqlOperatorTable.PLUS) {
            return this::convertPlus;
        } else if (operator instanceof SqlJsonQueryFunction) {
            return this::convertJsonQuery;
        } else if (operator instanceof SqlTableFunction) {
            return this::convertTableArgs;
        } else if (call instanceof SqlModelCall) {
            return this::convertModelCall;
        }

        return StandardConvertletTable.INSTANCE.get(call);
    }

    private RexNode convertPlus(SqlRexContext cx, SqlCall call) {
        RexNode rexNode = StandardConvertletTable.INSTANCE.get(call).convertCall(cx, call);
        if (!(rexNode instanceof RexCall)) {
            return rexNode;
        }

        final RexCall rexCall = (RexCall) rexNode;
        final List<RexNode> operands = rexCall.getOperands();
        // Work around CALCITE-6287, which only normalizes other interval-first time point types.
        if (rexCall.getOperator() == SqlStdOperatorTable.PLUS
                && operands.size() == 2
                && SqlTypeUtil.isInterval(operands.get(0).getType())
                && operands.get(1).getType().getSqlTypeName()
                        == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
            return cx.getRexBuilder()
                    .makeCall(
                            rexNode.getType(),
                            SqlStdOperatorTable.PLUS,
                            Arrays.asList(operands.get(1), operands.get(0)));
        }
        return rexNode;
    }

    private RexNode convertModelCall(SqlRexContext cx, final SqlCall call) {
        SqlModelCall modelCall = (SqlModelCall) call;
        return modelCall.getModel().toRex(cx);
    }

    private RexNode convertJsonQuery(SqlRexContext cx, SqlCall call) {
        List<SqlNode> operands = new ArrayList<>();
        for (SqlNode operand : call.getOperandList()) {
            if (!(operand instanceof SqlDataTypeSpec)) {
                operands.add(operand);
            }
        }
        SqlCall strippedCall = call.getOperator().createCall(call.getParserPosition(), operands);
        final List<RexNode> exprs = new ArrayList<>();
        for (SqlNode operand : strippedCall.getOperandList()) {
            exprs.add(cx.convertExpression(operand));
        }
        RelDataType returnType = cx.getValidator().getValidatedNodeTypeIfKnown(call);
        if (returnType == null) {
            returnType = cx.getRexBuilder().deriveReturnType(call.getOperator(), exprs);
        }
        return cx.getRexBuilder().makeCall(returnType, call.getOperator(), exprs);
    }

    // Slightly modified version of StandardConvertletTable::convertCast
    private RexNode convertTryCast(SqlRexContext cx, final SqlCall call) {
        RelDataTypeFactory typeFactory = cx.getTypeFactory();
        final SqlNode leftNode = call.operand(0);
        final SqlNode rightNode = call.operand(1);

        final RexNode valueRex = cx.convertExpression(leftNode);

        RelDataType type;
        if (rightNode instanceof SqlIntervalQualifier) {
            type = typeFactory.createSqlIntervalType((SqlIntervalQualifier) rightNode);
        } else if (rightNode instanceof SqlDataTypeSpec) {
            SqlDataTypeSpec dataType = ((SqlDataTypeSpec) rightNode);
            type = dataType.deriveType(cx.getValidator());
            if (type == null) {
                type = cx.getValidator().getValidatedNodeType(dataType.getTypeName());
            }
        } else {
            throw new IllegalStateException(
                    "Invalid right argument type for TRY_CAST: " + rightNode);
        }
        type = typeFactory.createTypeWithNullability(type, true);

        if (SqlUtil.isNullLiteral(leftNode, false) || type.equals(valueRex.getType())) {
            final SqlValidatorImpl validator = (SqlValidatorImpl) cx.getValidator();
            validator.setValidatedNodeType(leftNode, type);
            return cx.convertExpression(leftNode);
        }
        return cx.getRexBuilder()
                .makeCall(
                        type, FlinkSqlOperatorTable.TRY_CAST, Collections.singletonList(valueRex));
    }

    /**
     * Due to CALCITE-6204, we need to manually extract partition keys and order keys and convert
     * them to {@link RexTableArgCall}.
     *
     * <p>For example:
     *
     * <pre>
     *     SESSION(TABLE my_table PARTITION BY (b, a), DESCRIPTOR(rowtime), INTERVAL '10' MINUTE)
     * </pre>
     *
     * <p>The original SqlNode tree after syntax parse looks like
     *
     * <pre>
     * SqlBasicCall: SESSION
     * ├─ SqlBasicCall: SET_SEMANTICS_TABLE
     * │  ├─ SqlSelect: "SELECT ... FROM ..."
     * │  ├─ SqlNodeList: (PARTITION KEY)
     * │  │  ├─ SqlIdentifier: "b"
     * │  │  └─ SqlIdentifier: "a"
     * │  └─ SqlNodeList: (ORDER KEY)
     * ├─ SqlBasicCall: DESCRIPTOR(`rowtime`)
     * │  └─ SqlIdentifier: "rowtime"
     * └─ SqlInternalLiteral: INTERVAL '5' MINUTE
     * </pre>
     *
     * <p>Calcite will skip the first operand of SESSION operator, which leads to the following
     * wrong rex call
     *
     * <pre>
     * RexCall: SESSION
     * ├─ RexCall: DESCRIPTOR(`rowtime`)
     * │  └─ RexInputRef: `rowtime`
     * └─ RexLiteral: 300000:INTERVAL MINUTE
     * </pre>
     *
     * <p>Instead, we introduce a customized {@link RexTableArgCall} to preserve properties of the
     * table argument (i.e. partition keys and order keys).
     *
     * <pre>
     * RexCall: SESSION
     * ├─ RexTableArgCall: TABLE
     * │  ├─ InputIndex: 0
     * │  ├─ PartitionKeys: [1, 0]
     * │  └─ OrderKeys: []
     * ├─ RexCall: DESCRIPTOR(`rowtime`)
     * │  └─ RexInputRef: `rowtime`
     * └─ RexLiteral: 300000:INTERVAL MINUTE
     * </pre>
     */
    private RexNode convertTableArgs(SqlRexContext cx, final SqlCall call) {
        checkArgument(
                call.getOperator() instanceof SqlTableFunction,
                "Only table functions can have set semantics arguments.");
        final SqlOperator operator = call.getOperator();

        final List<RexNode> rewrittenOperands = new ArrayList<>();
        int tableInputCount = 0;
        for (int pos = 0; pos < call.getOperandList().size(); pos++) {
            final SqlNode operand = call.operand(pos);
            if (operand.getKind() == SqlKind.SET_SEMANTICS_TABLE) {
                final RelDataType tableType = cx.getValidator().getValidatedNodeType(operand);
                final SqlBasicCall setSemanticsCall = (SqlBasicCall) operand;
                final SqlNodeList partitionKeys = setSemanticsCall.operand(1);
                final SqlNodeList orderKeys = setSemanticsCall.operand(2);
                final int[] partitionKeyIndices = getPartitionKeyIndices(tableType, partitionKeys);
                final OrderByInfo orderByInfo =
                        RexTableArgCall.extractOrderByInfo(tableType.getFieldNames(), orderKeys);

                rewrittenOperands.add(
                        new RexTableArgCall(
                                tableType,
                                tableInputCount++,
                                partitionKeyIndices,
                                orderByInfo.columns,
                                orderByInfo.order));
            } else if (operand.isA(SqlKind.QUERY)) {
                final RelDataType tableType = cx.getValidator().getValidatedNodeType(operand);
                rewrittenOperands.add(
                        new RexTableArgCall(
                                tableType,
                                tableInputCount++,
                                new int[0],
                                new int[0],
                                new SortOrder[0]));
            } else {
                rewrittenOperands.add(cx.convertExpression(operand));
            }
        }

        final RelDataType returnType = cx.getValidator().getValidatedNodeType(call);
        return cx.getRexBuilder().makeCall(returnType, operator, rewrittenOperands);
    }

    private static int[] getPartitionKeyIndices(RelDataType tableType, SqlNodeList partitions) {
        // Due to incorrect scoping of SET_SEMANTIC_TABLE, we have to resolve identifiers manually
        // See FLINK-37211
        final List<String> tableColumns = tableType.getFieldNames();
        final int[] result = new int[partitions.size()];
        for (int i = 0; i < partitions.getList().size(); i++) {
            final SqlIdentifier column = (SqlIdentifier) partitions.get(i);
            result[i] = tableColumns.indexOf(column.getSimple());
        }
        return result;
    }
}
