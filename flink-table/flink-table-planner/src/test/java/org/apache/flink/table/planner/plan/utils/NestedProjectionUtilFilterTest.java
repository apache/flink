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

package org.apache.flink.table.planner.plan.utils;

import org.apache.flink.table.planner.calcite.FlinkRexBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.StructKind;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link NestedProjectionUtil#rewriteForFilter}. */
class NestedProjectionUtilFilterTest {

    private final FlinkTypeFactory typeFactory =
            new FlinkTypeFactory(
                    Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    private final RexBuilder rexBuilder = new FlinkRexBuilder(typeFactory);

    @Test
    void testLeavesInInputOrderAndUnusedColumnsPassThrough() {
        // Structs are referenced out of their column order. The unused leaves s.c and t.x are
        // dropped. The unused struct u passes through whole, pruning it is left to
        // ProjectFilterTransposeRule.
        final RelDataType input =
                inputRow(
                        "id", intType(),
                        "s", row("a", intType(), "b", intType(), "c", intType()),
                        "k", intType(),
                        "t", row("x", intType(), "y", intType()),
                        "u", row("p", intType(), "q", intType()));

        final FilterNestedProjectionResult result =
                rewrite(
                        List.of(access(input, 3, "y"), access(input, 1, "b"), ref(input, 0)),
                        greaterThan(access(input, 1, "a"), ref(input, 2)),
                        input);

        assertThat(strings(result.inputProjects()))
                .containsExactly("$0", "$1.b", "$1.a", "$2", "$3.y", "$4");
        assertThat(strings(result.rewrittenProjects())).containsExactly("$4", "$1", "$0");
        assertThat(result.rewrittenCondition()).hasToString(">($2, $3)");
    }

    @Test
    void testDeeplyNestedLeaves() {
        final RelDataType input =
                inputRow(
                        "s",
                        row(
                                "a",
                                row("b", row("c", intType(), "x", intType()), "y", intType()),
                                "z",
                                intType()));

        // leaves at depth 3 (s.a.b.c), 2 (s.a.y), and 1 (s.z)
        final RexNode a = access(input, 0, "a");
        final RexNode c =
                rexBuilder.makeFieldAccess(rexBuilder.makeFieldAccess(a, "b", true), "c", true);
        final RexNode y = rexBuilder.makeFieldAccess(a, "y", true);
        final FilterNestedProjectionResult result =
                rewrite(List.of(c, access(input, 0, "z")), greaterThan(y, zero()), input);

        assertThat(strings(result.inputProjects())).containsExactly("$0.a.b.c", "$0.a.y", "$0.z");
        assertThat(strings(result.rewrittenProjects())).containsExactly("$0", "$2");
        assertThat(result.rewrittenCondition()).hasToString(">($1, 0)");
    }

    @Test
    void testStructUsedWholeAndAccessedDeeper() {
        final RelDataType input =
                inputRow(
                        "s",
                        row(
                                "addr", row("zip", intType(), "st", stringType()),
                                "other", intType(),
                                "extra", intType()));

        final RexNode addr = access(input, 0, "addr");
        final RexNode zip = rexBuilder.makeFieldAccess(addr, "zip", true);
        final FilterNestedProjectionResult result =
                rewrite(List.of(addr, zip), greaterThan(access(input, 0, "other"), zero()), input);

        assertThat(strings(result.inputProjects())).containsExactly("$0.addr", "$0.other");
        assertThat(strings(result.rewrittenProjects())).containsExactly("$0", "$0.zip");
        assertThat(result.rewrittenCondition()).hasToString(">($1, 0)");
    }

    @Test
    void testNotNullLeafOfNullableStructIsNullable() {
        // The leaf is declared NOT NULL, but is nullable when read through a nullable struct.
        final RelDataType input =
                inputRow("id", intType(), "s", nullable(row("v", intType(), "w", intType())));
        assertThat(input.getFieldList().get(1).getType().getFieldList().get(0).getType())
                .satisfies(declared -> assertThat(declared.isNullable()).isFalse());

        final RexNode v = access(input, 1, "v");
        assertThat(v.getType().isNullable()).isTrue();

        final FilterNestedProjectionResult result =
                rewrite(
                        List.of(ref(input, 0), v),
                        rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, v),
                        input);

        assertThat(strings(result.inputProjects())).containsExactly("$0", "$1.v");
        assertThat(result.inputProjects().get(1).getType().isNullable()).isTrue();
        assertThat(strings(result.rewrittenProjects())).containsExactly("$0", "$1");
        assertThat(result.rewrittenProjects().get(1).getType()).isEqualTo(v.getType());
        // a NOT NULL operand would let IS NULL be folded to false
        final RexCall condition = (RexCall) result.rewrittenCondition();
        assertThat(condition).hasToString("IS NULL($1)");
        assertThat(condition.getOperands().get(0).getType().isNullable()).isTrue();
    }

    @Test
    void testNotNullLeafOfNotNullStructStaysNotNull() {
        final RelDataType input = inputRow("t", row("w", intType(), "w2", intType()));

        final RexNode w = access(input, 0, "w");
        assertThat(w.getType().isNullable()).isFalse();

        final FilterNestedProjectionResult result =
                rewrite(List.of(w), greaterThan(w, zero()), input);

        assertThat(strings(result.inputProjects())).containsExactly("$0.w");
        assertThat(result.inputProjects().get(0).getType()).isEqualTo(w.getType());
        assertThat(result.rewrittenProjects().get(0).getType()).isEqualTo(w.getType());
        final RexCall condition = (RexCall) result.rewrittenCondition();
        assertThat(condition).hasToString(">($0, 0)");
        assertThat(condition.getOperands().get(0).getType()).isEqualTo(w.getType());
    }

    @Test
    void testExpressionsAreNotPushed() {
        // the filter guards the division, so only the field access may be pushed below it
        final RelDataType input =
                inputRow("s", row("a", intType(), "d", intType()), "z", stringType());
        final RexNode d = access(input, 0, "d");
        final RexNode division =
                rexBuilder.makeCall(
                        SqlStdOperatorTable.DIVIDE, rexBuilder.makeExactLiteral(BigDecimal.TEN), d);
        final RexNode upper = rexBuilder.makeCall(SqlStdOperatorTable.UPPER, ref(input, 1));

        final FilterNestedProjectionResult result =
                rewrite(
                        List.of(division, upper),
                        rexBuilder.makeCall(SqlStdOperatorTable.NOT_EQUALS, d, zero()),
                        input);

        assertThat(strings(result.inputProjects())).containsExactly("$0.d", "$1");
        assertThat(strings(result.rewrittenProjects())).containsExactly("/(10, $0)", "UPPER($1)");
        assertThat(result.rewrittenCondition()).hasToString("<>($0, 0)");
    }

    @Test
    void testFieldNamesDifferingOnlyInCase() {
        final RelDataType input =
                inputRow("s", row("a", intType(), "A", stringType(), "b", intType()));

        // `a` and `A` are different fields, they must not be mixed up
        final RexNode lowerA = rexBuilder.makeFieldAccess(ref(input, 0), 0);
        final RexNode upperA = rexBuilder.makeFieldAccess(ref(input, 0), 1);
        final FilterNestedProjectionResult result =
                rewrite(List.of(upperA), greaterThan(lowerA, zero()), input);

        assertThat(strings(result.inputProjects())).containsExactly("$0.A", "$0.a");
        assertThat(result.inputProjects().get(0).getType()).isEqualTo(stringType());
        assertThat(result.inputProjects().get(1).getType()).isEqualTo(intType());
        assertThat(strings(result.rewrittenProjects())).containsExactly("$0");
        assertThat(result.rewrittenProjects().get(0).getType()).isEqualTo(stringType());
        assertThat(result.rewrittenCondition()).hasToString(">($1, 0)");
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    private FilterNestedProjectionResult rewrite(
            List<RexNode> projects, RexNode condition, RelDataType input) {
        return NestedProjectionUtil.rewriteForFilter(projects, condition, input, rexBuilder);
    }

    private RelDataType intType() {
        return typeFactory.createSqlType(SqlTypeName.INTEGER);
    }

    private RelDataType stringType() {
        return typeFactory.createSqlType(SqlTypeName.VARCHAR);
    }

    private RelDataType nullable(RelDataType type) {
        return typeFactory.createTypeWithNullability(type, true);
    }

    /**
     * Creates the row type of the filter input from alternating field names and types. Like the row
     * type of a relational operator, its fields become nullable when it is made nullable.
     */
    private RelDataType inputRow(Object... namesAndTypes) {
        return struct(StructKind.FULLY_QUALIFIED, namesAndTypes);
    }

    /**
     * Creates a ROW column type from alternating field names and types. Like a SQL ROW, it keeps
     * NOT NULL fields when it is made nullable.
     */
    private RelDataType row(Object... namesAndTypes) {
        return struct(StructKind.PEEK_FIELDS_NO_EXPAND, namesAndTypes);
    }

    private RelDataType struct(StructKind kind, Object... namesAndTypes) {
        final List<String> names = new ArrayList<>();
        final List<RelDataType> types = new ArrayList<>();
        for (int i = 0; i < namesAndTypes.length; i += 2) {
            names.add((String) namesAndTypes[i]);
            types.add((RelDataType) namesAndTypes[i + 1]);
        }
        return typeFactory.createStructType(kind, types, names);
    }

    private RexNode ref(RelDataType rowType, int index) {
        return rexBuilder.makeInputRef(rowType.getFieldList().get(index).getType(), index);
    }

    private RexNode access(RelDataType rowType, int index, String field) {
        return rexBuilder.makeFieldAccess(ref(rowType, index), field, true);
    }

    private RexNode zero() {
        return rexBuilder.makeExactLiteral(BigDecimal.ZERO);
    }

    private RexNode greaterThan(RexNode left, RexNode right) {
        return rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, left, right);
    }

    private static List<String> strings(List<RexNode> nodes) {
        return nodes.stream().map(RexNode::toString).collect(Collectors.toList());
    }
}
