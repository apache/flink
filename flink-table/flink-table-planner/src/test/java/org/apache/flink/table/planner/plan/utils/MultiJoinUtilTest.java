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

import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.utils.PlannerMocks;
import org.apache.flink.table.runtime.operators.join.stream.keyselector.AttributeBasedJoinKeyExtractor;
import org.apache.flink.table.runtime.operators.join.stream.keyselector.AttributeBasedJoinKeyExtractor.ConditionAttributeRef;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MultiJoinUtil}. */
class MultiJoinUtilTest {

    private static final FlinkTypeFactory TYPE_FACTORY =
            new FlinkTypeFactory(
                    Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    private static final RexBuilder REX_BUILDER = new RexBuilder(TYPE_FACTORY);
    private static final RelDataType INT =
            TYPE_FACTORY.createTypeWithNullability(
                    TYPE_FACTORY.createSqlType(SqlTypeName.INTEGER), true);

    // Three inputs with two fields each: input 0 is $0, $1, input 1 is $2, $3, input 2 is $4, $5.
    private static final List<RowType> INPUT_TYPES =
            List.of(twoFieldRow(), twoFieldRow(), twoFieldRow());

    @Test
    void testConditionFieldsIncludeNonEquiConditionsAndExcludeKeys() {
        final RexNode greaterThan =
                REX_BUILDER.makeCall(SqlStdOperatorTable.GREATER_THAN, inputRef(5), inputRef(1));
        // input 1 has the key (0), input 2 has the keys (0, 1) and (0)
        assertThat(
                        MultiJoinUtil.createNonKeyConditionFields(
                                INPUT_TYPES,
                                Arrays.asList(null, equals(0, 2), and(equals(2, 4), greaterThan)),
                                List.of(
                                        List.of(),
                                        List.of(new int[] {0}),
                                        List.of(new int[] {0, 1}, new int[] {0}))))
                .isEqualTo(new int[][] {{0, 1}, {}, {1}});
    }

    @Test
    void testJoinKeysIgnoreConditionsOnEarlierInputs() {
        final List<RexNode> conditions =
                Arrays.asList(null, equals(0, 2), and(equals(4, 0), equals(1, 3)));

        final Map<Integer, List<ConditionAttributeRef>> keys =
                MultiJoinUtil.createJoinAttributeMap(threeInputs(), conditions);

        assertThat(keys.get(1)).containsExactly(new ConditionAttributeRef(0, 0, 1, 0));
        assertThat(keys.get(2)).containsExactly(new ConditionAttributeRef(0, 0, 2, 0));
    }

    @Test
    void testNonEquiJoinHasNoLookupKey() {
        final RexNode firstJoin =
                REX_BUILDER.makeCall(SqlStdOperatorTable.GREATER_THAN, inputRef(1), inputRef(3));
        final RexNode secondJoin = and(equals(0, 4), and(equals(2, 4), equals(1, 3)));

        final Map<Integer, List<ConditionAttributeRef>> keys =
                MultiJoinUtil.createJoinAttributeMap(
                        threeInputs(), Arrays.asList(null, firstJoin, secondJoin));

        assertThat(keys.get(1)).isEmpty();
        assertThat(keys.get(2)).containsExactly(new ConditionAttributeRef(0, 0, 2, 0));
    }

    @Test
    void testLaterJoinDoesNotChangeThePartitionKeyOfAnEarlierInput() {
        // A.id = B.id, then A.id = C.id AND B.k = C.id. B has columns (k, id).
        final List<RexNode> conditions =
                Arrays.asList(null, equals(0, 3), and(equals(0, 4), equals(2, 4)));
        final AttributeBasedJoinKeyExtractor extractor =
                new AttributeBasedJoinKeyExtractor(
                        MultiJoinUtil.createJoinAttributeMap(threeInputs(), conditions),
                        INPUT_TYPES);

        assertThat(extractor.getCommonJoinKeyIndices(1)).containsExactly(1);
    }

    private static List<RelNode> threeInputs() {
        final RelNode input =
                PlannerMocks.create()
                        .getPlannerContext()
                        .createRelBuilder()
                        .values(new String[] {"k", "v"}, 1, 2)
                        .build();
        return List.of(input, input, input);
    }

    private static RexNode equals(final int left, final int right) {
        return REX_BUILDER.makeCall(SqlStdOperatorTable.EQUALS, inputRef(left), inputRef(right));
    }

    private static RexNode and(final RexNode left, final RexNode right) {
        return REX_BUILDER.makeCall(SqlStdOperatorTable.AND, left, right);
    }

    private static RexNode inputRef(final int index) {
        return REX_BUILDER.makeInputRef(INT, index);
    }

    private static RowType twoFieldRow() {
        return RowType.of(new LogicalType[] {new IntType(), new IntType()});
    }
}
