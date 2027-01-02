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

package org.apache.flink.table.planner.plan.metadata;

import org.apache.flink.table.planner.calcite.FlinkRelBuilder;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalCalc;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.junit.jupiter.api.Test;

import static org.apache.calcite.sql.validate.SqlMonotonicity.INCREASING;
import static org.apache.calcite.sql.validate.SqlMonotonicity.NOT_MONOTONIC;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for aggregate retractions inferred from modified monotonicity. */
class FilteredAggregateMonotonicityTest extends FlinkRelMdHandlerTestBase {

    private FlinkRelBuilder counts() {
        final FlinkRelBuilder builder = relBuilder();
        builder.scan("student");
        builder.aggregate(builder.groupKey(builder.field("id")), builder.count().as("cnt"));
        return builder;
    }

    @Test
    void testAggregateFilterOnUpdatingCount() {
        final FlinkRelBuilder builder = counts();
        builder.project(
                builder.field("cnt"), builder.lessThan(builder.field("cnt"), builder.literal(3)));
        final RelNode aggregate =
                builder.aggregate(
                                builder.groupKey(),
                                builder.max("filtered", builder.field(0)).filter(builder.field(1)),
                                builder.max("unfiltered", builder.field(0)))
                        .build();
        assertThat(mq().getRelModifiedMonotonicity(aggregate).fieldMonotonicities())
                .containsExactly(NOT_MONOTONIC, INCREASING);
    }

    @Test
    void testFilterOnExpressionOfUpdatingCount() {
        final FlinkRelBuilder builder = counts();
        final RexNode count = builder.field("cnt");
        assertNeedsRetraction(
                builder.lessThan(
                        builder.call(SqlStdOperatorTable.PLUS, count, builder.literal(1)),
                        builder.literal(4)));
        assertNeedsRetraction(
                builder.equals(
                        builder.call(SqlStdOperatorTable.MOD, count, builder.literal(2)),
                        builder.literal(1)));
    }

    @Test
    void testNegatedComparisonOnUpdatingCount() {
        final FlinkRelBuilder builder = counts();
        assertNeedsRetraction(
                builder.not(builder.greaterThan(builder.field("cnt"), builder.literal(1))));
    }

    private void assertNeedsRetraction(RexNode condition) {
        final RelNode input = relBuilder().peek();
        final RexProgram program =
                RexProgram.create(
                        input.getRowType(),
                        rexBuilder().identityProjects(input.getRowType()),
                        condition,
                        input.getRowType(),
                        rexBuilder());
        final LogicalCalc calc = LogicalCalc.create(input, program);
        assertThat(mq().getRelModifiedMonotonicity(calc).fieldMonotonicities())
                .containsExactly(NOT_MONOTONIC, NOT_MONOTONIC);
    }
}
