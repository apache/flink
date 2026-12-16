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

package org.apache.flink.table.planner.plan.rules.logical;

import org.apache.flink.table.planner.calcite.FlinkRelFactories;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexLiteral;
import org.immutables.value.Value;

/** Pulls a constant VALUES input above an inner lateral cross join. */
@Value.Enclosing
public class CorrelateValuesTransposeRule
        extends RelRule<CorrelateValuesTransposeRule.CorrelateValuesTransposeRuleConfig> {

    public static final CorrelateValuesTransposeRule INSTANCE =
            CorrelateValuesTransposeRuleConfig.DEFAULT.toRule();

    private CorrelateValuesTransposeRule(CorrelateValuesTransposeRuleConfig config) {
        super(config);
    }

    @Override
    public boolean matches(RelOptRuleCall call) {
        final Correlate correlate = call.rel(0);
        final Join join = call.rel(2);
        return correlate.getJoinType() == JoinRelType.INNER
                && join.getJoinType() == JoinRelType.INNER
                && join.getCondition() instanceof RexLiteral
                && join.getCondition().isAlwaysTrue();
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        final Correlate correlate = call.rel(0);
        final Join join = call.rel(2);
        final RelNode newCorrelate =
                correlate.copy(
                        correlate.getTraitSet(),
                        call.rel(1),
                        call.rel(3),
                        correlate.getCorrelationId(),
                        correlate.getRequiredColumns(),
                        correlate.getJoinType());
        final RelNode newJoin =
                join.copy(
                        join.getTraitSet(),
                        join.getCondition(),
                        newCorrelate,
                        call.rel(4),
                        join.getJoinType(),
                        join.isSemiJoinDone());
        call.transformTo(
                call.builder().push(newJoin).convert(correlate.getRowType(), true).build());
    }

    /** Rule configuration. */
    @Value.Immutable(singleton = false)
    public interface CorrelateValuesTransposeRuleConfig extends RelRule.Config {
        CorrelateValuesTransposeRuleConfig DEFAULT =
                ImmutableCorrelateValuesTransposeRule.CorrelateValuesTransposeRuleConfig.builder()
                        .operandSupplier(
                                b0 ->
                                        b0.operand(Correlate.class)
                                                .inputs(
                                                        b1 -> b1.operand(RelNode.class).anyInputs(),
                                                        b2 ->
                                                                b2.operand(Join.class)
                                                                        .inputs(
                                                                                b3 ->
                                                                                        b3.operand(
                                                                                                        RelNode
                                                                                                                .class)
                                                                                                .anyInputs(),
                                                                                b4 ->
                                                                                        b4.operand(
                                                                                                        LogicalValues
                                                                                                                .class)
                                                                                                .anyInputs())))
                        .relBuilderFactory(FlinkRelFactories.FLINK_REL_BUILDER())
                        .description("CorrelateValuesTransposeRule")
                        .build();

        @Override
        default CorrelateValuesTransposeRule toRule() {
            return new CorrelateValuesTransposeRule(this);
        }
    }
}
