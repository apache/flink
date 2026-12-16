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

import org.apache.flink.table.planner.plan.utils.FilterNestedProjectionResult;
import org.apache.flink.table.planner.plan.utils.NestedProjectionUtil;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.tools.RelBuilder;
import org.immutables.value.Value;

/**
 * Pushes nested field accesses below a {@link Filter}.
 *
 * <p>{@link org.apache.calcite.rel.rules.ProjectFilterTransposeRule} pushes only top-level columns
 * below a filter, so the operators below the filter process whole ROW columns, even if a query
 * reads only some of their fields. This rule extracts the nested fields that the project and the
 * condition access into flat columns of a projection below the filter, and rewrites the condition
 * and the project above the filter to read these columns.
 *
 * <p>Before:
 *
 * <pre>{@code
 * Project(x=[$1.a.b], z=[$2])
 * +- Filter(condition=[>($1.d, 0)])
 *    +- Scan(id, s ROW(a ROW(b, c), d), z)
 * }</pre>
 *
 * <p>After:
 *
 * <pre>{@code
 * Project(x=[$1], z=[$3])
 * +- Filter(condition=[>($2, 0)])
 *    +- Project(id=[$0], $f1=[$1.a.b], $f2=[$1.d], z=[$2])
 *       +- Scan(id, s ROW(a ROW(b, c), d), z)
 * }</pre>
 *
 * <p>The rule does nothing else:
 *
 * <ul>
 *   <li>Only field accesses are moved below the filter. All other expressions are evaluated above
 *       it, so that the filter still guards them.
 *   <li>Top-level columns that no expression reads are not projected out. They pass through the new
 *       projection, and {@link org.apache.calcite.rel.rules.ProjectFilterTransposeRule} prunes
 *       them.
 * </ul>
 *
 * <p>The rule matches only if at least one ROW column has a field that is not read. After the rule
 * has fired, the filter input contains flat columns instead of such ROW columns, so it does not
 * match again.
 */
@Value.Enclosing
public class ProjectNestedFieldFilterTransposeRule
        extends RelRule<
                ProjectNestedFieldFilterTransposeRule.ProjectNestedFieldFilterTransposeRuleConfig> {

    public static final ProjectNestedFieldFilterTransposeRule INSTANCE =
            ProjectNestedFieldFilterTransposeRuleConfig.DEFAULT.toRule();

    protected ProjectNestedFieldFilterTransposeRule(
            ProjectNestedFieldFilterTransposeRuleConfig config) {
        super(config);
    }

    @Override
    public boolean matches(RelOptRuleCall call) {
        final Project project = call.rel(0);
        final Filter filter = call.rel(1);
        return NestedProjectionUtil.hasPrunableNestedLeaf(
                project.getProjects(), filter.getCondition(), filter.getRowType());
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        final Project project = call.rel(0);
        final Filter filter = call.rel(1);
        final RelBuilder builder = call.builder();

        final FilterNestedProjectionResult result =
                NestedProjectionUtil.rewriteForFilter(
                        project.getProjects(),
                        filter.getCondition(),
                        filter.getRowType(),
                        builder.getRexBuilder());

        builder.push(filter.getInput())
                .project(result.inputProjects())
                .filter(filter.getVariablesSet(), result.rewrittenCondition())
                .project(result.rewrittenProjects(), project.getRowType().getFieldNames());
        call.transformTo(builder.build());
    }

    /** Rule configuration. */
    @Value.Immutable(singleton = false)
    public interface ProjectNestedFieldFilterTransposeRuleConfig extends RelRule.Config {
        ProjectNestedFieldFilterTransposeRuleConfig DEFAULT =
                ImmutableProjectNestedFieldFilterTransposeRule
                        .ProjectNestedFieldFilterTransposeRuleConfig.builder()
                        .relBuilderFactory(RelFactories.LOGICAL_BUILDER)
                        .operandSupplier(
                                b0 ->
                                        b0.operand(Project.class)
                                                .oneInput(
                                                        b1 -> b1.operand(Filter.class).anyInputs()))
                        .description("ProjectNestedFieldFilterTransposeRule")
                        .build();

        @Override
        default ProjectNestedFieldFilterTransposeRule toRule() {
            return new ProjectNestedFieldFilterTransposeRule(this);
        }
    }
}
