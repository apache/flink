/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.plan.rules.logical;

import org.apache.flink.table.planner.calcite.FlinkRelBuilder;
import org.apache.flink.table.planner.calcite.FlinkRelFactories;
import org.apache.flink.table.planner.plan.nodes.calcite.LogicalWatermarkAssigner;
import org.apache.flink.table.planner.plan.utils.NestedProjectionUtil;
import org.apache.flink.table.planner.plan.utils.NestedSchema;

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Transposes a {@link LogicalProject} and a {@link LogicalWatermarkAssigner}. The transposed {@link
 * LogicalProject} prunes the fields that are not required, including unused sub-fields of ROW
 * columns, so that the pruning can be pushed into the source. The top {@link LogicalProject} still
 * evaluates the expressions and removes the rowtime field if the query doesn't select it.
 */
public class ProjectWatermarkAssignerTransposeRule extends RelOptRule {

    public static final ProjectWatermarkAssignerTransposeRule INSTANCE =
            new ProjectWatermarkAssignerTransposeRule();

    public ProjectWatermarkAssignerTransposeRule() {
        super(
                operand(LogicalProject.class, operand(LogicalWatermarkAssigner.class, any())),
                FlinkRelFactories.FLINK_REL_BUILDER(),
                "FlinkProjectWatermarkAssignerTransposeRule");
    }

    @Override
    public boolean matches(RelOptRuleCall call) {
        LogicalProject project = call.rel(0);
        LogicalWatermarkAssigner watermarkAssigner = call.rel(1);

        NestedSchema requiredFields = extractRequiredFields(project, watermarkAssigner);

        // check whether there are unused top-level fields or nested fields that can be pruned
        return requiredFields.columns().size() != watermarkAssigner.getRowType().getFieldCount()
                || requiredFields.columns().values().stream().anyMatch(column -> !column.isLeaf());
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        LogicalProject project = call.rel(0);
        LogicalWatermarkAssigner watermarkAssigner = call.rel(1);

        NestedSchema requiredFields = extractRequiredFields(project, watermarkAssigner);
        FlinkRelBuilder builder =
                (FlinkRelBuilder) call.builder().push(watermarkAssigner.getInput());
        RexBuilder rexBuilder = builder.getRexBuilder();
        List<String> inputFieldNames = watermarkAssigner.getRowType().getFieldNames();

        List<RexNode> transposedProjects = new ArrayList<>();
        List<String> transposedNames = new ArrayList<>();
        // NestedColumn#originFieldType ignores the nullability of enclosing rows, don't use it.
        // convertToIndexArray() also sets indexOfLeafInNewSchema, which is used below.
        for (int[] path : NestedProjectionUtil.convertToIndexArray(requiredFields)) {
            RexNode expr = builder.field(path[0]);
            StringBuilder name = new StringBuilder(inputFieldNames.get(path[0]));
            for (int i = 1; i < path.length; i++) {
                name.append("_").append(expr.getType().getFieldNames().get(path[i]));
                expr = rexBuilder.makeFieldAccess(expr, path[i]);
            }
            transposedProjects.add(expr);
            transposedNames.add(name.toString());
        }
        // below the assigner, the rowtime field has no rowtime indicator
        builder.project(transposedProjects, transposedNames);
        List<RelDataType> transposedFieldTypes =
                RelOptUtil.getFieldTypeList(builder.peek().getRowType());

        RexNode newWatermarkExpr =
                NestedProjectionUtil.rewrite(
                                Collections.singletonList(watermarkAssigner.watermarkExpr()),
                                requiredFields,
                                rexBuilder,
                                transposedFieldTypes)
                        .get(0);
        String rowTimeName = inputFieldNames.get(watermarkAssigner.rowtimeFieldIndex());
        builder.watermark(
                requiredFields.columns().get(rowTimeName).indexOfLeafInNewSchema(),
                newWatermarkExpr);
        // with rowtime indicator
        List<RelDataType> watermarkAssignerFieldTypes =
                RelOptUtil.getFieldTypeList(builder.peek().getRowType());

        List<RexNode> newProjects =
                NestedProjectionUtil.rewrite(
                        project.getProjects(),
                        requiredFields,
                        rexBuilder,
                        watermarkAssignerFieldTypes);
        RelNode newProject =
                builder.project(newProjects, project.getRowType().getFieldNames()).build();
        call.transformTo(newProject);
    }

    /**
     * Returns the (nested) fields of the watermark assigner's input that the transposed project has
     * to forward: the fields used by the project and the watermark expression, and the rowtime
     * field.
     */
    private NestedSchema extractRequiredFields(
            LogicalProject project, LogicalWatermarkAssigner watermarkAssigner) {
        List<RexNode> exprs = new ArrayList<>(project.getProjects());
        exprs.add(watermarkAssigner.watermarkExpr());
        exprs.add(
                RexInputRef.of(
                        watermarkAssigner.rowtimeFieldIndex(), watermarkAssigner.getRowType()));
        return NestedProjectionUtil.build(exprs, watermarkAssigner.getRowType());
    }
}
