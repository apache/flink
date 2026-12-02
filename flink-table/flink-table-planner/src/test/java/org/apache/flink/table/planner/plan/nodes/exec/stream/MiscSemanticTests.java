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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.flink.table.planner.plan.nodes.exec.common.CalcTestPrograms;
import org.apache.flink.table.planner.plan.nodes.exec.testutils.SemanticTestBase;
import org.apache.flink.table.test.program.TableTestProgram;

import java.util.List;

/** Semantic tests for various {@link StreamExecNode}s. */
public class MiscSemanticTests extends SemanticTestBase {

    @Override
    public List<TableTestProgram> programs() {
        return List.of(
                WindowRankTestPrograms.WINDOW_RANK_HOP_TVF_NAMED_MIN_TOP_1,
                CalcTestPrograms.CURRENT_WATERMARK,
                CalcTestPrograms.COALESCE_NESTED_ROW_LEFT_JOIN,
                CalcTestPrograms.JSON_VALUE_LAZY_IN_CASE,
                CalcTestPrograms.JSON_VALUE_LAZY_IN_AND,
                CalcTestPrograms.JSON_VALUE_ACROSS_CASES,
                CalcTestPrograms.JSON_VALUE_NULL_ACROSS_CASES,
                CalcTestPrograms.JSON_VALUE_INT_ACROSS_CASES,
                CalcTestPrograms.JSON_VALUE_IN_OR_AND_IFNULL,
                CalcTestPrograms.JSON_VALUE_IN_NESTED_CASE,
                CalcTestPrograms.JSON_VALUE_IN_FILTER_OR,
                CalcTestPrograms.JSON_VALUE_IN_LOOKUP_JOIN_FILTER,
                CalcTestPrograms.MEMOIZED_VALUE_BELOW_NON_DETERMINISTIC_CALL,
                CalcTestPrograms.SEARCH_ON_PROJECTED_VALUE_STAYS_LAZY,
                CalcTestPrograms.TIME_ATTRIBUTES_IN_TWO_BRANCHES,
                CalcTestPrograms.FIELD_ACCESS_IN_FILTER_MEMOIZED_VALUE,
                CalcTestPrograms.CALC_MAP_ITEM_ACCESS,
                WatermarkAssignerTestPrograms.WATERMARK_ASSIGNER_PUSHDOWN_DECODE);
    }
}
