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

import org.apache.flink.table.planner.plan.nodes.exec.common.JoinSemanticTestPrograms;
import org.apache.flink.table.planner.plan.nodes.exec.testutils.SemanticTestBase;
import org.apache.flink.table.test.program.TableTestProgram;

import java.util.List;

/** Semantic tests for {@link StreamExecJoin}. */
public class JoinSemanticTests extends SemanticTestBase {
    @Override
    public List<TableTestProgram> programs() {
        return List.of(
                JoinSemanticTestPrograms.OUTER_JOIN_CHANGELOG_TEST,
                JoinSemanticTestPrograms.ANTI_JOIN_ON_NESTED,
                JoinSemanticTestPrograms.LEFT_JOIN_NOT_NULL_NESTED_ROW,
                JoinSemanticTestPrograms.LEFT_JOIN_NOT_NULL_TWO_LEVEL_NESTED_ROW,
                JoinSemanticTestPrograms.LEFT_JOIN_NOT_NULL_THREE_LEVEL_NESTED_ROW,
                JoinSemanticTestPrograms.RIGHT_JOIN_NOT_NULL_NESTED_ROW,
                JoinSemanticTestPrograms.FULL_JOIN_NOT_NULL_NESTED_ROW,
                JoinSemanticTestPrograms.LEFT_JOIN_NULLABLE_NESTED_ROW,
                JoinSemanticTestPrograms.RIGHT_JOIN_NULLABLE_NESTED_ROW,
                JoinSemanticTestPrograms.FULL_JOIN_NULLABLE_NESTED_ROW,
                JoinSemanticTestPrograms.JOIN_REORDER_FILTER_ON_NULL_GENERATING_SIDE_OF_LEFT_JOIN,
                JoinSemanticTestPrograms.JOIN_REORDER_INNER_JOIN_ON_NULL_GENERATING_SIDE,
                JoinSemanticTestPrograms.JOIN_REORDER_RIGHT_JOIN_ON_LEFT_JOIN_OF_CROSS_JOIN,
                JoinSemanticTestPrograms.JOIN_REORDER_LEFT_JOIN_ON_TRUE_WITH_CROSS_JOIN,
                JoinSemanticTestPrograms.DISTINCT_ON_CROSS_JOIN_WITH_IS_NULL_FILTER,
                JoinSemanticTestPrograms.GROUPED_COUNT_ON_CROSS_JOIN_WITH_EMPTY_INPUT);
    }
}
