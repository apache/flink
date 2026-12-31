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

import org.apache.flink.table.planner.plan.nodes.exec.testutils.SemanticTestBase;
import org.apache.flink.table.test.program.TableTestProgram;

import java.util.List;

/** Semantic tests for {@link StreamExecWindowJoin}. */
public class WindowJoinSemanticTests extends SemanticTestBase {

    @Override
    public List<TableTestProgram> programs() {
        return List.of(
                WindowJoinSemanticTestPrograms.WINDOW_JOIN_LEFT_START,
                WindowJoinSemanticTestPrograms.WINDOW_JOIN_RIGHT_START,
                WindowJoinSemanticTestPrograms.WINDOW_JOIN_LEFT_END,
                WindowJoinSemanticTestPrograms.WINDOW_JOIN_RIGHT_END,
                WindowJoinSemanticTestPrograms.WINDOW_AGGREGATE_ON_INNER_WINDOW_JOIN,
                WindowJoinSemanticTestPrograms.WINDOW_AGGREGATE_ON_LEFT_WINDOW_JOIN,
                WindowJoinSemanticTestPrograms.WINDOW_AGGREGATE_ON_RIGHT_WINDOW_JOIN,
                WindowJoinSemanticTestPrograms.WINDOW_AGGREGATE_ON_FULL_WINDOW_JOIN);
    }
}
