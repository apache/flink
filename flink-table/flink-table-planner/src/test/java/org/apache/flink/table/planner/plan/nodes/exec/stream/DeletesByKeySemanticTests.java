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

/** Semantic tests for various {@link StreamExecNode}s and sources producing deletes by key only. */
public class DeletesByKeySemanticTests extends SemanticTestBase {

    @Override
    public List<TableTestProgram> programs() {
        return List.of(
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY,
                DeletesByKeyPrograms.DELETE_BY_KEY_FULL_DELETE,
                DeletesByKeyPrograms.FULL_DELETE_FULL_DELETE,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_PROJECTION,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_METADATA,
                DeletesByKeyPrograms.JOIN_INTO_FULL_DELETES,
                DeletesByKeyPrograms.JOIN_INTO_DELETES_BY_KEY,
                DeletesByKeyPrograms.JOIN_ON_EQUIVALENT_KEY_PROJECTED_AWAY_INTO_DELETES_BY_KEY,
                DeletesByKeyPrograms.JOIN_ON_FILTER_EQUIVALENT_KEY_INTO_DELETES_BY_KEY,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_EXPRESSION,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_EXPRESSION_AND_FILTER,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_SHARED_NON_KEY_VALUE,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_MEMOIZED_NON_KEY_VALUE,
                DeletesByKeyPrograms.DELETE_BY_KEY_DELETE_BY_KEY_WITH_DUPLICATE_KEY,
                DeletesByKeyPrograms.DELETE_BY_KEY_ASYNC_CALC_FALLS_BACK_TO_FULL_DELETE);
    }
}
