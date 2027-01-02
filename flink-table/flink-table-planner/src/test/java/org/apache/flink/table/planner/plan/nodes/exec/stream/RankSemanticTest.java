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
import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;

import java.util.List;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_ASYNC_STATE_ENABLED;
import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM;

/** Semantic tests for {@link StreamExecRank}. */
public class RankSemanticTest extends SemanticTestBase {

    @Override
    public List<TableTestProgram> programs() {
        return List.of(top1WithUnchangedSortKey(false), top1WithUnchangedSortKey(true));
    }

    private static TableTestProgram top1WithUnchangedSortKey(boolean asyncState) {
        return TableTestProgram.of(
                        "rank-top1-unchanged-sort-key-" + (asyncState ? "async" : "sync"),
                        "updates the top row when only its count changes")
                .setupConfig(TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1)
                .setupConfig(TABLE_EXEC_ASYNC_STATE_ENABLED, asyncState)
                .setupTableSource(
                        SourceTestStep.newBuilder("src")
                                .addSchema("g STRING", "v INT")
                                .producedValues(Row.of("a", 5), Row.of("a", 3), Row.of("b", 1))
                                .build())
                .setupTableSink(
                        SinkTestStep.newBuilder("sink_t")
                                .addSchema("g STRING", "c BIGINT", "m INT")
                                .consumedValues("+I[a, 1, 5]", "-U[a, 1, 5]", "+U[a, 2, 5]")
                                .build())
                .runSql(
                        "INSERT INTO sink_t SELECT g, c, m FROM ("
                                + "SELECT g, c, m, ROW_NUMBER() OVER (ORDER BY m DESC) AS rn "
                                + "FROM (SELECT g, COUNT(*) AS c, MAX(v) AS m FROM src GROUP BY g)) "
                                + "WHERE rn = 1")
                .build();
    }
}
