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

import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/** {@link TableTestProgram} definitions for testing {@link StreamExecChangelogFilter}. */
public class ChangelogFilterTestPrograms {

    public static final TableTestProgram DROP_RETRACTIONS =
            TableTestProgram.of(
                            "changelog-filter-drop-retractions",
                            "drops the deletes of an upsert source below TO_APPEND")
                    .setupTableSource(
                            SourceTestStep.newBuilder("source_t")
                                    .addSchema("id INT PRIMARY KEY NOT ENFORCED", "name STRING")
                                    .addOption("changelog-mode", "I,UA,D")
                                    .addOption("source.produces-delete-by-key", "true")
                                    .producedBeforeRestore(
                                            Row.ofKind(RowKind.INSERT, 1, "a"),
                                            Row.ofKind(RowKind.UPDATE_AFTER, 1, "b"))
                                    .producedAfterRestore(
                                            Row.ofKind(RowKind.DELETE, 1, null),
                                            Row.ofKind(RowKind.INSERT, 2, "c"))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema("name STRING")
                                    .consumedBeforeRestore("+I[a]", "+I[b]")
                                    .consumedAfterRestore("+I[c]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t "
                                    + "WITH names AS (SELECT name FROM source_t) "
                                    + "SELECT * FROM TO_APPEND(input => TABLE names)")
                    .build();
}
