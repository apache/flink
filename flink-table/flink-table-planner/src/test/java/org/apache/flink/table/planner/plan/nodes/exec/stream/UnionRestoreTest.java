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

import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.common.UnionTestPrograms;
import org.apache.flink.table.planner.plan.nodes.exec.testutils.RestoreTestBase;
import org.apache.flink.table.test.program.TableTestProgram;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/** Restore tests for {@link StreamExecUnion}. */
public class UnionRestoreTest extends RestoreTestBase {

    private static final ExecNodeMetadata VERSION_ONE_METADATA =
            Arrays.stream(StreamExecUnion.class.getAnnotationsByType(ExecNodeMetadata.class))
                    .filter(annotation -> annotation.version() == 1)
                    .findFirst()
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "Missing stream-exec-union_1 metadata."));

    public UnionRestoreTest() {
        super(StreamExecUnion.class);
    }

    @Override
    public List<TableTestProgram> programs() {
        return Arrays.asList(
                UnionTestPrograms.UNION_TWO_SOURCES,
                UnionTestPrograms.UNION_ALL_TWO_SOURCES,
                UnionTestPrograms.UNION_ALL_WITH_FILTER,
                UnionTestPrograms.UNION_ALL_WITH_UPDATING_INPUT);
    }

    @Override
    protected Map<Integer, List<TableTestProgram>> programsToIgnore() {
        return Map.of(1, List.of(UnionTestPrograms.UNION_ALL_WITH_UPDATING_INPUT));
    }

    @Override
    protected Stream<String> getSavepointPaths(
            TableTestProgram program, ExecNodeMetadata metadata) {
        final Stream<String> currentVersionSavepoints = super.getSavepointPaths(program, metadata);
        // The v1 ignore list also identifies programs without a v1 savepoint fixture.
        if (metadata.version() == 1
                || programsToIgnore().getOrDefault(1, List.of()).contains(program)) {
            return currentVersionSavepoints;
        }
        return Stream.concat(
                currentVersionSavepoints,
                Stream.of(getSavepointPath(program, VERSION_ONE_METADATA, null)));
    }
}
