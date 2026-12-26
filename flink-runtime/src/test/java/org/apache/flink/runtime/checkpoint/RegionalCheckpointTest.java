/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.DataInputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises decline, completion, retention and restore through the checkpoint coordinator. */
class RegionalCheckpointTest extends RegionalCheckpointTestFixture {

    @Test
    void aDeclineReplacesTheWholeRegionIncludingEarlierAcknowledgements() throws Exception {
        start();
        assertThat(graph.getSchedulingTopology().getAllPipelinedRegions()).hasSize(2);
        CompletedCheckpoint previous = global();
        CompletedCheckpoint current = completed(failFirstRegion());
        for (JobVertexID id : List.of(source, sink)) {
            assertThat(state(current, id, 0).getRefCheckpointId())
                    .hasValue(previous.getCheckpointID());
            assertThat(data(state(current, id, 0))).containsExactly(1, 0);
            assertThat(state(current, id, 1).getRefCheckpointId()).isEmpty();
            assertThat(data(state(current, id, 1))).containsExactly(2, 1);
        }
        assertThat(current.getStatistic().getNumberOfAcknowledgedSubtasks()).isEqualTo(4);
        assertThat(coordinator.getSuccessfulCheckpoints()).containsExactly(previous, current);
    }

    @Test
    void duplicateDeclineAndLateAcknowledgementCannotTurnFallbackIntoGlobalCompletion()
            throws Exception {
        start();
        global();
        PendingCheckpoint pending = trigger();
        decline(pending, sink, 0);
        decline(pending, sink, 0);
        acknowledge(pending, sink, 0);
        acknowledge(pending, source, 0);
        acknowledge(pending, source, 1);
        assertThat(pending.getCompletionFuture()).isNotDone();
        acknowledge(pending, sink, 1);
        assertThat(data(state(completed(pending), sink, 0))).containsExactly(1, 0);
    }

    @Test
    void requiresSuccessfulGlobalBeforeReusingStateAgainAfterLimit() throws Exception {
        start();
        global();
        completed(failFirstRegion());
        CompletedCheckpoint second = completed(failFirstRegion());
        assertThat(data(state(second, source, 0))).containsExactly(1, 0);
        assertThat(failFirstRegion().getCompletionFuture()).isCompletedExceptionally();
        assertThat(failFirstRegion().getCompletionFuture()).isCompletedExceptionally();
        CompletedCheckpoint fresh = global();
        assertThat(coordinator.getSuccessfulCheckpoints()).containsExactly(fresh);
        assertThat(state(completed(failFirstRegion()), sink, 0).getRefCheckpointId())
                .hasValue(fresh.getCheckpointID());
    }

    @Test
    void allToAllFormsOneRegionAndCannotFallBack() throws Exception {
        start(DistributionPattern.ALL_TO_ALL);
        assertThat(graph.getSchedulingTopology().getAllPipelinedRegions()).hasSize(1);
        global();
        assertThat(failFirstRegion().getCompletionFuture()).isCompletedExceptionally();
    }

    @Test
    void abortsWhenMissingHistory() throws Exception {
        start();
        PendingCheckpoint first = trigger();
        decline(first, sink, 0);
        assertThat(first.getCompletionFuture()).isCompletedExceptionally();
    }

    @Test
    void abortsWhenMoreRegionsThanAllowedDecline() throws Exception {
        config.setRegionalMaxFailureRatio(0.49);
        start();
        global();
        assertThat(failFirstRegion().getCompletionFuture()).isCompletedExceptionally();
    }

    @Test
    void disabledModeStillAbortsOnFirstDecline() throws Exception {
        config.setRegionalCheckpointEnabled(false);
        start();
        global();
        PendingCheckpoint pending = trigger();
        decline(pending, sink, 0);
        assertThat(pending.getCompletionFuture()).isCompletedExceptionally();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void restoresBothEpochsFromSingleMetadataFileAfterRescalingOrConnectingRegions(int parallelism)
            throws Exception {
        start();
        global();
        CompletedCheckpoint current = completed(failFirstRegion());

        Map<OperatorID, OperatorState> restored = new HashMap<>();
        try (DataInputStream in =
                new DataInputStream(current.getMetadataHandle().openInputStream())) {
            CheckpointMetadata metadata =
                    Checkpoints.loadCheckpointMetadata(
                            in, getClass().getClassLoader(), current.getExternalPointer());
            metadata.getOperatorStates()
                    .forEach(state -> restored.put(state.getOperatorID(), state));
        }
        DistributionPattern pattern =
                parallelism == 2 ? DistributionPattern.ALL_TO_ALL : DistributionPattern.POINTWISE;
        ExecutionGraph next = createGraph(parallelism, pattern);
        assertThat(next.getSchedulingTopology().getAllPipelinedRegions())
                .hasSize(parallelism == 2 ? 1 : parallelism);

        new StateAssignmentOperation(
                        current.getCheckpointID(),
                        new HashSet<>(next.getAllVertices().values()),
                        restored,
                        false,
                        false)
                .assignStates();
        for (JobVertexID id : List.of(source, sink)) {
            List<byte[]> contents = new ArrayList<>();
            for (ExecutionVertex task : next.getJobVertex(id).getTaskVertices()) {
                JobManagerTaskRestore restore = task.getCurrentExecutionAttempt().getTaskRestore();
                if (restore != null) {
                    OperatorSubtaskState state =
                            restore.getTaskStateSnapshot()
                                    .getSubtaskStateByOperatorID(OperatorID.fromJobVertexID(id));
                    for (OperatorStateHandle handle : state.getManagedOperatorState()) {
                        assertThat(handle.getStateNameToPartitionOffsets())
                                .containsOnlyKeys("partition");
                        contents.add(
                                ((ByteStreamStateHandle) handle.getDelegateStateHandle())
                                        .getData());
                    }
                }
            }
            assertThat(contents).containsExactlyInAnyOrder(new byte[] {1, 0}, new byte[] {2, 1});
        }
    }
}
