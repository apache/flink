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

import org.apache.flink.runtime.checkpoint.CheckpointCoordinatorTestingUtils.CheckpointCoordinatorBuilder;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.tasks.CheckpointCoordinatorConfiguration.CheckpointCoordinatorConfigurationBuilder;
import org.apache.flink.runtime.messages.checkpoint.AcknowledgeCheckpoint;
import org.apache.flink.runtime.messages.checkpoint.DeclineCheckpoint;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;
import org.apache.flink.util.concurrent.ManuallyTriggeredScheduledExecutor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

import static org.apache.flink.runtime.util.JobVertexConnectionUtils.connectNewDataSetAsInput;
import static org.assertj.core.api.Assertions.assertThat;

/** Two pipelined regions, each containing one source and its downstream task. */
abstract class RegionalCheckpointTestFixture {
    @RegisterExtension
    static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR =
            TestingUtils.defaultExecutorExtension();

    final JobVertexID source = new JobVertexID();
    final JobVertexID sink = new JobVertexID();
    final ManuallyTriggeredScheduledExecutor timer = new ManuallyTriggeredScheduledExecutor();
    final CheckpointCoordinatorConfigurationBuilder config =
            new CheckpointCoordinatorConfigurationBuilder()
                    .setCheckpointTimeout(60_000L)
                    .setRegionalCheckpointEnabled(true)
                    .setRegionalMaxFailureRatio(0.5)
                    .setRegionalMaxConsecutiveFailures(2);
    final CheckpointCoordinatorBuilder builder = new CheckpointCoordinatorBuilder();
    ExecutionGraph graph;
    CheckpointCoordinator coordinator;

    void start(OperatorCoordinatorCheckpointContext... contexts) throws Exception {
        start(DistributionPattern.POINTWISE, contexts);
    }

    void start(DistributionPattern pattern, OperatorCoordinatorCheckpointContext... contexts)
            throws Exception {
        graph = createGraph(2, pattern);
        graph.transitionToRunning();
        for (ExecutionVertex ev : graph.getAllExecutionVertices()) {
            ev.getCurrentExecutionAttempt().transitionState(ExecutionState.RUNNING);
        }
        coordinator =
                builder.setTimer(timer)
                        .setCheckpointCoordinatorConfiguration(config.build())
                        .setCoordinatorsToCheckpoint(List.of(contexts))
                        .build(graph);
        coordinator.startCheckpointScheduler();
    }

    @AfterEach
    void closeCoordinator() throws Exception {
        if (coordinator != null) {
            coordinator.shutdown();
        }
    }

    ExecutionGraph createGraph(int parallelism, DistributionPattern pattern) throws Exception {
        JobVertex input = vertex(source, parallelism);
        JobVertex output = vertex(sink, parallelism);
        connectNewDataSetAsInput(output, input, pattern, ResultPartitionType.PIPELINED);
        return ExecutionGraphTestUtils.createExecutionGraph(EXECUTOR.getExecutor(), input, output);
    }

    private static JobVertex vertex(JobVertexID id, int parallelism) {
        // Use identical display names to catch accidental use of names as identities.
        JobVertex vertex = new JobVertex("operator", id);
        vertex.setInvokableClass(NoOpInvokable.class);
        vertex.setParallelism(parallelism);
        vertex.setMaxParallelism(128);
        return vertex;
    }

    PendingCheckpoint trigger() {
        coordinator.triggerCheckpoint(false);
        timer.triggerAll();
        assertThat(coordinator.getPendingCheckpoints()).hasSize(1);
        return coordinator.getPendingCheckpoints().values().iterator().next();
    }

    CompletedCheckpoint global() throws Exception {
        PendingCheckpoint checkpoint = trigger();
        acknowledge(checkpoint, source, 0);
        acknowledge(checkpoint, source, 1);
        acknowledge(checkpoint, sink, 0);
        acknowledge(checkpoint, sink, 1);
        return completed(checkpoint);
    }

    PendingCheckpoint failFirstRegion() throws Exception {
        PendingCheckpoint checkpoint = trigger();
        acknowledge(checkpoint, source, 0);
        decline(checkpoint, sink, 0);
        acknowledge(checkpoint, source, 1);
        acknowledge(checkpoint, sink, 1);
        return checkpoint;
    }

    CompletedCheckpoint completed(PendingCheckpoint pending) {
        timer.triggerAll();
        assertThat(pending.getCompletionFuture()).isCompleted();
        return pending.getCompletionFuture().join();
    }

    void acknowledge(PendingCheckpoint checkpoint, JobVertexID id, int subtask) throws Exception {
        long checkpointId = checkpoint.getCheckpointID();
        OperatorID operator = OperatorID.fromJobVertexID(id);
        OperatorStateHandle.StateMetaInfo partition =
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0L}, OperatorStateHandle.Mode.SPLIT_DISTRIBUTE);
        ByteStreamStateHandle data =
                new ByteStreamStateHandle(
                        id + "-" + subtask + "-" + checkpointId,
                        new byte[] {(byte) checkpointId, (byte) subtask});
        OperatorSubtaskState state =
                OperatorSubtaskState.builder()
                        .setManagedOperatorState(
                                new OperatorStreamStateHandle(Map.of("partition", partition), data))
                        .build();
        acknowledge(checkpoint, id, subtask, new TaskStateSnapshot(Map.of(operator, state)));
    }

    void acknowledge(
            PendingCheckpoint checkpoint, JobVertexID id, int subtask, TaskStateSnapshot snapshot)
            throws Exception {
        coordinator.receiveAcknowledgeMessage(
                new AcknowledgeCheckpoint(
                        graph.getJobID(),
                        graph.getJobVertex(id)
                                .getTaskVertices()[subtask]
                                .getCurrentExecutionAttempt()
                                .getAttemptId(),
                        checkpoint.getCheckpointID(),
                        new CheckpointMetrics(),
                        snapshot),
                "test");
        timer.triggerAll();
    }

    void decline(PendingCheckpoint checkpoint, JobVertexID id, int subtask) {
        coordinator.receiveDeclineMessage(
                new DeclineCheckpoint(
                        graph.getJobID(),
                        graph.getJobVertex(id)
                                .getTaskVertices()[subtask]
                                .getCurrentExecutionAttempt()
                                .getAttemptId(),
                        checkpoint.getCheckpointID(),
                        new CheckpointException(CheckpointFailureReason.CHECKPOINT_DECLINED)),
                "test");
        timer.triggerAll();
    }

    static OperatorSubtaskState state(CompletedCheckpoint checkpoint, JobVertexID id, int subtask) {
        return checkpoint.getOperatorStates().get(OperatorID.fromJobVertexID(id)).getState(subtask);
    }

    static byte[] data(OperatorSubtaskState subtask) {
        return ((ByteStreamStateHandle)
                        subtask.getManagedOperatorState()
                                .iterator()
                                .next()
                                .getDelegateStateHandle())
                .getData();
    }
}
