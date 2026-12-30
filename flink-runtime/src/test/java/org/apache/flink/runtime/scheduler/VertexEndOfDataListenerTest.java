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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.runtime.checkpoint.CheckpointFailureReason;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.TestingDefaultExecutionGraphBuilder;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Collections;
import java.util.concurrent.ScheduledExecutorService;

import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createExecutionAttemptId;
import static org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils.createNoOpVertex;
import static org.apache.flink.runtime.util.JobVertexConnectionUtils.connectNewDataSetAsInput;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link VertexEndOfDataListener}. */
class VertexEndOfDataListenerTest {

    @RegisterExtension
    private static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR_EXTENSION =
            TestingUtils.defaultExecutorExtension();

    private final JobVertex source = createNoOpVertex("source", 2);
    private final JobVertex committer = createNoOpVertex("committer", 2);
    private final JobVertex globalCommitter = createNoOpVertex("global committer", 1);
    private final JobVertex postCommitSink = createNoOpVertex("post-commit sink", 1);

    @BeforeEach
    void connectVertices() {
        connect(source, committer);
        connect(committer, globalCommitter);
        connect(globalCommitter, postCommitSink);
    }

    @Test
    void testRemainingTasksWaitForDeferredEndOfData() throws Exception {
        deferEndOfData(committer);
        final VertexEndOfDataListener listener = createListener();

        recordEndOfData(listener, source);
        listener.recordTaskEndOfData(createExecutionAttemptId(committer.getID(), 0, 0));
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();

        listener.recordTaskEndOfData(createExecutionAttemptId(committer.getID(), 1, 0));
        assertThat(listener.areAllTasksEndOfData()).isFalse();
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();

        recordEndOfData(listener, globalCommitter);
        recordEndOfData(listener, postCommitSink);
        assertThat(listener.areAllTasksEndOfData()).isTrue();
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();
    }

    @Test
    void testRemainingTasksWaitForEndOfDataThatIsNotDeferred() throws Exception {
        final VertexEndOfDataListener listener = createListener();

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);

        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();
    }

    @Test
    void testOtherOutputOfDeferringVertexIsNotDeferred() throws Exception {
        deferEndOfData(committer);
        final JobVertex otherSink = createNoOpVertex("other sink", 1);
        connect(committer, otherSink);
        final VertexEndOfDataListener listener = createListener(otherSink);

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();

        recordEndOfData(listener, otherSink);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
    }

    @Test
    void testOtherTasksHaveNotReachedEndOfData() throws Exception {
        deferEndOfData(committer);
        final JobVertex otherSource = createNoOpVertex("other source", 1);
        final JobVertex otherSink = createNoOpVertex("other sink", 1);
        connect(otherSource, otherSink);
        final VertexEndOfDataListener listener = createListener(otherSource, otherSink);

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);
        recordEndOfData(listener, otherSource);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();

        recordEndOfData(listener, otherSink);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
    }

    @Test
    void testDeferredEndOfDataIsReleasedOnce() throws Exception {
        deferEndOfData(committer);
        globalCommitter.setParallelism(2);
        final VertexEndOfDataListener listener = createListener();

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
        listener.releaseDeferredEndOfData();

        listener.recordTaskEndOfData(createExecutionAttemptId(globalCommitter.getID(), 0, 0));
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();
    }

    @Test
    void testDeferredEndOfDataIsReleasedOncePerVertex() throws Exception {
        deferEndOfData(committer);
        deferEndOfData(globalCommitter);
        final VertexEndOfDataListener listener = createListener();

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
        listener.releaseDeferredEndOfData();

        recordEndOfData(listener, globalCommitter);
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
    }

    @Test
    void testRestoredVertexDefersEndOfDataAgain() throws Exception {
        deferEndOfData(committer);
        final VertexEndOfDataListener listener = createListener();

        recordEndOfData(listener, source);
        recordEndOfData(listener, committer);
        listener.releaseDeferredEndOfData();
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();

        listener.restoreVertices(
                Collections.singleton(new ExecutionVertexID(committer.getID(), 0)));
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isFalse();

        listener.recordTaskEndOfData(createExecutionAttemptId(committer.getID(), 0, 1));
        assertThat(listener.areRemainingTasksWaitingForDeferredEndOfData()).isTrue();
    }

    @Test
    void testRetryFailedCheckpointOnlyWithDeferredEndOfData() throws Exception {
        final CheckpointException failure =
                new CheckpointException(CheckpointFailureReason.TASK_CHECKPOINT_FAILURE);
        assertThat(createListener().shouldRetryCheckpointAfterEndOfData(failure)).isFalse();

        deferEndOfData(committer);
        final VertexEndOfDataListener listener = createListener();
        assertThat(listener.shouldRetryCheckpointAfterEndOfData(failure)).isTrue();
        assertThat(listener.shouldRetryCheckpointAfterEndOfData(null)).isFalse();
    }

    private VertexEndOfDataListener createListener(JobVertex... otherVertices) throws Exception {
        final JobVertex[] vertices = new JobVertex[4 + otherVertices.length];
        vertices[0] = source;
        vertices[1] = committer;
        vertices[2] = globalCommitter;
        vertices[3] = postCommitSink;
        System.arraycopy(otherVertices, 0, vertices, 4, otherVertices.length);
        final ExecutionGraph executionGraph =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(JobGraphTestUtils.streamingJobGraph(vertices))
                        .build(EXECUTOR_EXTENSION.getExecutor());
        return new VertexEndOfDataListener(executionGraph);
    }

    private static void connect(JobVertex upstream, JobVertex downstream) {
        connectNewDataSetAsInput(
                downstream,
                upstream,
                DistributionPattern.ALL_TO_ALL,
                ResultPartitionType.PIPELINED_BOUNDED);
    }

    private static void deferEndOfData(JobVertex vertex) {
        vertex.getProducedDataSets().forEach(dataSet -> dataSet.setEndOfDataDeferred(true));
    }

    private static void recordEndOfData(VertexEndOfDataListener listener, JobVertex vertex) {
        for (int subtask = 0; subtask < vertex.getParallelism(); subtask++) {
            listener.recordTaskEndOfData(createExecutionAttemptId(vertex.getID(), subtask, 0));
        }
    }
}
