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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.IntermediateResult;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import javax.annotation.Nullable;

import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Records the end of data event of each task, and allows for checking whether all tasks of a {@link
 * JobGraph} have reached the end of data.
 */
public class VertexEndOfDataListener {
    private final ExecutionGraph executionGraph;

    private final Map<JobVertexID, BitSet> tasksReachedEndOfData;
    private final Set<JobVertexID> releasedDeferredEndOfData = new HashSet<>();

    @Nullable private CompletableFuture<Void> nextTaskExecutionStateUpdate;

    public VertexEndOfDataListener(ExecutionGraph executionGraph) {
        this.executionGraph = executionGraph;
        tasksReachedEndOfData = new HashMap<>();
        for (ExecutionJobVertex vertex : executionGraph.getAllVertices().values()) {
            tasksReachedEndOfData.put(vertex.getJobVertexId(), new BitSet());
        }
    }

    public void recordTaskEndOfData(ExecutionAttemptID executionAttemptID) {
        BitSet subtaskStatus = tasksReachedEndOfData.get(executionAttemptID.getJobVertexId());
        subtaskStatus.set(executionAttemptID.getSubtaskIndex());
    }

    public boolean areAllTasksOfJobVertexEndOfData(JobVertexID jobVertexID) {
        BitSet subtaskStatus = tasksReachedEndOfData.get(jobVertexID);
        return subtaskStatus == null
                || subtaskStatus.cardinality()
                        == executionGraph.getJobVertex(jobVertexID).getParallelism();
    }

    public boolean areAllTasksEndOfData() {
        Iterator<Map.Entry<JobVertexID, BitSet>> iterator =
                tasksReachedEndOfData.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<JobVertexID, BitSet> entry = iterator.next();
            JobVertexID vertex = entry.getKey();
            BitSet status = entry.getValue();
            if (status.cardinality() != executionGraph.getJobVertex(vertex).getParallelism()) {
                return false;
            } else {
                iterator.remove();
            }
        }
        return true;
    }

    /**
     * Whether every task that has not reached end of data only waits for an {@code EndOfData} that
     * an upstream task defers until its final checkpoint completes (see {@link
     * IntermediateResult#isEndOfDataDeferred()}). Those tasks reach end of data only after that
     * checkpoint, so the scheduler triggers it without waiting for them.
     */
    public boolean areRemainingTasksWaitingForDeferredEndOfData() {
        final Set<JobVertexID> waitingVertices = new HashSet<>();
        for (ExecutionJobVertex vertex : executionGraph.getVerticesTopologically()) {
            if (areAllTasksOfJobVertexEndOfData(vertex.getJobVertexId())) {
                continue;
            }
            if (!isWaitingForDeferredEndOfData(vertex, waitingVertices)) {
                return false;
            }
            waitingVertices.add(vertex.getJobVertexId());
        }
        return !waitingVertices.isEmpty();
    }

    /**
     * Records that the checkpoint triggered now releases the deferred {@code EndOfData} of the
     * vertices that have reached end of data, so that each deferral triggers one checkpoint.
     */
    public void releaseDeferredEndOfData() {
        for (ExecutionJobVertex vertex : executionGraph.getVerticesTopologically()) {
            if (isDeferringEndOfData(vertex)
                    && areAllTasksOfJobVertexEndOfData(vertex.getJobVertexId())) {
                releasedDeferredEndOfData.add(vertex.getJobVertexId());
            }
        }
    }

    private boolean isWaitingForDeferredEndOfData(
            ExecutionJobVertex vertex, Set<JobVertexID> waitingVertices) {
        boolean deferred = false;
        for (IntermediateResult input : vertex.getInputs()) {
            final ExecutionJobVertex producer = input.getProducer();
            final JobVertexID producerId = producer.getJobVertexId();
            if (waitingVertices.contains(producerId)) {
                deferred = true;
            } else if (!areAllTasksOfJobVertexEndOfData(producerId)) {
                return false;
            } else if (input.isEndOfDataDeferred()
                    && !releasedDeferredEndOfData.contains(producerId)) {
                deferred = true;
            }
        }
        return deferred;
    }

    /** Returns a future that completes on the next successful task execution state update. */
    public CompletableFuture<Void> getNextTaskExecutionStateUpdate() {
        if (nextTaskExecutionStateUpdate == null) {
            nextTaskExecutionStateUpdate = new CompletableFuture<>();
        }
        return nextTaskExecutionStateUpdate;
    }

    /** Called after a task execution state update succeeded. */
    public void onTaskExecutionStateUpdate() {
        if (nextTaskExecutionStateUpdate != null) {
            final CompletableFuture<Void> update = nextTaskExecutionStateUpdate;
            nextTaskExecutionStateUpdate = null;
            update.complete(null);
        }
    }

    /**
     * Whether to trigger a failed checkpoint after end of data again on the next task execution
     * state update. With a deferred {@code EndOfData}, the scheduler can trigger a checkpoint while
     * upstream tasks finish after their final checkpoint or before downstream tasks run, and such a
     * checkpoint fails.
     */
    public boolean shouldRetryCheckpointAfterEndOfData(@Nullable Throwable failure) {
        return failure != null && hasVertexDeferringEndOfData();
    }

    private boolean hasVertexDeferringEndOfData() {
        for (ExecutionJobVertex vertex : executionGraph.getAllVertices().values()) {
            if (isDeferringEndOfData(vertex)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDeferringEndOfData(ExecutionJobVertex vertex) {
        for (IntermediateResult result : vertex.getProducedDataSets()) {
            if (result.isEndOfDataDeferred()) {
                return true;
            }
        }
        return false;
    }

    public void restoreVertices(Set<ExecutionVertexID> executionVertices) {
        for (ExecutionVertexID executionVertex : executionVertices) {
            JobVertexID jobVertexId = executionVertex.getJobVertexId();
            tasksReachedEndOfData.putIfAbsent(jobVertexId, new BitSet());
            tasksReachedEndOfData.get(jobVertexId).set(executionVertex.getSubtaskIndex(), false);
        }
        // The failover aborted the pending checkpoints, so other vertices need a new one too.
        releasedDeferredEndOfData.clear();
    }
}
