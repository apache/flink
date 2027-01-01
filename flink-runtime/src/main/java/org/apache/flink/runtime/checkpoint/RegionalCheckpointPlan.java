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

import org.apache.flink.api.common.state.RegionalCheckpointInfo;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingPipelinedRegion;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.util.concurrent.FutureUtils;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * The cut of a single regional checkpoint. Calculated under the checkpoint coordinator lock, only
 * after the task responses are known. No pending state is replaced until all corrections succeed.
 */
final class RegionalCheckpointPlan {

    private final long fallbackId;
    private final Map<ExecutionVertex, TaskStateSnapshot> replacements = new HashMap<>();
    private final Map<OperatorID, Set<Integer>> fallbackSubtasks = new HashMap<>();
    private final Map<Long, Set<String>> references = new HashMap<>();
    private final Map<OperatorID, CompletableFuture<byte[]>> corrections = new HashMap<>();

    private RegionalCheckpointPlan(long fallbackId) {
        this.fallbackId = fallbackId;
    }

    @Nullable
    static RegionalCheckpointPlan create(
            SchedulingTopology topology,
            PendingCheckpoint pending,
            Set<ExecutionAttemptID> declined,
            CompletedCheckpoint previous,
            double maxFailureRatio) {
        Set<SchedulingPipelinedRegion> regions = new HashSet<>();
        Set<SchedulingPipelinedRegion> failed = new HashSet<>();
        for (Execution task : pending.getCheckpointPlan().getTasksToWaitFor()) {
            ExecutionVertex vertex = task.getVertex();
            if (vertex.getParallelSubtaskIndex() == 0 && !hasOnlyPipelinedPointwiseInputs(vertex)) {
                return null;
            }
            SchedulingPipelinedRegion region =
                    topology.getPipelinedRegionOfVertex(task.getVertex().getID());
            regions.add(region);
            if (declined.contains(task.getAttemptId())) {
                failed.add(region);
            }
        }
        if (failed.isEmpty()
                || failed.size() == regions.size()
                || (double) failed.size() / regions.size() > maxFailureRatio) {
            return null;
        }
        RegionalCheckpointPlan plan = new RegionalCheckpointPlan(previous.getCheckpointID());
        for (Execution task : pending.getCheckpointPlan().getTasksToWaitFor()) {
            ExecutionVertex vertex = task.getVertex();
            if (failed.contains(topology.getPipelinedRegionOfVertex(vertex.getID()))) {
                plan.addFallback(vertex, previous.getOperatorStates());
            }
        }
        return plan;
    }

    private static boolean hasOnlyPipelinedPointwiseInputs(ExecutionVertex vertex) {
        for (JobEdge edge : vertex.getJobVertex().getJobVertex().getInputs()) {
            if (edge.getDistributionPattern() != DistributionPattern.POINTWISE
                    || !edge.getSource()
                            .getResultType()
                            .isPipelinedOrPipelinedBoundedResultPartition()) {
                return false;
            }
        }
        return true;
    }

    private void addFallback(ExecutionVertex vertex, Map<OperatorID, OperatorState> previous) {
        int index = vertex.getParallelSubtaskIndex();
        TaskStateSnapshot snapshot = new TaskStateSnapshot();
        for (OperatorIDPair pair : vertex.getJobVertex().getOperatorIDs()) {
            OperatorID id = pair.getGeneratedOperatorID();
            OperatorState state = previous.get(id);
            checkState(
                    state != null
                            && !state.isFullyFinished()
                            && state.getParallelism() == vertex.getTotalNumberOfParallelSubtasks()
                            && state.getMaxParallelism() == vertex.getMaxParallelism(),
                    "Cannot reuse state for operator %s after reconfiguration.",
                    id);
            OperatorSubtaskState old = state.getState(index);
            checkState(old == null || !old.isFinished(), "Cannot reuse finished operator %s.", id);

            // A missing subtask of a known operator was stateless at the previous checkpoint.
            // It must still replace any state acknowledged by that subtask in the current one.
            long origin = old == null ? fallbackId : old.getRefCheckpointId().orElse(fallbackId);
            OperatorSubtaskState.Builder builder =
                    old == null ? OperatorSubtaskState.builder() : old.toBuilder();
            snapshot.putSubtaskStateByOperatorID(id, builder.setRefCheckpointId(origin).build());
            fallbackSubtasks.computeIfAbsent(id, ignored -> new HashSet<>()).add(index);
            references
                    .computeIfAbsent(origin, ignored -> new HashSet<>())
                    .add(id.toHexString() + "#" + index);
        }
        replacements.put(vertex, snapshot);
    }

    CompletableFuture<Void> correctCoordinators(
            long checkpointId, Collection<OperatorCoordinatorCheckpointContext> coordinators)
            throws Exception {
        for (OperatorCoordinatorCheckpointContext context : coordinators) {
            checkState(
                    !isFallback(context.operatorId()) || context.supportsRegionCheckpoint(),
                    "Operator coordinator %s does not support regional checkpoints.",
                    context.operatorId());
        }
        for (OperatorCoordinatorCheckpointContext context : coordinators) {
            Set<Integer> subtasks = fallbackSubtasks.get(context.operatorId());
            if (subtasks != null) {
                CompletableFuture<byte[]> bytes = new CompletableFuture<>();
                corrections.put(context.operatorId(), bytes);
                context.checkpointCoordinatorForRegionFallback(
                        checkpointId, fallbackId, Set.copyOf(subtasks), bytes);
            }
        }
        return FutureUtils.waitForAll(corrections.values());
    }

    void applyCorrections(Map<OperatorID, OperatorState> states) {
        corrections.forEach(
                (id, bytes) ->
                        states.get(id)
                                .overwriteCoordinatorState(
                                        new ByteStreamStateHandle(id.toString(), bytes.join())));
    }

    Map<ExecutionVertex, TaskStateSnapshot> getReplacements() {
        return replacements;
    }

    boolean isFallback(OperatorID operatorId) {
        return fallbackSubtasks.containsKey(operatorId);
    }

    boolean isFallback(ExecutionVertex vertex) {
        return replacements.containsKey(vertex);
    }

    long getFallbackId() {
        return fallbackId;
    }

    RegionalCheckpointInfo getInfo() {
        return new RegionalCheckpointInfo(references);
    }
}
