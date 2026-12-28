/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptor.InflightDataGateOrPartitionRescalingDescriptor;
import org.apache.flink.runtime.client.JobExecutionException;
import org.apache.flink.runtime.executiongraph.Execution;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraphTestUtils;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.TestingDefaultExecutionGraphBuilder;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.OperatorInstanceID;
import org.apache.flink.runtime.state.InputChannelStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.OutputStateHandle;
import org.apache.flink.runtime.state.ResultSubpartitionStateHandle;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.runtime.testtasks.NoOpInvokable;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;

import org.apache.flink.shaded.guava33.com.google.common.collect.Iterables;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.Arrays.asList;
import static java.util.Collections.emptySet;
import static java.util.Collections.singletonList;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptor.InflightDataGateOrPartitionRescalingDescriptor.MappingType.RESCALING;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptorUtil.array;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptorUtil.mappings;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptorUtil.rescalingDescriptor;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptorUtil.set;
import static org.apache.flink.runtime.checkpoint.InflightDataRescalingDescriptorUtil.to;
import static org.apache.flink.runtime.checkpoint.StateHandleDummyUtil.createNewInputChannelStateHandle;
import static org.apache.flink.runtime.checkpoint.StateHandleDummyUtil.createNewKeyedStateHandle;
import static org.apache.flink.runtime.checkpoint.StateHandleDummyUtil.createNewOperatorStateHandle;
import static org.apache.flink.runtime.checkpoint.StateHandleDummyUtil.createNewResultSubpartitionStateHandle;
import static org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper.ARBITRARY;
import static org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper.FULL;
import static org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper.RANGE;
import static org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper.ROUND_ROBIN;
import static org.apache.flink.runtime.util.JobVertexConnectionUtils.connectNewDataSetAsInput;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests to verify state assignment operation. */
class StateAssignmentOperationTest {

    @RegisterExtension
    private static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR_EXTENSION =
            TestingUtils.defaultExecutorExtension();

    private static final int MAX_P = 256;

    @Test
    void testRepartitionSplitDistributeStates() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(1);
        metaInfoMap1.put(
                "t-1",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 10}, OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[30]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap2 = new HashMap<>(1);
        metaInfoMap2.put(
                "t-2",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 15}, OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
        OperatorStateHandle osh2 =
                new OperatorStreamStateHandle(
                        metaInfoMap2, new ByteStreamStateHandle("test2", new byte[40]));
        operatorState.putState(
                1, OperatorSubtaskState.builder().setManagedOperatorState(osh2).build());

        verifyOneKindPartitionableStateRescale(operatorState, operatorID);
    }

    @Test
    void testRepartitionUnionState() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(2);
        metaInfoMap1.put(
                "t-3",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0}, OperatorStateHandle.Mode.UNION));
        metaInfoMap1.put(
                "t-4",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {22, 44}, OperatorStateHandle.Mode.UNION));
        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[50]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap2 = new HashMap<>(1);
        metaInfoMap2.put(
                "t-3",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0}, OperatorStateHandle.Mode.UNION));
        OperatorStateHandle osh2 =
                new OperatorStreamStateHandle(
                        metaInfoMap2, new ByteStreamStateHandle("test2", new byte[20]));
        operatorState.putState(
                1, OperatorSubtaskState.builder().setManagedOperatorState(osh2).build());

        verifyOneKindPartitionableStateRescale(operatorState, operatorID);
    }

    @Test
    public void testPartiallyReported() {
        RoundRobinOperatorStateRepartitioner.StateEntry stateEntry =
                new RoundRobinOperatorStateRepartitioner.StateEntry(0, 5);
        stateEntry.addEntry(0, null);
        stateEntry.addEntry(1, null);
        stateEntry.addEntry(3, null);

        // assert partially report
        Assertions.assertTrue(stateEntry.isPartiallyReported());

        // assert fully report
        stateEntry.addEntry(2, null);
        stateEntry.addEntry(4, null);
        Assertions.assertFalse(stateEntry.isPartiallyReported());
    }

    @Test
    void testRepartitionBroadcastState() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(2);
        metaInfoMap1.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 10, 20}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap1.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {30, 40, 50}, OperatorStateHandle.Mode.BROADCAST));
        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[60]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap2 = new HashMap<>(2);
        metaInfoMap2.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 10, 20}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap2.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {30, 40, 50}, OperatorStateHandle.Mode.BROADCAST));
        OperatorStateHandle osh2 =
                new OperatorStreamStateHandle(
                        metaInfoMap2, new ByteStreamStateHandle("test2", new byte[60]));
        operatorState.putState(
                1, OperatorSubtaskState.builder().setManagedOperatorState(osh2).build());

        verifyOneKindPartitionableStateRescale(operatorState, operatorID);
    }

    @Test
    void testRepartitionBroadcastStateWithNullSubtaskState() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        // Only the subtask 0 reports the states.
        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(2);
        metaInfoMap1.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 10, 20}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap1.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {30, 40, 50}, OperatorStateHandle.Mode.BROADCAST));
        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[60]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        verifyOneKindPartitionableStateRescale(operatorState, operatorID);
    }

    @Test
    void testRepartitionBroadcastStateWithEmptySubtaskState() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        // Only the subtask 0 reports the states.
        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(2);
        metaInfoMap1.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0, 10, 20}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap1.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {30, 40, 50}, OperatorStateHandle.Mode.BROADCAST));
        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[60]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        // The subtask 1 report an empty snapshot.
        operatorState.putState(1, OperatorSubtaskState.builder().build());

        verifyOneKindPartitionableStateRescale(operatorState, operatorID);
    }

    /** Verify repartition logic on partitionable states with all modes. */
    @Test
    void testReDistributeCombinedPartitionableStates() {
        OperatorID operatorID = new OperatorID();
        OperatorState operatorState = new OperatorState(null, null, operatorID, 2, 4);

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap1 = new HashMap<>(6);
        metaInfoMap1.put(
                "t-1",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0}, OperatorStateHandle.Mode.UNION));
        metaInfoMap1.put(
                "t-2",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {22, 44}, OperatorStateHandle.Mode.UNION));
        metaInfoMap1.put(
                "t-3",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {52, 63}, OperatorStateHandle.Mode.SPLIT_DISTRIBUTE));
        metaInfoMap1.put(
                "t-4",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {67, 74, 75}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap1.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {77, 88, 92}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap1.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {101, 123, 127}, OperatorStateHandle.Mode.BROADCAST));

        OperatorStateHandle osh1 =
                new OperatorStreamStateHandle(
                        metaInfoMap1, new ByteStreamStateHandle("test1", new byte[130]));
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedOperatorState(osh1).build());

        Map<String, OperatorStateHandle.StateMetaInfo> metaInfoMap2 = new HashMap<>(3);
        metaInfoMap2.put(
                "t-1",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {0}, OperatorStateHandle.Mode.UNION));
        metaInfoMap2.put(
                "t-4",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {20, 27, 28}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap2.put(
                "t-5",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {30, 44, 48}, OperatorStateHandle.Mode.BROADCAST));
        metaInfoMap2.put(
                "t-6",
                new OperatorStateHandle.StateMetaInfo(
                        new long[] {57, 79, 83}, OperatorStateHandle.Mode.BROADCAST));

        OperatorStateHandle osh2 =
                new OperatorStreamStateHandle(
                        metaInfoMap2, new ByteStreamStateHandle("test2", new byte[86]));
        operatorState.putState(
                1, OperatorSubtaskState.builder().setManagedOperatorState(osh2).build());

        // rescale up case, parallelism 2 --> 3
        verifyCombinedPartitionableStateRescale(operatorState, operatorID, 2, 3);

        // rescale down case, parallelism 2 --> 1
        verifyCombinedPartitionableStateRescale(operatorState, operatorID, 2, 1);

        // not rescale
        verifyCombinedPartitionableStateRescale(operatorState, operatorID, 2, 2);
    }

    // ------------------------------------------------------------------------

    /**
     * Verify that after repartition states, state of different modes works as expected and collect
     * the information of state-name -> how many operator stat handles would be used for new
     * sub-tasks to initialize in total.
     */
    private void verifyAndCollectStateInfo(
            OperatorState operatorState,
            OperatorID operatorID,
            int oldParallelism,
            int newParallelism,
            Map<String, Integer> stateInfoCounts) {
        final Map<OperatorInstanceID, List<OperatorStateHandle>> newManagedOperatorStates =
                new HashMap<>();
        StateAssignmentOperation.reDistributePartitionableStates(
                Collections.singletonMap(operatorID, operatorState),
                newParallelism,
                OperatorSubtaskState::getManagedOperatorState,
                RoundRobinOperatorStateRepartitioner.INSTANCE,
                newManagedOperatorStates);

        // Verify the repartitioned managed operator states per sub-task.
        for (List<OperatorStateHandle> operatorStateHandles : newManagedOperatorStates.values()) {

            final EnumMap<OperatorStateHandle.Mode, Map<String, Integer>> stateModeOffsets =
                    new EnumMap<>(OperatorStateHandle.Mode.class);
            for (OperatorStateHandle.Mode mode : OperatorStateHandle.Mode.values()) {
                stateModeOffsets.put(mode, new HashMap<>());
            }

            for (OperatorStateHandle operatorStateHandle : operatorStateHandles) {
                for (Map.Entry<String, OperatorStateHandle.StateMetaInfo> stateNameToMetaInfo :
                        operatorStateHandle.getStateNameToPartitionOffsets().entrySet()) {

                    String stateName = stateNameToMetaInfo.getKey();
                    stateInfoCounts.merge(stateName, 1, Integer::sum);

                    OperatorStateHandle.StateMetaInfo stateMetaInfo =
                            stateNameToMetaInfo.getValue();

                    stateModeOffsets
                            .get(stateMetaInfo.getDistributionMode())
                            .merge(stateName, stateMetaInfo.getOffsets().length, Integer::sum);
                }
            }

            for (Map.Entry<OperatorStateHandle.Mode, Map<String, Integer>> modeMapEntry :
                    stateModeOffsets.entrySet()) {

                OperatorStateHandle.Mode mode = modeMapEntry.getKey();
                Map<String, Integer> stateOffsets = modeMapEntry.getValue();
                if (OperatorStateHandle.Mode.SPLIT_DISTRIBUTE.equals(mode)) {
                    if (oldParallelism < newParallelism) {
                        // SPLIT_DISTRIBUTE: when rescale up, split the state and re-distribute it
                        // -> each one will go to one task
                        stateOffsets.values().forEach(length -> assertThat((int) length).isOne());
                    } else {
                        // SPLIT_DISTRIBUTE: when rescale down to 1 or not rescale, not
                        // re-distribute them.
                        stateOffsets
                                .values()
                                .forEach(length -> assertThat((int) length).isEqualTo(2));
                    }
                } else if (OperatorStateHandle.Mode.UNION.equals(mode)) {
                    // UNION: all to all
                    stateOffsets.values().forEach(length -> assertThat((int) length).isEqualTo(2));
                } else {
                    // BROADCAST: so all to all
                    stateOffsets.values().forEach(length -> assertThat((int) length).isEqualTo(3));
                }
            }
        }
    }

    private void verifyOneKindPartitionableStateRescale(
            OperatorState operatorState, OperatorID operatorID) {
        // rescale up case, parallelism 2 --> 3
        verifyOneKindPartitionableStateRescale(operatorState, operatorID, 2, 3);

        // rescale down case, parallelism 2 --> 1
        verifyOneKindPartitionableStateRescale(operatorState, operatorID, 2, 1);

        // not rescale
        verifyOneKindPartitionableStateRescale(operatorState, operatorID, 2, 2);
    }

    private void verifyOneKindPartitionableStateRescale(
            OperatorState operatorState,
            OperatorID operatorID,
            int oldParallelism,
            int newParallelism) {

        final Map<String, Integer> stateInfoCounts = new HashMap<>();

        verifyAndCollectStateInfo(
                operatorState, operatorID, oldParallelism, newParallelism, stateInfoCounts);

        assertThat(stateInfoCounts).hasSize(2);

        // t-1 and t-2 are SPLIT_DISTRIBUTE state, when rescale up, they will be split to
        // re-distribute.
        if (stateInfoCounts.containsKey("t-1")) {
            if (oldParallelism < newParallelism) {
                assertThat(stateInfoCounts.get("t-1").intValue()).isEqualTo(2);
                assertThat(stateInfoCounts.get("t-2").intValue()).isEqualTo(2);
            } else {
                assertThat(stateInfoCounts.get("t-1").intValue()).isOne();
                assertThat(stateInfoCounts.get("t-2").intValue()).isOne();
            }
        }

        // t-3 and t-4 are UNION state.
        if (stateInfoCounts.containsKey("t-3")) {
            // original two sub-tasks both contain one "t-3" state
            assertThat(stateInfoCounts.get("t-3").intValue()).isEqualTo(2 * newParallelism);
            // only one original sub-task contains one "t-4" state
            assertThat(stateInfoCounts.get("t-4").intValue()).isEqualTo(newParallelism);
        }

        // t-5 and t-6 are BROADCAST state.
        if (stateInfoCounts.containsKey("t-5")) {
            assertThat(stateInfoCounts.get("t-5").intValue()).isEqualTo(newParallelism);
            assertThat(stateInfoCounts.get("t-6").intValue()).isEqualTo(newParallelism);
        }
    }

    private void verifyCombinedPartitionableStateRescale(
            OperatorState operatorState,
            OperatorID operatorID,
            int oldParallelism,
            int newParallelism) {

        final Map<String, Integer> stateInfoCounts = new HashMap<>();

        verifyAndCollectStateInfo(
                operatorState, operatorID, oldParallelism, newParallelism, stateInfoCounts);

        assertThat(stateInfoCounts.size()).isEqualTo(6);
        // t-1 is UNION state and original two sub-tasks both contains one.
        assertThat(stateInfoCounts.get("t-1").intValue()).isEqualTo(2 * newParallelism);
        assertThat(stateInfoCounts.get("t-2").intValue()).isEqualTo(newParallelism);

        // t-3 is SPLIT_DISTRIBUTE state, when rescale up, they will be split to re-distribute.
        if (oldParallelism < newParallelism) {
            assertThat(stateInfoCounts.get("t-3").intValue()).isEqualTo(2);
        } else {
            assertThat(stateInfoCounts.get("t-3").intValue()).isOne();
        }
        assertThat(stateInfoCounts.get("t-4").intValue()).isEqualTo(newParallelism);
        assertThat(stateInfoCounts.get("t-5").intValue()).isEqualTo(newParallelism);
        assertThat(stateInfoCounts.get("t-6").intValue()).isEqualTo(newParallelism);
    }

    /** Check that channel and operator states are assigned to the same tasks on recovery. */
    @Test
    void testChannelStateAssignmentStability() throws JobException, JobExecutionException {
        int numOperators = 10; // note: each operator is places into a separate vertex
        int numSubTasks = 100;

        List<OperatorID> operatorIds = buildOperatorIds(numOperators);
        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, numSubTasks, RANGE, ROUND_ROBIN);
        Map<OperatorID, OperatorState> states = buildOperatorStates(operatorIds, numSubTasks);

        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        for (OperatorID operatorId : operatorIds) {
            for (int subtaskIdx = 0; subtaskIdx < numSubTasks; subtaskIdx++) {
                assertThat(getAssignedState(vertices.get(operatorId), operatorId, subtaskIdx))
                        .isEqualTo(states.get(operatorId).getState(subtaskIdx));
            }
        }
    }

    @Test
    void testChannelStateAssignmentDownscalingTwoDifferentGates()
            throws JobException, JobExecutionException {
        JobVertex upstream1 = createJobVertex(new OperatorID(), 2);
        JobVertex upstream2 = createJobVertex(new OperatorID(), 2);
        JobVertex downstream = createJobVertex(new OperatorID(), 2);
        List<OperatorID> operatorIds =
                Stream.of(upstream1, upstream2, downstream)
                        .map(v -> v.getOperatorIDs().get(0).getGeneratedOperatorID())
                        .collect(Collectors.toList());
        Map<OperatorID, OperatorState> states = buildOperatorStatesForTwoGates(operatorIds, 3);

        connectVertices(upstream1, downstream, ARBITRARY, RANGE);
        connectVertices(upstream2, downstream, ROUND_ROBIN, ROUND_ROBIN);

        Map<OperatorID, ExecutionJobVertex> vertices =
                toExecutionVertices(upstream1, upstream2, downstream);

        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 0)
                                .getInputRescalingDescriptor())
                .isEqualTo(
                        new InflightDataRescalingDescriptor(
                                array(
                                        gate(
                                                to(0, 1),
                                                mappings(to(0, 2), to(1)),
                                                set(1),
                                                RESCALING),
                                        gate(
                                                to(0, 2),
                                                mappings(to(0, 2), to(1)),
                                                emptySet(),
                                                RESCALING))));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 0)
                                .getInputRescalingDescriptor())
                .isEqualTo(
                        new InflightDataRescalingDescriptor(
                                array(
                                        gate(
                                                to(0, 1),
                                                mappings(to(0, 2), to(1)),
                                                set(1),
                                                RESCALING),
                                        gate(
                                                to(0, 2),
                                                mappings(to(0, 2), to(1)),
                                                emptySet(),
                                                RESCALING))));
    }

    @Test
    void testChannelStateAssignmentUsesResultIdForDuplicateJobVertexConnections()
            throws JobException, JobExecutionException {
        int oldParallelism = 3;
        int newParallelism = 2;
        JobVertex upstream = createJobVertex(new OperatorID(), newParallelism);
        JobVertex downstream = createJobVertex(new OperatorID(), newParallelism);
        OperatorID upstreamOperator = upstream.getOperatorIDs().get(0).getGeneratedOperatorID();
        OperatorID downstreamOperator = downstream.getOperatorIDs().get(0).getGeneratedOperatorID();
        Random random = new Random();

        OperatorState upstreamState =
                new OperatorState("", "", upstreamOperator, oldParallelism, MAX_P);
        OperatorState downstreamState =
                new OperatorState("", "", downstreamOperator, oldParallelism, MAX_P);
        for (int i = 0; i < oldParallelism; i++) {
            upstreamState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setResultSubpartitionState(
                                    new StateObjectCollection<>(
                                            asList(
                                                    createNewResultSubpartitionStateHandle(
                                                            10, 0, random),
                                                    createNewResultSubpartitionStateHandle(
                                                            10, 1, random))))
                            .build());
            downstreamState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setInputChannelState(
                                    new StateObjectCollection<>(
                                            asList(
                                                    createNewInputChannelStateHandle(10, 0, random),
                                                    createNewInputChannelStateHandle(
                                                            10, 1, random))))
                            .build());
        }
        Map<OperatorID, OperatorState> states = new HashMap<>();
        states.put(upstreamOperator, upstreamState);
        states.put(downstreamOperator, downstreamState);

        connectVertices(upstream, downstream, RANGE, RANGE);
        connectVertices(upstream, downstream, ROUND_ROBIN, ROUND_ROBIN);

        Map<OperatorID, ExecutionJobVertex> vertices = toExecutionVertices(upstream, downstream);

        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        InflightDataRescalingDescriptor outputDescriptor =
                getAssignedState(vertices.get(upstreamOperator), upstreamOperator, 0)
                        .getOutputRescalingDescriptor();
        InflightDataRescalingDescriptor inputDescriptor =
                getAssignedState(vertices.get(downstreamOperator), downstreamOperator, 0)
                        .getInputRescalingDescriptor();
        assertThat(outputDescriptor.getChannelMapping(0))
                .isEqualTo(RANGE.getNewToOldSubtasksMapping(oldParallelism, newParallelism));
        assertThat(outputDescriptor.getChannelMapping(1))
                .isEqualTo(ROUND_ROBIN.getNewToOldSubtasksMapping(oldParallelism, newParallelism));
        assertThat(inputDescriptor.getChannelMapping(0))
                .isEqualTo(RANGE.getNewToOldSubtasksMapping(oldParallelism, newParallelism));
        assertThat(inputDescriptor.getChannelMapping(1))
                .isEqualTo(ROUND_ROBIN.getNewToOldSubtasksMapping(oldParallelism, newParallelism));
    }

    private InflightDataGateOrPartitionRescalingDescriptor gate(
            int[] oldIndices,
            RescaleMappings rescaleMapping,
            Set<Integer> ambiguousSubtaskIndexes,
            InflightDataGateOrPartitionRescalingDescriptor.MappingType mappingType) {
        return new InflightDataGateOrPartitionRescalingDescriptor(
                oldIndices, rescaleMapping, ambiguousSubtaskIndexes, mappingType);
    }

    @Test
    public void testChannelStateAssignmentTwoGatesPartiallyDownscaling()
            throws JobException, JobExecutionException {
        JobVertex upstream1 = createJobVertex(new OperatorID(), 2);
        JobVertex upstream2 = createJobVertex(new OperatorID(), 2);
        JobVertex downstream = createJobVertex(new OperatorID(), 3);
        List<OperatorID> operatorIds =
                Stream.of(upstream1, upstream2, downstream)
                        .map(v -> v.getOperatorIDs().get(0).getGeneratedOperatorID())
                        .collect(Collectors.toList());
        Map<OperatorID, OperatorState> states = buildOperatorStates(operatorIds, 3);

        connectVertices(upstream1, downstream, ARBITRARY, FULL);
        connectVertices(upstream2, downstream, ROUND_ROBIN, ROUND_ROBIN);

        Map<OperatorID, ExecutionJobVertex> vertices =
                toExecutionVertices(upstream1, upstream2, downstream);

        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 0)
                                .getInputChannelState()
                                .size())
                .isEqualTo(6);
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 1)
                                .getInputChannelState()
                                .size())
                .isEqualTo(6);
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 2)
                                .getInputChannelState()
                                .size())
                .isEqualTo(6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testChannelStateAssignmentDownscaling(boolean recoverOutputOnDownstreamTask)
            throws JobException, JobExecutionException {
        int oldParallelism = 3;
        int newParallelism = 2;

        List<OperatorID> operatorIds = buildOperatorIds(2);
        OperatorID firstOperator = operatorIds.get(0);
        JobResultSubpartitionHandlers jobResultSubpartitionHandlers =
                new JobResultSubpartitionHandlers(operatorIds, oldParallelism);
        Map<OperatorID, OperatorState> states =
                buildOperatorStates(operatorIds, oldParallelism, jobResultSubpartitionHandlers);

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, newParallelism, RANGE, ROUND_ROBIN);

        new StateAssignmentOperation(
                        0,
                        new HashSet<>(vertices.values()),
                        states,
                        false,
                        recoverOutputOnDownstreamTask)
                .assignStates();

        OperatorID upstreamOperator = null;
        for (OperatorID operatorId : operatorIds) {
            // input is range partitioned, so there is an overlap
            assertState(
                    vertices,
                    operatorId,
                    states,
                    0,
                    OperatorSubtaskState::getInputChannelState,
                    0,
                    1);
            assertState(
                    vertices,
                    operatorId,
                    states,
                    1,
                    OperatorSubtaskState::getInputChannelState,
                    1,
                    2);

            if (recoverOutputOnDownstreamTask) {
                // output buffer states are moved to downstream task when
                // recoverOutputOnDownstreamTask is enabled
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        newParallelism,
                        OperatorSubtaskState::getResultSubpartitionState);

                if (firstOperator == operatorId) {
                    // The first operator does not have any upstream.
                    assertStateEmptyForAllSubtasks(
                            vertices,
                            operatorId,
                            newParallelism,
                            OperatorSubtaskState::getUpstreamOutputBufferState);
                } else {
                    ExecutionJobVertex executionJobVertex = vertices.get(operatorId);
                    int[] indexes0 = {0, 0, 0, 1, 1, 0, 1, 1, 2, 0, 2, 1};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            0,
                            upstreamOperator,
                            indexes0);
                    int[] indexes1 = {0, 1, 0, 2, 1, 1, 1, 2, 2, 1, 2, 2};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            1,
                            upstreamOperator,
                            indexes1);
                }
            } else {
                // output is round robin redistributed
                assertState(
                        vertices,
                        operatorId,
                        states,
                        0,
                        OperatorSubtaskState::getResultSubpartitionState,
                        0,
                        2);
                assertState(
                        vertices,
                        operatorId,
                        states,
                        1,
                        OperatorSubtaskState::getResultSubpartitionState,
                        1);

                // The upstream output buffer state is expected to be empty.
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        newParallelism,
                        OperatorSubtaskState::getUpstreamOutputBufferState);
            }
            upstreamOperator = operatorId;
        }

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 0)
                                .getOutputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(to(0, 2), array(mappings(to(0, 1), to(1, 2))), set()));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 1)
                                .getOutputRescalingDescriptor())
                .isEqualTo(rescalingDescriptor(to(1), array(mappings(to(0, 1), to(1, 2))), set()));

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 0)
                                .getInputRescalingDescriptor())
                .isEqualTo(rescalingDescriptor(to(0, 1), array(mappings(to(0, 2), to(1))), set(1)));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 1)
                                .getInputRescalingDescriptor())
                .isEqualTo(rescalingDescriptor(to(1, 2), array(mappings(to(0, 2), to(1))), set(1)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testChannelStateAssignmentNoRescale(boolean recoverOutputOnDownstreamTask)
            throws JobException, JobExecutionException {
        List<OperatorID> operatorIds = buildOperatorIds(2);
        OperatorID firstOperator = operatorIds.get(0);
        int parallelism = 2;
        JobResultSubpartitionHandlers jobResultSubpartitionHandlers =
                new JobResultSubpartitionHandlers(operatorIds, parallelism);

        Map<OperatorID, OperatorState> states =
                buildOperatorStates(operatorIds, parallelism, jobResultSubpartitionHandlers);

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, 2, RANGE, ROUND_ROBIN);

        new StateAssignmentOperation(
                        0,
                        new HashSet<>(vertices.values()),
                        states,
                        false,
                        recoverOutputOnDownstreamTask)
                .assignStates();

        OperatorID upstreamOperator = null;
        for (OperatorID operatorId : operatorIds) {
            // input is range partitioned
            assertState(
                    vertices, operatorId, states, 0, OperatorSubtaskState::getInputChannelState, 0);
            assertState(
                    vertices, operatorId, states, 1, OperatorSubtaskState::getInputChannelState, 1);

            if (recoverOutputOnDownstreamTask) {
                // output buffer states are moved to downstream task when
                // recoverOutputOnDownstreamTask is enabled
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        parallelism,
                        OperatorSubtaskState::getResultSubpartitionState);

                if (firstOperator == operatorId) {
                    // The first operator does not have any upstream.
                    assertStateEmptyForAllSubtasks(
                            vertices,
                            operatorId,
                            parallelism,
                            OperatorSubtaskState::getUpstreamOutputBufferState);
                } else {
                    ExecutionJobVertex executionJobVertex = vertices.get(operatorId);
                    int[] indexes0 = {0, 0, 1, 0};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            0,
                            upstreamOperator,
                            indexes0);
                    int[] indexes1 = {0, 1, 1, 1};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            1,
                            upstreamOperator,
                            indexes1);
                }
            } else {
                // output is round robin redistributed
                assertState(
                        vertices,
                        operatorId,
                        states,
                        0,
                        OperatorSubtaskState::getResultSubpartitionState,
                        0);
                assertState(
                        vertices,
                        operatorId,
                        states,
                        1,
                        OperatorSubtaskState::getResultSubpartitionState,
                        1);

                // The upstream output buffer state is expected to be empty.
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        parallelism,
                        OperatorSubtaskState::getUpstreamOutputBufferState);
            }
            upstreamOperator = operatorId;
        }

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 0)
                                .getOutputRescalingDescriptor())
                .isEqualTo(InflightDataRescalingDescriptor.NO_RESCALE);
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 1)
                                .getOutputRescalingDescriptor())
                .isEqualTo(InflightDataRescalingDescriptor.NO_RESCALE);

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 0)
                                .getInputRescalingDescriptor())
                .isEqualTo(InflightDataRescalingDescriptor.NO_RESCALE);
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 1)
                                .getInputRescalingDescriptor())
                .isEqualTo(InflightDataRescalingDescriptor.NO_RESCALE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testChannelStateAssignmentUpscaling(boolean recoverOutputOnDownstreamTask)
            throws JobException, JobExecutionException {
        int oldParallelism = 2;
        int newParallelism = 3;

        List<OperatorID> operatorIds = buildOperatorIds(2);
        OperatorID firstOperator = operatorIds.get(0);
        JobResultSubpartitionHandlers jobResultSubpartitionHandlers =
                new JobResultSubpartitionHandlers(operatorIds, oldParallelism);
        Map<OperatorID, OperatorState> states =
                buildOperatorStates(operatorIds, oldParallelism, jobResultSubpartitionHandlers);

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, newParallelism, RANGE, ROUND_ROBIN);

        new StateAssignmentOperation(
                        0,
                        new HashSet<>(vertices.values()),
                        states,
                        false,
                        recoverOutputOnDownstreamTask)
                .assignStates();

        OperatorID upstreamOperator = null;
        for (OperatorID operatorId : operatorIds) {
            // input is range partitioned, so there is an overlap
            assertState(
                    vertices, operatorId, states, 0, OperatorSubtaskState::getInputChannelState, 0);
            assertState(
                    vertices,
                    operatorId,
                    states,
                    1,
                    OperatorSubtaskState::getInputChannelState,
                    0,
                    1);
            assertState(
                    vertices, operatorId, states, 2, OperatorSubtaskState::getInputChannelState, 1);

            if (recoverOutputOnDownstreamTask) {
                // output buffer states are moved to downstream task when
                // recoverOutputOnDownstreamTask is enabled
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        newParallelism,
                        OperatorSubtaskState::getResultSubpartitionState);

                if (firstOperator == operatorId) {
                    // The first operator does not have any upstream.
                    assertStateEmptyForAllSubtasks(
                            vertices,
                            operatorId,
                            newParallelism,
                            OperatorSubtaskState::getUpstreamOutputBufferState);
                } else {
                    ExecutionJobVertex executionJobVertex = vertices.get(operatorId);
                    int[] indexes0 = {0, 0, 1, 0};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            0,
                            upstreamOperator,
                            indexes0);
                    int[] indexes1 = {0, 0, 0, 1, 1, 0, 1, 1};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            1,
                            upstreamOperator,
                            indexes1);
                    int[] indexes2 = {0, 1, 1, 1};
                    assertUpstreamOutputBufferState(
                            jobResultSubpartitionHandlers,
                            executionJobVertex,
                            operatorId,
                            2,
                            upstreamOperator,
                            indexes2);
                }
            } else {
                // output is round robin redistributed
                assertState(
                        vertices,
                        operatorId,
                        states,
                        0,
                        OperatorSubtaskState::getResultSubpartitionState,
                        0);
                assertState(
                        vertices,
                        operatorId,
                        states,
                        1,
                        OperatorSubtaskState::getResultSubpartitionState,
                        1);
                assertState(
                        vertices,
                        operatorId,
                        states,
                        2,
                        OperatorSubtaskState::getResultSubpartitionState);

                // The upstream output buffer state is expected to be empty.
                assertStateEmptyForAllSubtasks(
                        vertices,
                        operatorId,
                        newParallelism,
                        OperatorSubtaskState::getUpstreamOutputBufferState);
            }
            upstreamOperator = operatorId;
        }

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 0)
                                .getOutputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(to(0), array(mappings(to(0), to(0, 1), to(1))), set()));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 1)
                                .getOutputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(to(1), array(mappings(to(0), to(0, 1), to(1))), set()));
        // unmapped subtask index, so nothing to do
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(0)), operatorIds.get(0), 2)
                                .getOutputRescalingDescriptor())
                .isEqualTo(InflightDataRescalingDescriptor.NO_RESCALE);

        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 0)
                                .getInputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(to(0), array(mappings(to(0), to(1), to())), set(0, 1)));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 1)
                                .getInputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(
                                to(0, 1), array(mappings(to(0), to(1), to())), set(0, 1)));
        assertThat(
                        getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 2)
                                .getInputRescalingDescriptor())
                .isEqualTo(
                        rescalingDescriptor(to(1), array(mappings(to(0), to(1), to())), set(0, 1)));
    }

    @Test
    void testOnlyUpstreamChannelStateAssignment() throws JobException, JobExecutionException {
        // given: There is only input channel state for one subpartition.
        List<OperatorID> operatorIds = buildOperatorIds(2);
        Map<OperatorID, OperatorState> states = new HashMap<>();
        Random random = new Random();
        OperatorState upstreamState = new OperatorState(null, null, operatorIds.get(0), 2, MAX_P);
        OperatorSubtaskState state =
                OperatorSubtaskState.builder()
                        .setResultSubpartitionState(
                                new StateObjectCollection<>(
                                        asList(
                                                createNewResultSubpartitionStateHandle(10, random),
                                                createNewResultSubpartitionStateHandle(
                                                        10, random))))
                        .build();
        upstreamState.putState(0, state);

        states.put(operatorIds.get(0), upstreamState);

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, 3, RANGE, ROUND_ROBIN);

        // when: States are assigned.
        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        // then: All subtask have not null TaskRestore information(even if it is empty).
        ExecutionJobVertex jobVertexWithFinishedOperator = vertices.get(operatorIds.get(0));
        for (ExecutionVertex task : jobVertexWithFinishedOperator.getTaskVertices()) {
            assertThat(task.getCurrentExecutionAttempt().getTaskRestore()).isNotNull();
        }

        ExecutionJobVertex jobVertexWithoutFinishedOperator = vertices.get(operatorIds.get(1));
        for (ExecutionVertex task : jobVertexWithoutFinishedOperator.getTaskVertices()) {
            assertThat(task.getCurrentExecutionAttempt().getTaskRestore()).isNotNull();
        }
    }

    /** FLINK-31963: Tests rescaling for stateless operators and upstream result partition state. */
    @Test
    void testOnlyUpstreamChannelRescaleStateAssignment()
            throws JobException, JobExecutionException {
        Random random = new Random();
        OperatorSubtaskState upstreamOpState =
                OperatorSubtaskState.builder()
                        .setResultSubpartitionState(
                                new StateObjectCollection<>(
                                        asList(
                                                createNewResultSubpartitionStateHandle(10, random),
                                                createNewResultSubpartitionStateHandle(
                                                        10, random))))
                        .build();
        testOnlyUpstreamOrDownstreamRescalingInternal(upstreamOpState, null, 5, 7);
    }

    /** FLINK-31963: Tests rescaling for stateless operators and downstream input channel state. */
    @Test
    void testOnlyDownstreamChannelRescaleStateAssignment()
            throws JobException, JobExecutionException {
        Random random = new Random();
        OperatorSubtaskState downstreamOpState =
                OperatorSubtaskState.builder()
                        .setInputChannelState(
                                new StateObjectCollection<>(
                                        asList(
                                                createNewInputChannelStateHandle(10, random),
                                                createNewInputChannelStateHandle(10, random))))
                        .build();
        testOnlyUpstreamOrDownstreamRescalingInternal(null, downstreamOpState, 5, 5);
    }

    private void testOnlyUpstreamOrDownstreamRescalingInternal(
            @Nullable OperatorSubtaskState upstreamOpState,
            @Nullable OperatorSubtaskState downstreamOpState,
            int expectedUpstreamCount,
            int expectedDownstreamCount)
            throws JobException, JobExecutionException {

        checkArgument(
                upstreamOpState != downstreamOpState
                        && (upstreamOpState == null || downstreamOpState == null),
                "Either upstream or downstream state must exist, but not both");

        // Start from parallelism 5 for both operators
        int upstreamParallelism = 5;
        int downstreamParallelism = 5;

        // Build states
        List<OperatorID> operatorIds = buildOperatorIds(2);
        Map<OperatorID, OperatorState> states = new HashMap<>();
        OperatorState upstreamState =
                new OperatorState(null, null, operatorIds.get(0), upstreamParallelism, MAX_P);
        OperatorState downstreamState =
                new OperatorState(null, null, operatorIds.get(1), downstreamParallelism, MAX_P);

        states.put(operatorIds.get(0), upstreamState);
        states.put(operatorIds.get(1), downstreamState);

        if (upstreamOpState != null) {
            upstreamState.putState(0, upstreamOpState);
            // rescale downstream 5 -> 3
            downstreamParallelism = 3;
        }

        if (downstreamOpState != null) {
            downstreamState.putState(0, downstreamOpState);
            // rescale upstream 5 -> 3
            upstreamParallelism = 3;
        }

        List<OperatorIdWithParallelism> opIdWithParallelism = new ArrayList<>(2);
        opIdWithParallelism.add(
                new OperatorIdWithParallelism(operatorIds.get(0), upstreamParallelism));
        opIdWithParallelism.add(
                new OperatorIdWithParallelism(operatorIds.get(1), downstreamParallelism));

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(opIdWithParallelism, RANGE, ROUND_ROBIN);

        // Run state assignment
        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        // Check results
        ExecutionJobVertex upstreamExecutionJobVertex = vertices.get(operatorIds.get(0));
        ExecutionJobVertex downstreamExecutionJobVertex = vertices.get(operatorIds.get(1));

        List<TaskStateSnapshot> upstreamTaskStateSnapshots =
                getTaskStateSnapshotFromVertex(upstreamExecutionJobVertex);
        List<TaskStateSnapshot> downstreamTaskStateSnapshots =
                getTaskStateSnapshotFromVertex(downstreamExecutionJobVertex);

        checkMappings(
                upstreamTaskStateSnapshots,
                TaskStateSnapshot::getOutputRescalingDescriptor,
                expectedUpstreamCount);

        checkMappings(
                downstreamTaskStateSnapshots,
                TaskStateSnapshot::getInputRescalingDescriptor,
                expectedDownstreamCount);
    }

    private void checkMappings(
            List<TaskStateSnapshot> taskStateSnapshots,
            Function<TaskStateSnapshot, InflightDataRescalingDescriptor> extractFun,
            int expectedCount) {
        assertThat(
                        taskStateSnapshots.stream()
                                .map(extractFun)
                                .mapToInt(
                                        x -> {
                                            int len = x.getOldSubtaskIndexes(0).length;
                                            // Assert that there is a mapping.
                                            assertThat(len).isGreaterThan(0);
                                            return len;
                                        })
                                .sum())
                .isEqualTo(expectedCount);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStateWithFullyFinishedOperators(boolean recoverOutputOnDownstreamTask)
            throws JobException, JobExecutionException {
        List<OperatorID> operatorIds = buildOperatorIds(2);
        Map<OperatorID, OperatorState> states =
                buildOperatorStates(Collections.singletonList(operatorIds.get(1)), 3);

        // Create an operator state marked as finished
        OperatorState operatorState =
                new FullyFinishedOperatorState(null, null, operatorIds.get(0), 3, 256);
        states.put(operatorIds.get(0), operatorState);

        Map<OperatorID, ExecutionJobVertex> vertices =
                buildVertices(operatorIds, 2, RANGE, ROUND_ROBIN);
        new StateAssignmentOperation(
                        0,
                        new HashSet<>(vertices.values()),
                        states,
                        false,
                        recoverOutputOnDownstreamTask)
                .assignStates();

        // Check the job vertex with only finished operator.
        ExecutionJobVertex jobVertexWithFinishedOperator = vertices.get(operatorIds.get(0));
        for (ExecutionVertex task : jobVertexWithFinishedOperator.getTaskVertices()) {
            JobManagerTaskRestore taskRestore = task.getCurrentExecutionAttempt().getTaskRestore();
            assertThat(taskRestore.getTaskStateSnapshot().isTaskDeployedAsFinished()).isTrue();
        }

        // Check the job vertex without finished operator.
        ExecutionJobVertex jobVertexWithoutFinishedOperator = vertices.get(operatorIds.get(1));
        for (ExecutionVertex task : jobVertexWithoutFinishedOperator.getTaskVertices()) {
            JobManagerTaskRestore taskRestore = task.getCurrentExecutionAttempt().getTaskRestore();
            assertThat(taskRestore.getTaskStateSnapshot().isTaskDeployedAsFinished()).isFalse();
        }
    }

    private void assertState(
            Map<OperatorID, ExecutionJobVertex> vertices,
            OperatorID operatorId,
            Map<OperatorID, OperatorState> states,
            int newSubtaskIndex,
            Function<OperatorSubtaskState, StateObjectCollection<?>> extractor,
            int... oldSubtaskIndexes) {
        final OperatorSubtaskState subState =
                getAssignedState(vertices.get(operatorId), operatorId, newSubtaskIndex);

        assertThat(
                        extractor
                                .apply(subState)
                                .containsAll(
                                        Arrays.stream(oldSubtaskIndexes)
                                                .boxed()
                                                .flatMap(
                                                        oldIndex ->
                                                                extractor
                                                                        .apply(
                                                                                states.get(
                                                                                                operatorId)
                                                                                        .getState(
                                                                                                oldIndex))
                                                                        .stream())
                                                .collect(Collectors.toList())))
                .isTrue();
    }

    private void assertStateEmptyForAllSubtasks(
            Map<OperatorID, ExecutionJobVertex> vertices,
            OperatorID operatorId,
            int numSubtasks,
            Function<OperatorSubtaskState, StateObjectCollection<?>> extractor) {
        for (int i = 0; i < numSubtasks; i++) {
            assertStateEmpty(vertices, operatorId, i, extractor);
        }
    }

    private void assertStateEmpty(
            Map<OperatorID, ExecutionJobVertex> vertices,
            OperatorID operatorId,
            int newSubtaskIndex,
            Function<OperatorSubtaskState, StateObjectCollection<?>> extractor) {
        final OperatorSubtaskState subState =
                getAssignedState(vertices.get(operatorId), operatorId, newSubtaskIndex);

        assertThat(extractor.apply(subState).hasState())
                .as("State should be empty for operator %s subtask %d", operatorId, newSubtaskIndex)
                .isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void assigningStatesShouldWorkWithUserDefinedOperatorIdsAsWell(
            boolean recoverOutputOnDownstreamTask) {
        int numSubTasks = 1;
        OperatorID operatorId = new OperatorID();
        OperatorID userDefinedOperatorId = new OperatorID();
        List<OperatorID> operatorIds = singletonList(userDefinedOperatorId);

        ExecutionJobVertex executionJobVertex =
                buildExecutionJobVertex(operatorId, userDefinedOperatorId, 1);
        Map<OperatorID, OperatorState> states = buildOperatorStates(operatorIds, numSubTasks);

        new StateAssignmentOperation(
                        0,
                        Collections.singleton(executionJobVertex),
                        states,
                        false,
                        recoverOutputOnDownstreamTask)
                .assignStates();

        assertThat(getAssignedState(executionJobVertex, operatorId, 0))
                .isEqualTo(states.get(userDefinedOperatorId).getState(0));
    }

    @Test
    void assigningStateHandlesCanNotBeNull() {
        OperatorState state = new OperatorState(null, null, new OperatorID(), 1, MAX_P);

        List<KeyedStateHandle> managedKeyedStateHandles =
                StateAssignmentOperation.getManagedKeyedStateHandles(state, KeyGroupRange.of(0, 1));

        List<KeyedStateHandle> rawKeyedStateHandles =
                StateAssignmentOperation.getRawKeyedStateHandles(state, KeyGroupRange.of(0, 1));

        assertThat(managedKeyedStateHandles).isEmpty();
        assertThat(rawKeyedStateHandles).isEmpty();
    }

    private List<OperatorID> buildOperatorIds(int numOperators) {
        return IntStream.range(0, numOperators)
                .mapToObj(j -> new OperatorID())
                .collect(Collectors.toList());
    }

    /**
     * A keyed vertex whose chained operators recorded different maximum parallelism cannot be
     * restored. The rejection must not depend on the order in which the operator states are
     * reconciled onto the shared vertex, so both orders are exercised.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void restoreRejectsKeyedVertexWithConflictingMaxParallelism(boolean keyedStateFirst)
            throws Exception {
        final OperatorID keyedOperator = new OperatorID();
        final OperatorID chainedOperator = new OperatorID();
        final int keyedMaxParallelism = 128;
        final int chainedMaxParallelism = 64;

        OperatorState keyedState =
                new OperatorState(null, null, keyedOperator, 1, keyedMaxParallelism);
        keyedState.putState(
                0,
                OperatorSubtaskState.builder()
                        .setManagedKeyedState(
                                StateObjectCollection.singleton(
                                        createNewKeyedStateHandle(
                                                KeyGroupRange.of(0, keyedMaxParallelism - 1))))
                        .build());
        OperatorState chainedState =
                new OperatorState(null, null, chainedOperator, 1, chainedMaxParallelism);
        chainedState.putState(
                0,
                OperatorSubtaskState.builder()
                        .setManagedOperatorState(
                                StateObjectCollection.singleton(
                                        createNewOperatorStateHandle(2, new Random())))
                        .build());

        JobVertex jobVertex =
                new JobVertex(
                        "keyed-chain",
                        new JobVertexID(),
                        asList(
                                OperatorIDPair.generatedIDOnly(keyedOperator),
                                OperatorIDPair.generatedIDOnly(chainedOperator)));
        jobVertex.setInvokableClass(NoOpInvokable.class);
        jobVertex.setParallelism(1);
        ExecutionJobVertex executionJobVertex =
                ExecutionGraphTestUtils.getExecutionJobVertex(jobVertex);

        Map<OperatorID, OperatorState> oldState = new LinkedHashMap<>();
        if (keyedStateFirst) {
            oldState.put(keyedOperator, keyedState);
            oldState.put(chainedOperator, chainedState);
        } else {
            oldState.put(chainedOperator, chainedState);
            oldState.put(keyedOperator, keyedState);
        }

        TaskStateAssignment taskStateAssignment =
                new TaskStateAssignment(
                        executionJobVertex, oldState, new HashMap<>(), new HashMap<>(), false);
        StateAssignmentOperation stateAssignmentOperation =
                new StateAssignmentOperation(
                        1L, Collections.singleton(executionJobVertex), oldState, false, false);

        assertThatThrownBy(
                        () ->
                                stateAssignmentOperation.checkParallelismPreconditions(
                                        taskStateAssignment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("recorded different maximum parallelism");
    }

    /**
     * Asserts the upstream output buffer state for a specific subtask by verifying the expected
     * upstream subtask and subpartition mappings.
     *
     * <p>The indexes parameter contains pairs of (subtaskIndex, subpartitionIndex) that define the
     * expected upstream sources for the current subtask's input channels.
     *
     * @param jobResultSubpartitionHandlers the job result subpartition handlers
     * @param executionJobVertex the execution job vertex
     * @param operatorId the operator ID to check
     * @param subtaskIndex the subtask index to verify
     * @param upstreamOperator the upstream operator ID
     * @param indexes pairs of (subtaskIndex, subpartitionIndex) defining expected upstream sources
     */
    private void assertUpstreamOutputBufferState(
            JobResultSubpartitionHandlers jobResultSubpartitionHandlers,
            ExecutionJobVertex executionJobVertex,
            OperatorID operatorId,
            int subtaskIndex,
            OperatorID upstreamOperator,
            int[] indexes) {
        checkArgument(
                indexes.length % 2 == 0,
                "indexes must contain pairs of (subtaskIndex, subpartitionIndex)");

        ArrayList<ResultSubpartitionStateHandle> originals = new ArrayList<>(indexes.length / 2);
        for (int i = 0; i < indexes.length; i += 2) {
            int upstreamSubtaskIndex = indexes[i];
            int upstreamSubpartitionId = indexes[i + 1];
            originals.add(
                    jobResultSubpartitionHandlers.getHandler(
                            upstreamOperator, upstreamSubtaskIndex, upstreamSubpartitionId));
        }

        List<InputChannelStateHandle> transformed =
                getAssignedState(executionJobVertex, operatorId, subtaskIndex)
                        .getUpstreamOutputBufferState()
                        .asList();
        assertStrictPerfectOneToOneMatch(originals, transformed);
    }

    /**
     * Core logic: Assert that two collections have strictly equal sizes and each element in the
     * Result collection can find a unique, valid match in the Input collection (perfect 1:1 match).
     */
    private void assertStrictPerfectOneToOneMatch(
            List<ResultSubpartitionStateHandle> originals,
            List<InputChannelStateHandle> transformed) {

        assertThat(originals)
                .as(
                        "Verify that the Result collection has the same number of elements as the Input collection")
                .hasSameSizeAs(transformed);

        if (originals.isEmpty()) {
            return;
        }

        // Used to store already matched Input elements to ensure 1:1 constraint
        Set<InputChannelStateHandle> usedInputs = new HashSet<>();

        originals.forEach(
                r -> {
                    List<InputChannelStateHandle> matchedInputHandles =
                            transformed.stream()
                                    .filter(t -> verifyTransformationConsistency(r, t))
                                    .collect(Collectors.toList());
                    assertThat(matchedInputHandles).hasSize(1);

                    InputChannelStateHandle matchedInputHandle =
                            Iterables.getOnlyElement(matchedInputHandles);
                    assertThat(usedInputs).doesNotContain(matchedInputHandle);
                    usedInputs.add(matchedInputHandle);
                });
    }

    private boolean verifyTransformationConsistency(
            ResultSubpartitionStateHandle original, InputChannelStateHandle transformed) {
        return original.getDelegate() == transformed.getDelegate()
                && original.getOffsets().equals(transformed.getOffsets())
                && original.getStateSize() == transformed.getStateSize()
                && original.getSubtaskIndex() == transformed.getInfo().getInputChannelIdx();
    }

    private Map<OperatorID, OperatorState> buildOperatorStates(
            List<OperatorID> operatorIDs, int numSubTasks) {
        return buildOperatorStates(
                operatorIDs,
                numSubTasks,
                new JobResultSubpartitionHandlers(operatorIDs, numSubTasks));
    }

    private Map<OperatorID, OperatorState> buildOperatorStates(
            List<OperatorID> operatorIDs, int numSubTasks, JobResultSubpartitionHandlers handlers) {
        Random random = new Random();
        return operatorIDs.stream()
                .collect(
                        Collectors.toMap(
                                Function.identity(),
                                operatorID -> {
                                    OperatorState state =
                                            new OperatorState(
                                                    "", "", operatorID, numSubTasks, MAX_P);
                                    for (int i = 0; i < numSubTasks; i++) {
                                        state.putState(
                                                i,
                                                OperatorSubtaskState.builder()
                                                        .setManagedOperatorState(
                                                                new StateObjectCollection<>(
                                                                        asList(
                                                                                createNewOperatorStateHandle(
                                                                                        10, random),
                                                                                createNewOperatorStateHandle(
                                                                                        10,
                                                                                        random))))
                                                        .setRawOperatorState(
                                                                new StateObjectCollection<>(
                                                                        asList(
                                                                                createNewOperatorStateHandle(
                                                                                        10, random),
                                                                                createNewOperatorStateHandle(
                                                                                        10,
                                                                                        random))))
                                                        .setManagedKeyedState(
                                                                StateObjectCollection.singleton(
                                                                        createNewKeyedStateHandle(
                                                                                KeyGroupRange.of(
                                                                                        i, i))))
                                                        .setRawKeyedState(
                                                                StateObjectCollection.singleton(
                                                                        createNewKeyedStateHandle(
                                                                                KeyGroupRange.of(
                                                                                        i, i))))
                                                        .setInputChannelState(
                                                                operatorID == operatorIDs.get(0)
                                                                        ? StateObjectCollection
                                                                                .empty()
                                                                        : new StateObjectCollection<>(
                                                                                asList(
                                                                                        createNewInputChannelStateHandle(
                                                                                                10,
                                                                                                random),
                                                                                        createNewInputChannelStateHandle(
                                                                                                10,
                                                                                                random))))
                                                        .setResultSubpartitionState(
                                                                handlers.getStateObjectCollection(
                                                                        operatorID, i))
                                                        .build());
                                    }
                                    return state;
                                }));
    }

    private Map<OperatorID, OperatorState> buildOperatorStatesForTwoGates(
            List<OperatorID> operatorIDs, int numSubTasks) {
        Random random = new Random();
        // operatorIDs should be [upstream1, upstream2, downstream]
        // downstream has 2 input gates (from upstream1 and upstream2)
        return operatorIDs.stream()
                .collect(
                        Collectors.toMap(
                                Function.identity(),
                                operatorID -> {
                                    OperatorState state =
                                            new OperatorState(
                                                    "", "", operatorID, numSubTasks, MAX_P);
                                    for (int i = 0; i < numSubTasks; i++) {
                                        OperatorSubtaskState.Builder builder =
                                                OperatorSubtaskState.builder()
                                                        .setManagedOperatorState(
                                                                new StateObjectCollection<>(
                                                                        asList(
                                                                                createNewOperatorStateHandle(
                                                                                        10, random),
                                                                                createNewOperatorStateHandle(
                                                                                        10,
                                                                                        random))))
                                                        .setRawOperatorState(
                                                                new StateObjectCollection<>(
                                                                        asList(
                                                                                createNewOperatorStateHandle(
                                                                                        5, random),
                                                                                createNewOperatorStateHandle(
                                                                                        5,
                                                                                        random))))
                                                        .setManagedKeyedState(
                                                                StateObjectCollection.singleton(
                                                                        createNewKeyedStateHandle(
                                                                                KeyGroupRange.of(
                                                                                        i, i))))
                                                        .setRawKeyedState(
                                                                StateObjectCollection.singleton(
                                                                        createNewKeyedStateHandle(
                                                                                KeyGroupRange.of(
                                                                                        i, i))));

                                        // Handle input channel state
                                        if (operatorID == operatorIDs.get(2)) {
                                            // This is the downstream operator with 2 input gates
                                            builder.setInputChannelState(
                                                    new StateObjectCollection<>(
                                                            asList(
                                                                    createNewInputChannelStateHandle(
                                                                            10, 0,
                                                                            random), // gate 0
                                                                    createNewInputChannelStateHandle(
                                                                            10, 1, random) // gate 1
                                                                    )));
                                        } else {
                                            // Upstream operators don't have input state
                                            builder.setInputChannelState(
                                                    StateObjectCollection.empty());
                                        }

                                        // Handle result subpartition state
                                        if (operatorID != operatorIDs.get(2)) {
                                            // Upstream operators have output state
                                            builder.setResultSubpartitionState(
                                                    new StateObjectCollection<>(
                                                            asList(
                                                                    createNewResultSubpartitionStateHandle(
                                                                            10, 0, random),
                                                                    createNewResultSubpartitionStateHandle(
                                                                            10, 0, random))));
                                        } else {
                                            // Downstream operator doesn't have output state
                                            builder.setResultSubpartitionState(
                                                    StateObjectCollection.empty());
                                        }

                                        state.putState(i, builder.build());
                                    }
                                    return state;
                                }));
    }

    private static class OperatorIdWithParallelism {
        private final OperatorID operatorID;
        private final int parallelism;

        public OperatorID getOperatorID() {
            return operatorID;
        }

        public int getParallelism() {
            return parallelism;
        }

        public OperatorIdWithParallelism(OperatorID operatorID, int parallelism) {
            this.operatorID = operatorID;
            this.parallelism = parallelism;
        }
    }

    private Map<OperatorID, ExecutionJobVertex> buildVertices(
            List<OperatorID> operatorIds,
            int parallelisms,
            SubtaskStateMapper downstreamRescaler,
            SubtaskStateMapper upstreamRescaler)
            throws JobException, JobExecutionException {
        List<OperatorIdWithParallelism> opIdsWithParallelism =
                operatorIds.stream()
                        .map(operatorID -> new OperatorIdWithParallelism(operatorID, parallelisms))
                        .collect(Collectors.toList());
        return buildVertices(opIdsWithParallelism, downstreamRescaler, upstreamRescaler);
    }

    private Map<OperatorID, ExecutionJobVertex> buildVertices(
            List<OperatorIdWithParallelism> operatorIdsAndParallelism,
            SubtaskStateMapper downstreamRescaler,
            SubtaskStateMapper upstreamRescaler)
            throws JobException, JobExecutionException {
        final JobVertex[] jobVertices =
                operatorIdsAndParallelism.stream()
                        .map(
                                idWithParallelism ->
                                        createJobVertex(
                                                idWithParallelism.getOperatorID(),
                                                idWithParallelism.getOperatorID(),
                                                idWithParallelism.getParallelism()))
                        .toArray(JobVertex[]::new);
        for (int index = 1; index < jobVertices.length; index++) {
            connectVertices(
                    jobVertices[index - 1],
                    jobVertices[index],
                    upstreamRescaler,
                    downstreamRescaler);
        }

        return toExecutionVertices(jobVertices);
    }

    private Map<OperatorID, ExecutionJobVertex> toExecutionVertices(JobVertex... jobVertices)
            throws JobException, JobExecutionException {
        JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(jobVertices);
        ExecutionGraph eg =
                TestingDefaultExecutionGraphBuilder.newBuilder()
                        .setJobGraph(jobGraph)
                        .build(EXECUTOR_EXTENSION.getExecutor());
        return Arrays.stream(jobVertices)
                .collect(
                        Collectors.toMap(
                                jobVertex ->
                                        jobVertex.getOperatorIDs().get(0).getGeneratedOperatorID(),
                                jobVertex -> {
                                    try {
                                        return eg.getJobVertex(jobVertex.getID());
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                }));
    }

    private void connectVertices(
            JobVertex upstream,
            JobVertex downstream,
            SubtaskStateMapper upstreamRescaler,
            SubtaskStateMapper downstreamRescaler) {
        final JobEdge jobEdge =
                connectNewDataSetAsInput(
                        downstream,
                        upstream,
                        DistributionPattern.ALL_TO_ALL,
                        ResultPartitionType.PIPELINED);
        jobEdge.setDownstreamSubtaskStateMapper(downstreamRescaler);
        jobEdge.setUpstreamSubtaskStateMapper(upstreamRescaler);
    }

    private ExecutionJobVertex buildExecutionJobVertex(
            OperatorID operatorID, OperatorID userDefinedOperatorId, int parallelism) {
        try {
            JobVertex jobVertex = createJobVertex(operatorID, userDefinedOperatorId, parallelism);
            return ExecutionGraphTestUtils.getExecutionJobVertex(jobVertex);
        } catch (Exception e) {
            throw new AssertionError("Cannot create ExecutionJobVertex", e);
        }
    }

    private JobVertex createJobVertex(OperatorID operatorID, int parallelism) {
        return createJobVertex(operatorID, operatorID, parallelism);
    }

    private JobVertex createJobVertex(
            OperatorID operatorID, OperatorID userDefinedOperatorId, int parallelism) {
        JobVertex jobVertex =
                new JobVertex(
                        operatorID.toHexString(),
                        new JobVertexID(),
                        singletonList(
                                OperatorIDPair.of(
                                        operatorID,
                                        userDefinedOperatorId,
                                        "operatorName",
                                        "operatorUid")));
        jobVertex.setInvokableClass(NoOpInvokable.class);
        jobVertex.setParallelism(parallelism);
        return jobVertex;
    }

    private List<TaskStateSnapshot> getTaskStateSnapshotFromVertex(
            ExecutionJobVertex executionJobVertex) {
        return Arrays.stream(executionJobVertex.getTaskVertices())
                .map(ExecutionVertex::getCurrentExecutionAttempt)
                .map(Execution::getTaskRestore)
                .map(JobManagerTaskRestore::getTaskStateSnapshot)
                .collect(Collectors.toList());
    }

    private OperatorSubtaskState getAssignedState(
            ExecutionJobVertex executionJobVertex, OperatorID operatorId, int subtaskIdx) {
        return executionJobVertex
                .getTaskVertices()[subtaskIdx]
                .getCurrentExecutionAttempt()
                .getTaskRestore()
                .getTaskStateSnapshot()
                .getSubtaskStateByOperatorID(operatorId);
    }

    @Test
    void testMixedExchangesForwardAndHashNoStateOnForward()
            throws JobException, JobExecutionException {
        // Create topology: source -> (forward to map1, hash to map2)
        JobVertex source = createJobVertex(new OperatorID(), 2);
        JobVertex map1 = createJobVertex(new OperatorID(), 2);
        JobVertex map2 = createJobVertex(new OperatorID(), 3);

        List<OperatorID> operatorIds =
                Stream.of(source, map1, map2)
                        .map(v -> v.getOperatorIDs().get(0).getGeneratedOperatorID())
                        .collect(Collectors.toList());

        // Create state with output state only for hash exchange (to map2)
        Map<OperatorID, OperatorState> states = new HashMap<>();
        Random random = new Random();

        // Source has output state only for partition 1 (hash exchange)
        OperatorState sourceState = new OperatorState("", "", operatorIds.get(0), 2, MAX_P);
        for (int i = 0; i < 2; i++) {
            sourceState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setResultSubpartitionState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    // No state for partition 0 (forward)
                                                    createNewResultSubpartitionStateHandle(
                                                            10, 1, random) // partition 1 (hash)
                                                    )))
                            .build());
        }
        states.put(operatorIds.get(0), sourceState);

        // Map1 (forward) has no input state
        OperatorState map1State = new OperatorState("", "", operatorIds.get(1), 2, MAX_P);
        for (int i = 0; i < 2; i++) {
            map1State.putState(i, OperatorSubtaskState.builder().build());
        }
        states.put(operatorIds.get(1), map1State);

        // Map2 (hash) has input state
        OperatorState map2State = new OperatorState("", "", operatorIds.get(2), 2, MAX_P);
        for (int i = 0; i < 2; i++) {
            map2State.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setInputChannelState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    createNewInputChannelStateHandle(
                                                            10, 0, random))))
                            .build());
        }
        states.put(operatorIds.get(2), map2State);

        // Connect vertices
        connectVertices(source, map1, RANGE, RANGE); // Forward-like connection
        connectVertices(source, map2, ARBITRARY, RANGE); // Hash connection

        Map<OperatorID, ExecutionJobVertex> vertices = toExecutionVertices(source, map1, map2);

        // This should not throw UnsupportedOperationException
        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        // Verify state assignment succeeded
        assertThat(getAssignedState(vertices.get(operatorIds.get(2)), operatorIds.get(2), 0))
                .isNotNull();
    }

    @Test
    void testMixedExchangesMultipleGatesWithPartialState()
            throws JobException, JobExecutionException {
        // Create topology with 3 upstreams connecting to 1 downstream
        JobVertex upstream1 = createJobVertex(new OperatorID(), 2);
        JobVertex upstream2 = createJobVertex(new OperatorID(), 2);
        JobVertex upstream3 = createJobVertex(new OperatorID(), 2);
        JobVertex downstream = createJobVertex(new OperatorID(), 2);

        List<OperatorID> operatorIds =
                Stream.of(upstream1, upstream2, upstream3, downstream)
                        .map(v -> v.getOperatorIDs().get(0).getGeneratedOperatorID())
                        .collect(Collectors.toList());

        // Build state where only upstream2 has output state
        Map<OperatorID, OperatorState> states = new HashMap<>();
        Random random = new Random();

        // Upstream1 - no output state
        OperatorState upstream1State = new OperatorState("", "", operatorIds.get(0), 3, MAX_P);
        for (int i = 0; i < 3; i++) {
            upstream1State.putState(i, OperatorSubtaskState.builder().build());
        }
        states.put(operatorIds.get(0), upstream1State);

        // Upstream2 - has output state
        OperatorState upstream2State = new OperatorState("", "", operatorIds.get(1), 3, MAX_P);
        for (int i = 0; i < 3; i++) {
            upstream2State.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setResultSubpartitionState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    createNewResultSubpartitionStateHandle(
                                                            10, 0, random))))
                            .build());
        }
        states.put(operatorIds.get(1), upstream2State);

        // Upstream3 - no output state
        OperatorState upstream3State = new OperatorState("", "", operatorIds.get(2), 3, MAX_P);
        for (int i = 0; i < 3; i++) {
            upstream3State.putState(i, OperatorSubtaskState.builder().build());
        }
        states.put(operatorIds.get(2), upstream3State);

        // Downstream - has input state only for gate 1 (from upstream2)
        OperatorState downstreamState = new OperatorState("", "", operatorIds.get(3), 3, MAX_P);
        for (int i = 0; i < 3; i++) {
            downstreamState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setInputChannelState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    createNewInputChannelStateHandle(
                                                            10, 1, random) // gate 1 only
                                                    )))
                            .build());
        }
        states.put(operatorIds.get(3), downstreamState);

        // Connect all upstreams to downstream
        connectVertices(upstream1, downstream, RANGE, RANGE); // gate 0
        connectVertices(upstream2, downstream, ARBITRARY, RANGE); // gate 1
        connectVertices(upstream3, downstream, ROUND_ROBIN, ROUND_ROBIN); // gate 2

        Map<OperatorID, ExecutionJobVertex> vertices =
                toExecutionVertices(upstream1, upstream2, upstream3, downstream);

        // This should not throw UnsupportedOperationException
        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        // Verify downstream received state
        OperatorSubtaskState downstreamAssignedState =
                getAssignedState(vertices.get(operatorIds.get(3)), operatorIds.get(3), 0);
        assertThat(downstreamAssignedState).isNotNull();
        assertThat(downstreamAssignedState.getInputChannelState()).isNotEmpty();
    }

    @Test
    void testMixedExchangesRescaleAndRebalanceNoStateOnRescale()
            throws JobException, JobExecutionException {
        // Create topology with mixed partitioner types
        JobVertex source = createJobVertex(new OperatorID(), 4);
        JobVertex sink = createJobVertex(new OperatorID(), 2);

        List<OperatorID> operatorIds =
                Stream.of(source, sink)
                        .map(v -> v.getOperatorIDs().get(0).getGeneratedOperatorID())
                        .collect(Collectors.toList());

        // Create state - source has output state
        Map<OperatorID, OperatorState> states = new HashMap<>();
        Random random = new Random();

        OperatorState sourceState = new OperatorState("", "", operatorIds.get(0), 4, MAX_P);
        for (int i = 0; i < 4; i++) {
            sourceState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setResultSubpartitionState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    createNewResultSubpartitionStateHandle(
                                                            10, 0, random))))
                            .build());
        }
        states.put(operatorIds.get(0), sourceState);

        // Sink has input state
        OperatorState sinkState = new OperatorState("", "", operatorIds.get(1), 4, MAX_P);
        for (int i = 0; i < 4; i++) {
            sinkState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setInputChannelState(
                                    new StateObjectCollection<>(
                                            Arrays.asList(
                                                    createNewInputChannelStateHandle(
                                                            10, 0, random))))
                            .build());
        }
        states.put(operatorIds.get(1), sinkState);

        // Connect with RESCALE partitioner
        connectVertices(source, sink, ROUND_ROBIN, ROUND_ROBIN);

        Map<OperatorID, ExecutionJobVertex> vertices = toExecutionVertices(source, sink);

        // This should succeed even with RESCALE partitioner when parallelism changes
        new StateAssignmentOperation(0, new HashSet<>(vertices.values()), states, false, false)
                .assignStates();

        // Verify state was assigned
        OperatorSubtaskState sinkAssignedState =
                getAssignedState(vertices.get(operatorIds.get(1)), operatorIds.get(1), 0);
        assertThat(sinkAssignedState).isNotNull();
    }

    /**
     * Test utility class that manages ResultSubpartitionStateHandles for all operators in a job.
     */
    private static class JobResultSubpartitionHandlers {

        private final Map<OperatorID, Map<Integer, SubtaskResultSubpartitionHandlers>> handlers;

        public JobResultSubpartitionHandlers(List<OperatorID> operatorIDs, int numSubTasks) {
            this.handlers = new HashMap<>(operatorIDs.size() - 1);

            Random random = new Random();
            final OperatorID lastId = operatorIDs.get(operatorIDs.size() - 1);
            for (OperatorID operatorID : operatorIDs) {
                if (operatorID == lastId) {
                    // The last operator does not contain output buffers.
                    return;
                }
                Map<Integer, SubtaskResultSubpartitionHandlers> operatorHandlers = new HashMap<>();
                for (int subtaskIndex = 0; subtaskIndex < numSubTasks; subtaskIndex++) {
                    operatorHandlers.put(
                            subtaskIndex,
                            new SubtaskResultSubpartitionHandlers(random, numSubTasks));
                }
                handlers.put(operatorID, operatorHandlers);
            }
        }

        /**
         * Returns the StateObjectCollection of OutputStateHandles for the specified operator and
         * subtask.
         */
        private StateObjectCollection<OutputStateHandle> getStateObjectCollection(
                OperatorID operatorID, int subtaskIndex) {
            Map<Integer, SubtaskResultSubpartitionHandlers> operatorHandlers =
                    handlers.get(operatorID);
            if (operatorHandlers == null) {
                return StateObjectCollection.empty();
            }

            SubtaskResultSubpartitionHandlers subtaskResultSubpartitionHandlers =
                    operatorHandlers.get(subtaskIndex);
            checkArgument(
                    subtaskResultSubpartitionHandlers != null,
                    "Subtask result subpartition handler not found for subtask %s.",
                    subtaskIndex);
            // Ensure there is output buffer in each subpartition.
            return new StateObjectCollection<>(
                    new ArrayList<>(subtaskResultSubpartitionHandlers.handlers.values()));
        }

        private ResultSubpartitionStateHandle getHandler(
                OperatorID operatorID, int subtaskIndex, int subpartitionIndex) {
            return handlers.get(operatorID).get(subtaskIndex).getHandler(subpartitionIndex);
        }
    }

    /** Test utility class that manages ResultSubpartitionStateHandles for a single subtask. */
    private static class SubtaskResultSubpartitionHandlers {

        // The key is subpartition index
        private final Map<Integer, ResultSubpartitionStateHandle> handlers;

        public SubtaskResultSubpartitionHandlers(Random random, int numSubpartitions) {
            this.handlers = new HashMap<>(numSubpartitions);
            for (int i = 0; i < numSubpartitions; i++) {
                handlers.put(i, createNewResultSubpartitionStateHandle(10, 0, i, random));
            }
        }

        private ResultSubpartitionStateHandle getHandler(int subpartitionIndex) {
            return handlers.get(subpartitionIndex);
        }
    }

    /**
     * A rebalance exchange with in-flight data became a chained forward connection. The output
     * state of the former upstream tail now belongs to the head of the chain, so it has no exchange
     * left. The recovery must be rejected instead of dropping the data silently.
     */
    @Test
    void testChainedOperatorWithInFlightOutputDataIsRejected() throws Exception {
        assertChainedRecoveryRejected(false, 10, 10);
        // The same, but only subtask 1 holds in-flight data.
        assertChainedRecoveryRejected(false, 0, 10);
    }

    /**
     * Same as {@link #testChainedOperatorWithInFlightOutputDataIsRejected()}, but for the input
     * state of the former downstream head, which is now the tail of the chain.
     */
    @Test
    void testChainedOperatorWithInFlightInputDataIsRejected() throws Exception {
        assertChainedRecoveryRejected(true, 10, 10);
        // The same, but only subtask 1 holds in-flight data.
        assertChainedRecoveryRejected(true, 0, 10);
    }

    /**
     * The same chained topology, but the channel state handles carry no offsets. There is no
     * in-flight data to lose, so the recovery must succeed.
     */
    @Test
    void testChainedOperatorWithoutInFlightDataIsAccepted() throws Exception {
        for (boolean inputState : new boolean[] {false, true}) {
            final Map<OperatorID, OperatorState> states = new HashMap<>();
            final ExecutionJobVertex executionJobVertex =
                    createChainedVertexWithChannelState(states, inputState, 0, 0);

            assertThatCode(
                            () ->
                                    new StateAssignmentOperation(
                                                    1,
                                                    Collections.singleton(executionJobVertex),
                                                    states,
                                                    false,
                                                    false)
                                            .assignStates())
                    .doesNotThrowAnyException();
        }
    }

    private static void assertChainedRecoveryRejected(
            boolean inputState, int... numOffsetsPerSubtask) throws Exception {
        final Map<OperatorID, OperatorState> states = new HashMap<>();
        final ExecutionJobVertex executionJobVertex =
                createChainedVertexWithChannelState(states, inputState, numOffsetsPerSubtask);

        assertThatThrownBy(
                        () ->
                                new StateAssignmentOperation(
                                                1,
                                                Collections.singleton(executionJobVertex),
                                                states,
                                                false,
                                                false)
                                        .assignStates())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("data exchanges that hold in-flight data are now chained");
    }

    /**
     * Creates a vertex with parallelism 3 that chains {@code tail} and {@code head}, restored from
     * a checkpoint with one subtask per entry of {@code numOffsetsPerSubtask}. Output state is put
     * on the head and input state on the tail, i.e. on the operator that no longer owns the
     * respective exchange.
     */
    private static ExecutionJobVertex createChainedVertexWithChannelState(
            Map<OperatorID, OperatorState> states, boolean inputState, int... numOffsetsPerSubtask)
            throws Exception {
        final OperatorID tail = new OperatorID();
        final OperatorID head = new OperatorID();
        final int oldParallelism = numOffsetsPerSubtask.length;
        final Random random = new Random();

        final OperatorState tailState = new OperatorState(null, null, tail, oldParallelism, MAX_P);
        final OperatorState headState = new OperatorState(null, null, head, oldParallelism, MAX_P);
        for (int i = 0; i < oldParallelism; i++) {
            final OperatorSubtaskState withChannelState =
                    inputState
                            ? OperatorSubtaskState.builder()
                                    .setInputChannelState(
                                            new StateObjectCollection<>(
                                                    asList(
                                                            createNewInputChannelStateHandle(
                                                                    numOffsetsPerSubtask[i],
                                                                    random))))
                                    .build()
                            : OperatorSubtaskState.builder()
                                    .setResultSubpartitionState(
                                            new StateObjectCollection<>(
                                                    asList(
                                                            createNewResultSubpartitionStateHandle(
                                                                    numOffsetsPerSubtask[i],
                                                                    random))))
                                    .build();
            final OperatorSubtaskState empty = OperatorSubtaskState.builder().build();
            tailState.putState(i, inputState ? withChannelState : empty);
            headState.putState(i, inputState ? empty : withChannelState);
        }
        states.put(tail, tailState);
        states.put(head, headState);

        // JobVertex operator IDs are ordered tail-first, matching StreamingJobGraphGenerator.
        final JobVertex jobVertex =
                new JobVertex(
                        "chained",
                        new JobVertexID(),
                        asList(
                                OperatorIDPair.generatedIDOnly(tail),
                                OperatorIDPair.generatedIDOnly(head)));
        jobVertex.setInvokableClass(NoOpInvokable.class);
        jobVertex.setParallelism(3);
        return ExecutionGraphTestUtils.getExecutionJobVertex(jobVertex);
    }

    /**
     * The in-flight data of all outputs of a chain is stored on its tail. After the chain was
     * split, the tail holds output state for a result partition that its vertex no longer produces,
     * e.g. the side output of an upstream operator. The recovery must be rejected instead of
     * dropping the data silently.
     */
    @Test
    void testOutputStateOfUnproducedResultPartitionIsRejected() throws Exception {
        for (int newParallelism : new int[] {2, 3}) {
            // No produced partition at all, state for partition 0.
            assertUnproducedResultPartitionRejected(0, 0, newParallelism, 10, 10);
            // One produced partition, state for partition 1.
            assertUnproducedResultPartitionRejected(1, 1, newParallelism, 10, 10);
            // The same, but only subtask 1 holds in-flight data.
            assertUnproducedResultPartitionRejected(0, 0, newParallelism, 0, 10);
            assertUnproducedResultPartitionRejected(1, 1, newParallelism, 0, 10);
        }
    }

    /**
     * The same topologies, but the channel state handles carry no offsets. There is no in-flight
     * data to lose, so the recovery must succeed.
     */
    @Test
    void testOutputStateOfUnproducedResultPartitionWithoutInFlightDataIsAccepted()
            throws Exception {
        for (int newParallelism : new int[] {2, 3}) {
            for (int numProducedPartitions : new int[] {0, 1}) {
                final Map<OperatorID, OperatorState> states = new HashMap<>();
                final Set<ExecutionJobVertex> vertices =
                        createVertexWithOutputState(
                                states,
                                numProducedPartitions,
                                numProducedPartitions,
                                newParallelism,
                                0,
                                0);

                assertThatCode(
                                () ->
                                        new StateAssignmentOperation(
                                                        1, vertices, states, false, false)
                                                .assignStates())
                        .doesNotThrowAnyException();
            }
        }
    }

    private void assertUnproducedResultPartitionRejected(
            int numProducedPartitions,
            int statePartitionIndex,
            int newParallelism,
            int... numOffsetsPerSubtask)
            throws Exception {
        final Map<OperatorID, OperatorState> states = new HashMap<>();
        final Set<ExecutionJobVertex> vertices =
                createVertexWithOutputState(
                        states,
                        numProducedPartitions,
                        statePartitionIndex,
                        newParallelism,
                        numOffsetsPerSubtask);

        assertThatThrownBy(
                        () ->
                                new StateAssignmentOperation(1, vertices, states, false, false)
                                        .assignStates())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("its tail no longer produces the result partitions")
                .hasMessageContaining("[" + statePartitionIndex + "]");
    }

    /**
     * Creates a vertex that produces {@code numProducedPartitions} result partitions and is
     * restored with {@code newParallelism} from a checkpoint with parallelism {@code
     * numOffsetsPerSubtask.length}, in which subtask {@code i} of its operator holds output state
     * for {@code statePartitionIndex} with {@code numOffsetsPerSubtask[i]} offsets.
     */
    private Set<ExecutionJobVertex> createVertexWithOutputState(
            Map<OperatorID, OperatorState> states,
            int numProducedPartitions,
            int statePartitionIndex,
            int newParallelism,
            int... numOffsetsPerSubtask)
            throws Exception {
        final OperatorID operatorID = new OperatorID();
        final int oldParallelism = numOffsetsPerSubtask.length;
        final Random random = new Random();

        final OperatorState operatorState =
                new OperatorState(null, null, operatorID, oldParallelism, MAX_P);
        for (int i = 0; i < oldParallelism; i++) {
            operatorState.putState(
                    i,
                    OperatorSubtaskState.builder()
                            .setResultSubpartitionState(
                                    new StateObjectCollection<>(
                                            asList(
                                                    createNewResultSubpartitionStateHandle(
                                                            numOffsetsPerSubtask[i],
                                                            statePartitionIndex,
                                                            random))))
                            .build());
        }
        states.put(operatorID, operatorState);

        final JobVertex[] jobVertices = new JobVertex[numProducedPartitions + 1];
        jobVertices[0] = createJobVertex(operatorID, newParallelism);
        for (int i = 1; i < jobVertices.length; i++) {
            jobVertices[i] = createJobVertex(new OperatorID(), oldParallelism);
            connectVertices(jobVertices[0], jobVertices[i], ARBITRARY, ROUND_ROBIN);
        }
        return new HashSet<>(toExecutionVertices(jobVertices).values());
    }
}
