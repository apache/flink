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

package org.apache.flink.state.changelog;

import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.changelog.ChangelogStateBackendHandle;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.runtime.state.v2.adaptor.AsyncKeyedStateBackendAdaptor;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend.PriorityQueueStateType;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that timers survive checkpoints of the {@link ChangelogStateBackend} over RocksDB, also if
 * they are on the heap and therefore not part of the materialized RocksDB files.
 */
class ChangelogTimersRestoreTest {

    private static final int MAX_PARALLELISM = 16;
    private static final boolean CHANGELOG = true;
    private static final boolean NO_CHANGELOG = false;

    private static final int[] NONE = {};

    @TempDir private Path temporaryFolder;

    private PriorityQueueStateType timerType = PriorityQueueStateType.HEAP;
    private boolean incremental = false;

    @ParameterizedTest
    @CsvSource({"HEAP,true", "HEAP,false", "ROCKSDB,true", "ROCKSDB,false"})
    void testCheckpointAfterMaterialization(PriorityQueueStateType timerType, boolean incremental)
            throws Exception {
        this.timerType = timerType;
        this.incremental = incremental;
        OperatorSubtaskState state = runJob(null, CHANGELOG, 1, new int[] {1, 2, 3}, NONE);
        assertThat(firedTimers(state, CHANGELOG, 1)).containsExactlyInAnyOrder(1, 2, 3);
    }

    @ParameterizedTest
    @EnumSource(PriorityQueueStateType.class)
    void testTimersChangedAfterMaterialization(PriorityQueueStateType timerType) throws Exception {
        this.timerType = timerType;
        // 2 is deleted, 1 is registered again and 4 is new
        OperatorSubtaskState state =
                runJob(null, CHANGELOG, 1, new int[] {1, 2, 3}, new int[] {-2, 1, 4});
        assertThat(firedTimers(state, CHANGELOG, 1)).containsExactlyInAnyOrder(1, 3, 4);
    }

    @Test
    void testTimerInRawStateAndChangelogFiresOnce() throws Exception {
        OperatorSubtaskState state = runJob(null, CHANGELOG, 1, null, new int[] {1, 2, 3});
        assertThat(state.getRawKeyedState()).isNotEmpty();
        assertThat(getChangelogHandle(state).getNonMaterializedStateHandles()).isNotEmpty();
        assertThat(firedTimers(state, CHANGELOG, 1)).containsExactlyInAnyOrder(1, 2, 3);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void testRepeatedCheckpointsAndRescaling(int parallelism) throws Exception {
        OperatorSubtaskState state =
                runJob(null, CHANGELOG, 2, new int[] {1, 2, 3, 4, 5, 6}, new int[] {7, 8});
        // without a materialization, so that the change log starts with the restored timers
        state = runJob(state, CHANGELOG, 2, null, new int[] {-1, -7, 9});
        state = runJob(state, CHANGELOG, parallelism, null, new int[] {-2, 10});
        assertThat(firedTimers(state, CHANGELOG, parallelism))
                .containsExactlyInAnyOrder(3, 4, 5, 6, 8, 9, 10);
        assertThat(firedTimers(state, CHANGELOG, 1))
                .containsExactlyInAnyOrder(3, 4, 5, 6, 8, 9, 10);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testEnableChangelog(int parallelism) throws Exception {
        OperatorSubtaskState state =
                runJob(null, NO_CHANGELOG, 2, null, new int[] {1, 2, 3, 4, 5, 6});
        state = runJob(state, CHANGELOG, 1, null, new int[] {-2});
        assertThat(firedTimers(state, CHANGELOG, parallelism))
                .containsExactlyInAnyOrder(1, 3, 4, 5, 6);
    }

    @Test
    void testDisableChangelog() throws Exception {
        OperatorSubtaskState state = runJob(null, CHANGELOG, 1, new int[] {1, 2, 3}, new int[] {4});
        state = runJob(state, NO_CHANGELOG, 1, null, new int[] {-2, 5});
        assertThat(firedTimers(state, NO_CHANGELOG, 1)).containsExactlyInAnyOrder(1, 3, 4, 5);
    }

    @Test
    void testAsyncStateAdaptorAsksForRawTimers() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness =
                restore(null, CHANGELOG, 1, 0)) {
            AsyncKeyedStateBackendAdaptor<Integer> adaptor =
                    new AsyncKeyedStateBackendAdaptor<>(
                            (ChangelogKeyedStateBackend<Integer>)
                                    harness.getOperator().<Integer>getKeyedStateBackend());
            assertThat(adaptor.requiresLegacySynchronousTimerSnapshots(CheckpointType.CHECKPOINT))
                    .isTrue();
        }
    }

    /**
     * Runs all subtasks of a job and returns the state of a checkpoint at the end.
     *
     * @param valuesBeforeMaterialization or null to not materialize
     */
    private OperatorSubtaskState runJob(
            @Nullable OperatorSubtaskState restoredState,
            boolean changelog,
            int parallelism,
            @Nullable int[] valuesBeforeMaterialization,
            int[] values)
            throws Exception {
        OperatorSubtaskState[] states = new OperatorSubtaskState[parallelism];
        for (int subtask = 0; subtask < parallelism; subtask++) {
            try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness =
                    restore(restoredState, changelog, parallelism, subtask)) {
                if (valuesBeforeMaterialization != null) {
                    process(harness, valuesBeforeMaterialization);
                    materialize(harness);
                }
                process(harness, values);
                states[subtask] = harness.snapshot(1L, 1L);
                if (valuesBeforeMaterialization != null) {
                    assertThat(getChangelogHandle(states[subtask]).getMaterializedStateHandles())
                            .isNotEmpty();
                }
            }
        }
        return AbstractStreamOperatorTestHarness.repackageState(states);
    }

    private List<Integer> firedTimers(
            OperatorSubtaskState state, boolean changelog, int parallelism) throws Exception {
        List<Integer> result = new ArrayList<>();
        for (int subtask = 0; subtask < parallelism; subtask++) {
            try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness =
                    restore(state, changelog, parallelism, subtask)) {
                harness.processWatermark(0L);
                result.addAll(harness.extractOutputValues());
            }
        }
        return result;
    }

    private static void process(
            KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness, int[] values)
            throws Exception {
        TaskInfo task = harness.getEnvironment().getTaskInfo();
        for (int value : values) {
            int subtask =
                    KeyGroupRangeAssignment.assignKeyToParallelOperator(
                            Math.abs(value), MAX_PARALLELISM, task.getNumberOfParallelSubtasks());
            if (subtask == task.getIndexOfThisSubtask()) {
                harness.processElement(value, 0L);
            }
        }
    }

    private static void materialize(
            KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness) {
        CompletableFuture<Void> failure = new CompletableFuture<>();
        ChangelogStateBackendTestUtils.periodicMaterializationManager(
                        (ChangelogKeyedStateBackend<Integer>)
                                harness.getOperator().<Integer>getKeyedStateBackend(),
                        UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup(),
                        failure)
                .triggerMaterialization();
        assertThat(failure).isNotDone();
    }

    private static ChangelogStateBackendHandle getChangelogHandle(OperatorSubtaskState state) {
        assertThat(state.getManagedKeyedState()).hasSize(1);
        return (ChangelogStateBackendHandle) state.getManagedKeyedState().iterator().next();
    }

    private KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> restore(
            @Nullable OperatorSubtaskState state, boolean changelog, int parallelism, int subtask)
            throws Exception {
        KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new TimerFunction()),
                        Math::abs,
                        Types.INT,
                        MAX_PARALLELISM,
                        parallelism,
                        subtask);
        EmbeddedRocksDBStateBackend rocksDB = new EmbeddedRocksDBStateBackend(incremental);
        rocksDB.setPriorityQueueStateType(timerType);
        StateBackend stateBackend = changelog ? new ChangelogStateBackend(rocksDB) : rocksDB;
        harness.setStateBackend(stateBackend);
        harness.setCheckpointStorage(new FileSystemCheckpointStorage(temporaryFolder.toUri()));
        // materializations are triggered by the tests
        harness.getExecutionConfig().enablePeriodicMaterialize(false);
        if (state != null) {
            harness.initializeState(
                    AbstractStreamOperatorTestHarness.repartitionOperatorState(
                            state, MAX_PARALLELISM, parallelism, parallelism, subtask));
        }
        harness.open();
        return harness;
    }

    /** Registers a timer for a positive value and deletes the one of a negative value. */
    private static class TimerFunction extends KeyedProcessFunction<Integer, Integer, Integer> {

        private transient ValueState<Integer> lastValue;

        @Override
        public void open(OpenContext openContext) {
            lastValue =
                    getRuntimeContext()
                            .getState(new ValueStateDescriptor<>("lastValue", Types.INT));
        }

        @Override
        public void processElement(Integer value, Context ctx, Collector<Integer> out)
                throws Exception {
            lastValue.update(value);
            if (value > 0) {
                ctx.timerService().registerEventTimeTimer(0L);
            } else {
                ctx.timerService().deleteEventTimeTimer(0L);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<Integer> out) {
            out.collect(ctx.getCurrentKey());
        }
    }
}
