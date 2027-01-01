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
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend.PriorityQueueStateType;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that timers survive checkpoints of the {@link ChangelogStateBackend} over RocksDB, also if
 * they are on the heap and therefore restored from raw keyed state.
 */
class ChangelogTimersRestoreTest {

    private static final int MAX_PARALLELISM = 16;
    private static final boolean CHANGELOG = true;
    private static final boolean NO_CHANGELOG = false;

    @TempDir private Path temporaryFolder;

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testEnableChangelog(int parallelism) throws Exception {
        OperatorSubtaskState state = runJob(null, NO_CHANGELOG, 2, new int[] {1, 2, 3, 4, 5, 6});
        state = runJob(state, CHANGELOG, 1, new int[] {-2});
        assertThat(firedTimers(state, CHANGELOG, parallelism))
                .containsExactlyInAnyOrder(1, 3, 4, 5, 6);
    }

    /** Runs all subtasks of a job and returns the state of a checkpoint at the end. */
    private OperatorSubtaskState runJob(
            @Nullable OperatorSubtaskState restoredState,
            boolean changelog,
            int parallelism,
            int[] values)
            throws Exception {
        OperatorSubtaskState[] states = new OperatorSubtaskState[parallelism];
        for (int subtask = 0; subtask < parallelism; subtask++) {
            try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness =
                    restore(restoredState, changelog, parallelism, subtask)) {
                process(harness, values);
                states[subtask] = harness.snapshot(1L, 1L);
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
        EmbeddedRocksDBStateBackend rocksDB = new EmbeddedRocksDBStateBackend();
        rocksDB.setPriorityQueueStateType(PriorityQueueStateType.HEAP);
        StateBackend stateBackend = changelog ? new ChangelogStateBackend(rocksDB) : rocksDB;
        harness.setStateBackend(stateBackend);
        harness.setCheckpointStorage(new FileSystemCheckpointStorage(temporaryFolder.toUri()));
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
