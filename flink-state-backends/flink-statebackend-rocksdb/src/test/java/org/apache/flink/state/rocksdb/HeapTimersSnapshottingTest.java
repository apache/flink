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

package org.apache.flink.state.rocksdb;

import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.checkpoint.SnapshotType;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend.PriorityQueueStateType;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The tests verify that {@link PriorityQueueStateType#HEAP heap timers} are not serialized into raw
 * keyed operator state when taking a canonical savepoint, but they are serialized for checkpoints
 * and native savepoints. Those two consist of RocksDB files, which do not contain the heap timers.
 */
class HeapTimersSnapshottingTest {

    @TempDir private File temporaryFolder;

    @Test
    void testNotSerializingTimersInRawStateForSavepoints() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> testHarness =
                getTestHarness()) {
            EmbeddedRocksDBStateBackend backend = new EmbeddedRocksDBStateBackend();
            backend.setPriorityQueueStateType(PriorityQueueStateType.HEAP);
            testHarness.setStateBackend(backend);
            testHarness.setCheckpointStorage(
                    new FileSystemCheckpointStorage(temporaryFolder.toURI()));
            testHarness.open();
            testHarness.processElement(0, 0L);

            OperatorSubtaskState state =
                    testHarness
                            .snapshotWithLocalState(
                                    0L, 1L, SavepointType.savepoint(SavepointFormatType.CANONICAL))
                            .getJobManagerOwnedState();
            assertThat(state.getRawKeyedState()).isEmpty();
        }
    }

    @Test
    void testSerializingTimersInRawStateForCheckpoints() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> testHarness =
                getTestHarness()) {
            EmbeddedRocksDBStateBackend backend = new EmbeddedRocksDBStateBackend();
            backend.setPriorityQueueStateType(PriorityQueueStateType.HEAP);
            testHarness.setStateBackend(backend);
            testHarness.setCheckpointStorage(
                    new FileSystemCheckpointStorage(temporaryFolder.toURI()));
            testHarness.open();
            testHarness.processElement(0, 0L);

            OperatorSubtaskState state =
                    testHarness
                            .snapshotWithLocalState(0L, 1L, CheckpointType.CHECKPOINT)
                            .getJobManagerOwnedState();
            assertThat(state.getRawKeyedState()).isNotEmpty();
        }
    }

    @ParameterizedTest
    @MethodSource("snapshotTypes")
    void testTimersFireAfterRestore(SnapshotType snapshotType) throws Exception {
        final OperatorSubtaskState state;
        try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> testHarness =
                getTestHarness()) {
            configureHeapTimers(testHarness);
            testHarness.open();
            testHarness.processElement(0, 0L);
            testHarness.processElement(1, 0L);
            state =
                    testHarness
                            .snapshotWithLocalState(0L, 1L, snapshotType)
                            .getJobManagerOwnedState();
        }

        try (KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> testHarness =
                getTestHarness()) {
            configureHeapTimers(testHarness);
            testHarness.initializeState(state);
            testHarness.open();
            testHarness.processWatermark(0L);

            assertThat(testHarness.extractOutputValues()).containsExactlyInAnyOrder(0, 1);
        }
    }

    private static Stream<SnapshotType> snapshotTypes() {
        return Stream.of(
                CheckpointType.CHECKPOINT,
                SavepointType.savepoint(SavepointFormatType.CANONICAL),
                SavepointType.savepoint(SavepointFormatType.NATIVE),
                SavepointType.terminate(SavepointFormatType.NATIVE));
    }

    private void configureHeapTimers(
            KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> testHarness) {
        EmbeddedRocksDBStateBackend backend = new EmbeddedRocksDBStateBackend();
        backend.setPriorityQueueStateType(PriorityQueueStateType.HEAP);
        testHarness.setStateBackend(backend);
        testHarness.setCheckpointStorage(new FileSystemCheckpointStorage(temporaryFolder.toURI()));
    }

    private KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> getTestHarness()
            throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(
                        new KeyedProcessFunction<Integer, Integer, Integer>() {
                            @Override
                            public void processElement(
                                    Integer value, Context ctx, Collector<Integer> out) {
                                ctx.timerService().registerEventTimeTimer(0L);
                            }

                            @Override
                            public void onTimer(
                                    long timestamp, OnTimerContext ctx, Collector<Integer> out) {
                                out.collect(ctx.getCurrentKey());
                            }
                        }),
                (KeySelector<Integer, Integer>) value -> value,
                BasicTypeInfo.INT_TYPE_INFO,
                1,
                1,
                0);
    }
}
