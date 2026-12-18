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

package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.io.network.api.EndOfData;
import org.apache.flink.runtime.io.network.api.StopMode;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.CompletingCheckpointResponder;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a task whose operators emit records on the final checkpoint's {@code
 * notifyCheckpointComplete} (see {@link StreamConfig#isEmittingRecordsOnFinalCheckpoint()})
 * broadcasts {@code EndOfData} only after those records.
 */
class StreamTaskDeferredEndOfDataTest {

    private static final String MARKER = "emitted-on-final-checkpoint";

    @Test
    void testEndOfDataDeferredUntilFinalCheckpointRecordsAreEmitted() throws Exception {
        final CompletingCheckpointResponder checkpointResponder =
                new CompletingCheckpointResponder();
        try (StreamTaskMailboxTestHarness<String> harness =
                createHarness(
                        checkpointResponder,
                        config -> config.setEmittingRecordsOnFinalCheckpoint(true))) {
            checkpointResponder.setHandlers(
                    harness.streamTask::notifyCheckpointCompleteAsync,
                    harness.streamTask::notifyCheckpointAbortAsync);

            harness.processEvent(new EndOfData(StopMode.DRAIN), 0, 0);
            harness.processAll();
            assertThat(harness.getOutput()).doesNotContain(new EndOfData(StopMode.DRAIN));

            processMailTillCheckpointSucceeds(harness, triggerCheckpoint(harness, 2L));
            // Notify directly instead of waiting for the responder's asynchronous callback.
            harness.streamTask.notifyCheckpointCompleteAsync(2L);
            harness.processAll();
            assertThat(harness.getOutput())
                    .containsSubsequence(new StreamRecord<>(MARKER), new EndOfData(StopMode.DRAIN));
        }
    }

    @Test
    void testDeferredEndOfDataNotFlushedUntilFinalCheckpointCompletes() throws Exception {
        final CompletingCheckpointResponder checkpointResponder =
                new CompletingCheckpointResponder();
        // Checkpoint 2 never completes, only checkpoint 3 does.
        checkpointResponder.completeCheckpoints(Collections.singletonList(3L));
        try (StreamTaskMailboxTestHarness<String> harness =
                createHarness(
                        checkpointResponder,
                        config -> config.setEmittingRecordsOnFinalCheckpoint(true))) {
            checkpointResponder.setHandlers(
                    harness.streamTask::notifyCheckpointCompleteAsync,
                    harness.streamTask::notifyCheckpointAbortAsync);

            harness.processEvent(new EndOfData(StopMode.DRAIN), 0, 0);
            harness.processAll();
            triggerCheckpoint(harness, 2L);
            harness.processAll();
            assertThat(harness.getOutput())
                    .doesNotContain(new EndOfData(StopMode.DRAIN), new StreamRecord<>(MARKER));

            processMailTillCheckpointSucceeds(harness, triggerCheckpoint(harness, 3L));
            // Notify directly instead of waiting for the responder's asynchronous callback.
            harness.streamTask.notifyCheckpointCompleteAsync(3L);
            harness.processAll();
            assertThat(harness.getOutput())
                    .containsSubsequence(new StreamRecord<>(MARKER), new EndOfData(StopMode.DRAIN));
        }
    }

    @Test
    void testEndOfDataNotDeferredWithoutFinalCheckpointRecords() throws Exception {
        assertEndOfDataNotDeferred(StopMode.DRAIN, config -> {});
    }

    @Test
    void testEndOfDataNotDeferredWithoutCheckpointsAfterTasksFinish() throws Exception {
        assertEndOfDataNotDeferred(
                StopMode.DRAIN,
                config -> {
                    config.setEmittingRecordsOnFinalCheckpoint(true);
                    config.getConfiguration()
                            .set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, false);
                });
    }

    @Test
    void testEndOfDataNotDeferredWhenNotDraining() throws Exception {
        assertEndOfDataNotDeferred(
                StopMode.NO_DRAIN, config -> config.setEmittingRecordsOnFinalCheckpoint(true));
    }

    private static void assertEndOfDataNotDeferred(
            StopMode stopMode, Consumer<StreamConfig> configModifier) throws Exception {
        try (StreamTaskMailboxTestHarness<String> harness =
                createHarness(new CompletingCheckpointResponder(), configModifier)) {
            harness.processEvent(new EndOfData(stopMode), 0, 0);
            harness.processAll();

            assertThat(harness.getOutput()).contains(new EndOfData(stopMode));
        }
    }

    private static StreamTaskMailboxTestHarness<String> createHarness(
            CompletingCheckpointResponder checkpointResponder,
            Consumer<StreamConfig> configModifier)
            throws Exception {
        return new StreamTaskMailboxTestHarnessBuilder<>(
                        OneInputStreamTask::new, BasicTypeInfo.STRING_TYPE_INFO)
                .addInput(BasicTypeInfo.STRING_TYPE_INFO, 1)
                .setCollectNetworkEvents()
                .addJobConfig(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(1))
                .setCheckpointResponder(checkpointResponder)
                .modifyStreamConfig(configModifier)
                .setupOperatorChain(new EmitOnFinalCheckpointOperator())
                .finishForSingletonOperatorChain(StringSerializer.INSTANCE)
                .build();
    }

    private static CompletableFuture<Boolean> triggerCheckpoint(
            StreamTaskMailboxTestHarness<String> harness, long checkpointId) {
        harness.getTaskStateManager().getWaitForReportLatch().reset();
        return harness.getStreamTask()
                .triggerCheckpointAsync(
                        new CheckpointMetaData(checkpointId, checkpointId * 1000),
                        CheckpointOptions.forCheckpointWithDefaultLocation());
    }

    private static void processMailTillCheckpointSucceeds(
            StreamTaskMailboxTestHarness<String> harness, Future<Boolean> checkpointFuture)
            throws Exception {
        while (!checkpointFuture.isDone()) {
            harness.processSingleStep();
        }
        harness.getTaskStateManager().getWaitForReportLatch().await();
    }

    /**
     * Operator that emits a record on every {@code notifyCheckpointComplete}, mirroring how {@code
     * CommitterOperator} forwards committables downstream.
     */
    private static class EmitOnFinalCheckpointOperator extends AbstractStreamOperator<String>
            implements OneInputStreamOperator<String, String> {

        @Override
        public void processElement(StreamRecord<String> element) {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            super.notifyCheckpointComplete(checkpointId);
            output.collect(new StreamRecord<>(MARKER));
        }
    }
}
