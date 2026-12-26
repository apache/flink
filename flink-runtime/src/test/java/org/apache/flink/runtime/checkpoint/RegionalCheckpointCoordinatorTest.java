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
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.OperatorID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Exercises asynchronous correction and fencing of pending coordinator snapshots. */
class RegionalCheckpointCoordinatorTest extends RegionalCheckpointTestFixture {

    private final OperatorID sourceId = OperatorID.fromJobVertexID(source);
    private final OperatorCoordinatorCheckpointContext context =
            mock(OperatorCoordinatorCheckpointContext.class);
    private final AtomicReference<CompletableFuture<byte[]>> correction = new AtomicReference<>();

    private void begin(boolean supported) throws Exception {
        when(context.operatorId()).thenReturn(sourceId);
        when(context.currentParallelism()).thenReturn(2);
        when(context.maxParallelism()).thenReturn(128);
        when(context.supportsRegionCheckpoint()).thenReturn(supported);
        doAnswer(
                        call -> {
                            CompletableFuture<byte[]> snapshot = call.getArgument(1);
                            snapshot.complete(new byte[] {7});
                            return null;
                        })
                .when(context)
                .checkpointCoordinator(anyLong(), any());
        doAnswer(
                        call -> {
                            correction.set(call.getArgument(3));
                            return null;
                        })
                .when(context)
                .checkpointCoordinatorForRegionFallback(anyLong(), anyLong(), any(), any());
        start(context);
        global();
    }

    @Test
    void waitsForCorrectionAndUsesOperatorIdsForIdenticallyNamedVertices() throws Exception {
        begin(true);
        PendingCheckpoint checkpoint = failFirstRegion();
        assertThat(checkpoint.getCompletionFuture()).isNotDone();
        assertThat(coordinator.getSuccessfulCheckpoints()).hasSize(1);
        verify(context).checkpointCoordinatorForRegionFallback(2L, 1L, Set.of(0), correction.get());
        assertThat(checkpoint.getRegionalPlan().getInfo().getFallbackCheckpointSubtasks().get(1L))
                .containsExactlyInAnyOrder(
                        sourceId.toHexString() + "#0",
                        OperatorID.fromJobVertexID(sink).toHexString() + "#0");
        correction.get().complete(new byte[] {8});
        CompletedCheckpoint result = completed(checkpoint);
        assertThat(result.getOperatorStates().get(sourceId).getCoordinatorState().getData())
                .containsExactly(8);
        verify(context)
                .notifyRegionalCheckpointComplete(1L, RegionalCheckpointInfo.globalCheckpoint());
        verify(context).notifyRegionalCheckpointFallback(2L, 1L);
        verify(context, never()).notifyCheckpointComplete(2L);
    }

    @Test
    void refusesToBorrowFromAnUnsupportedCoordinator() throws Exception {
        begin(false);
        assertThat(failFirstRegion().getCompletionFuture()).isCompletedExceptionally();
        assertThat(coordinator.getSuccessfulCheckpoints()).hasSize(1);
        assertThat(correction.get()).isNull();
        verify(context).notifyCheckpointAborted(2L);
    }

    @Test
    void correctionFailureAbortsAndKeepsThePreviousState() throws Exception {
        begin(true);
        PendingCheckpoint pending = failFirstRegion();
        correction.get().completeExceptionally(new IOException("cannot correct snapshot"));
        timer.triggerAll();
        assertThat(pending.getCompletionFuture()).isCompletedExceptionally();
        verify(context).notifyCheckpointAborted(2L);
        assertThat(
                        coordinator
                                .getCheckpointStore()
                                .getLatestCheckpoint()
                                .getOperatorStates()
                                .get(sourceId)
                                .getCoordinatorState()
                                .getData())
                .containsExactly(7);
    }

    @Test
    void ignoresLateCorrectionAfterAbort() throws Exception {
        begin(true);
        PendingCheckpoint checkpoint = failFirstRegion();
        coordinator.abortPendingCheckpoints(
                new CheckpointException(CheckpointFailureReason.JOB_FAILOVER_REGION));
        correction.get().complete(new byte[] {8});
        timer.triggerAll();
        assertThat(checkpoint.getCompletionFuture()).isCompletedExceptionally();
        assertThat(coordinator.getSuccessfulCheckpoints()).hasSize(1);
        verify(context, never()).notifyRegionalCheckpointFallback(anyLong(), anyLong());
    }

    @Test
    void savepointDeclineAbortsEvenWithAvailableHistory(@TempDir Path path) throws Exception {
        begin(true);
        CompletableFuture<CompletedCheckpoint> result =
                coordinator.triggerSavepoint(
                        path.toUri().toString(), SavepointFormatType.CANONICAL);
        timer.triggerAll();
        assertThat(coordinator.getPendingCheckpoints()).hasSize(1);
        decline(coordinator.getPendingCheckpoints().values().iterator().next(), source, 0);
        assertThat(result).isCompletedExceptionally();
        assertThat(correction.get()).isNull();
    }
}
