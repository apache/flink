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

package org.apache.flink.runtime.source.coordinator;

import org.apache.flink.api.connector.source.mocks.MockSourceSplit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks the recovered enumerator and the live assignment history separately. */
class SourceCoordinatorRegionalCheckpointTest extends SourceCoordinatorTestBase {
    @BeforeEach
    void prepareReaders() throws Exception {
        sourceReady();
        registerReader(0);
        registerReader(1);
        addTestingSplitSet(6);
        getEnumerator().executeAssignOneSplit(0);
        snapshot(100);
        sourceCoordinator.notifyCheckpointComplete(100);
        getEnumerator().executeAssignOneSplit(0);
        getEnumerator().executeAssignOneSplit(1);
        snapshot(101);
    }

    @Test
    void cannotCorrectASnapshotThatWasNotRetained() throws Exception {
        CompletableFuture<byte[]> snapshot = new CompletableFuture<>();
        sourceCoordinator.checkpointCoordinator(102, snapshot);
        snapshot.get();
        assertThatThrownBy(() -> correct(102, 100, 0))
                .hasRootCauseMessage("Missing original source snapshot for checkpoint 102");
    }

    @Test
    void restoresOnlyFallbackAssignmentsAsOfTheOriginalBarrier() throws Exception {
        // Changes on either reader after the barrier must not affect the serialized cut.
        getEnumerator().executeAssignOneSplit(0);
        getEnumerator().executeAssignOneSplit(1);
        getEnumerator().addNewSplits(new MockSourceSplit(6));

        byte[] corrected = correct(101, 100, 0);
        assertThat(getEnumerator().getUnassignedSplits())
                .extracting(MockSourceSplit::splitId)
                .containsExactlyInAnyOrder("5", "6");
        assertRestoredSplits(101, corrected, "1", "3", "4", "5");
    }

    @Test
    void repeatedFallbackPreservesSplitsUntilReaderCatchesUp() throws Exception {
        correct(101, 100, 0);
        sourceCoordinator.notifyRegionalCheckpointFallback(101, 100);
        getEnumerator().executeAssignOneSplit(0);
        snapshot(102);
        assertRestoredSplits(102, correct(102, 101, 0), "1", "3", "4", "5");
        sourceCoordinator.notifyRegionalCheckpointFallback(102, 101);
        snapshot(103);
        sourceCoordinator.notifyCheckpointComplete(103);
        waitForCoordinatorToProcessActions();
        assertThat(splitSplitAssignmentTracker.getAndRemoveUncheckpointedAssignment(0, 103))
                .isEmpty();
    }

    @Test
    void localRecoveryReturnsOutstandingAssignmentsOnce() throws Exception {
        correct(101, 100, 0);
        sourceCoordinator.notifyRegionalCheckpointFallback(101, 100);
        waitForCoordinatorToProcessActions();
        assertThat(splitSplitAssignmentTracker.getAndRemoveUncheckpointedAssignment(0, 101))
                .extracting(MockSourceSplit::splitId)
                .containsExactly("1");
        assertThat(splitSplitAssignmentTracker.getAndRemoveUncheckpointedAssignment(0, 101))
                .isEmpty();
        assertThat(splitSplitAssignmentTracker.getAndRemoveUncheckpointedAssignment(1, 101))
                .isEmpty();
    }

    @Test
    void failedCorrectionDoesNotChangeLaterRecovery() throws Exception {
        correct(101, 100, 0);
        sourceCoordinator.notifyCheckpointAborted(101);
        snapshot(102);
        assertRestoredSplits(102, correct(102, 100, 1), "2", "3", "4", "5");
        assertThat(getEnumerator().getSuccessfulCheckpoints()).containsExactly(100L);
    }

    @Test
    void overlapDoesNotLoseNewerAssignments() throws Exception {
        getEnumerator().executeAssignOneSplit(0);
        snapshot(102);
        correct(101, 100, 0);
        sourceCoordinator.notifyRegionalCheckpointFallback(101, 100);
        assertRestoredSplits(102, correct(102, 101, 0), "1", "3", "4", "5");
    }

    private void snapshot(long id) throws Exception {
        CompletableFuture<byte[]> snapshot = new CompletableFuture<>();
        sourceCoordinator.checkpointCoordinator(id, snapshot, true);
        snapshot.get();
    }

    private byte[] correct(long current, long previous, int subtask) throws Exception {
        CompletableFuture<byte[]> corrected = new CompletableFuture<>();
        sourceCoordinator.checkpointCoordinatorForRegionFallback(
                current, previous, Set.of(subtask), corrected);
        return corrected.get();
    }

    private void assertRestoredSplits(long checkpointId, byte[] snapshot, String... splits)
            throws Exception {
        SourceCoordinator<MockSourceSplit, Set<MockSourceSplit>> restored =
                getNewSourceCoordinator();
        restored.resetToCheckpoint(checkpointId, snapshot);
        assertThat(restored.getEnumerator().snapshotState(checkpointId))
                .extracting(MockSourceSplit::splitId)
                .containsExactlyInAnyOrder(splits);
    }
}
