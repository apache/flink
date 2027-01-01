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

package org.apache.flink.api.connector.source.mocks;

import org.apache.flink.api.common.state.RegionalCheckpointInfo;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.core.io.InputStatus;

import javax.annotation.concurrent.GuardedBy;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** A mock {@link SourceReader} for unit tests. */
public class MockSourceReader implements SourceReader<Integer, MockSourceSplit> {
    private final Set<String> pausedSplits = new HashSet<>();
    private final List<MockSourceSplit> assignedSplits = new ArrayList<>();
    private final List<SourceEvent> receivedSourceEvents = new ArrayList<>();
    private final List<Long> completedCheckpoints = new ArrayList<>();
    private final Map<Long, RegionalCheckpointInfo> regionalCheckpoints = new HashMap<>();
    private final Map<Long, Long> checkpointFallbacks = new HashMap<>();
    private final List<Long> abortedCheckpoints = new ArrayList<>();
    private final boolean markIdleOnNoSplits;
    private final boolean usePerSplitOutputs;
    private int currentSplitIndex = 0;
    private boolean started;
    private int timesClosed;
    private final WaitingForSplits waitingForSplitsBehaviour;
    private SplitsAssignmentState splitsAssignmentState = SplitsAssignmentState.NO_SPLITS_ASSIGNED;
    private boolean idle = false;

    /** Controls when the source finishes in respect to assigned splits. */
    public enum WaitingForSplits {
        WAIT_FOR_INITIAL,
        WAIT_UNTIL_ALL_SPLITS_ASSIGNED,
        DO_NOT_WAIT_FOR_SPLITS
    }

    private enum SplitsAssignmentState {
        NO_SPLITS_ASSIGNED,
        INITIAL_SPLITS_ASSIGNED,
        NO_MORE_SPLITS
    }

    @GuardedBy("this")
    private CompletableFuture<Void> availableFuture;

    public MockSourceReader() {
        this(WaitingForSplits.DO_NOT_WAIT_FOR_SPLITS, false);
    }

    public MockSourceReader(
            WaitingForSplits waitingForSplitsBehaviour, boolean markIdleOnNoSplits) {
        this(waitingForSplitsBehaviour, markIdleOnNoSplits, false);
    }

    public MockSourceReader(
            WaitingForSplits waitingForSplitsBehaviour,
            boolean markIdleOnNoSplits,
            boolean usePerSplitOutputs) {
        this.started = false;
        this.timesClosed = 0;
        this.availableFuture = CompletableFuture.completedFuture(null);
        this.waitingForSplitsBehaviour = waitingForSplitsBehaviour;
        this.markIdleOnNoSplits = markIdleOnNoSplits;
        this.usePerSplitOutputs = usePerSplitOutputs;
    }

    @Override
    public void start() {
        this.started = true;
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Integer> sourceOutput) throws Exception {
        releaseFinishedSplits(sourceOutput);

        if (waitingForSplitsBehaviour == WaitingForSplits.WAIT_FOR_INITIAL
                && splitsAssignmentState == SplitsAssignmentState.NO_SPLITS_ASSIGNED) {
            markUnavailable();
            return InputStatus.NOTHING_AVAILABLE;
        }

        boolean finished =
                splitsAssignmentState == SplitsAssignmentState.NO_MORE_SPLITS
                        || waitingForSplitsBehaviour == WaitingForSplits.DO_NOT_WAIT_FOR_SPLITS;
        currentSplitIndex = 0;
        // Find first splits with available records.
        for (MockSourceSplit assignedSplit : assignedSplits) {
            finished &= assignedSplit.isFinished();
            if (!pausedSplits.contains(assignedSplit.splitId())) {
                if (assignedSplit.isAvailable()) {
                    break;
                }
            }
            currentSplitIndex++;
        }

        // Read from the split with available record.
        if (currentSplitIndex < assignedSplits.size()) {
            if (idle) {
                sourceOutput.markActive();
            }
            final MockSourceSplit sourceSplit = assignedSplits.get(currentSplitIndex);
            final int record = sourceSplit.getNext(false)[0];
            if (usePerSplitOutputs) {
                sourceOutput.createOutputForSplit(sourceSplit.splitId()).collect(record);
            } else {
                sourceOutput.collect(record);
            }
            return InputStatus.MORE_AVAILABLE;
        } else if (finished) {
            // In case no split has available record, return depending on whether all the splits has
            // finished.
            return InputStatus.END_OF_INPUT;
        } else {
            if (markIdleOnNoSplits) {
                idle = true;
                sourceOutput.markIdle();
            }
            markUnavailable();
            return InputStatus.NOTHING_AVAILABLE;
        }
    }

    private void releaseFinishedSplits(ReaderOutput<Integer> sourceOutput) {
        Iterator<MockSourceSplit> assignedSplitsIterator = assignedSplits.iterator();
        while (assignedSplitsIterator.hasNext()) {
            MockSourceSplit assignedSplit = assignedSplitsIterator.next();
            if (assignedSplit.isFinished()) {
                sourceOutput.releaseOutputForSplit(assignedSplit.splitId());
                assignedSplitsIterator.remove();
                pausedSplits.remove(assignedSplit.splitId());
            }
        }
    }

    @Override
    public List<MockSourceSplit> snapshotState(long checkpointId) {
        return assignedSplits;
    }

    @Override
    public synchronized CompletableFuture<Void> isAvailable() {
        return availableFuture;
    }

    @Override
    public void addSplits(List<MockSourceSplit> splits) {
        if (splitsAssignmentState == SplitsAssignmentState.NO_SPLITS_ASSIGNED) {
            splitsAssignmentState = SplitsAssignmentState.INITIAL_SPLITS_ASSIGNED;
        }
        assignedSplits.addAll(splits);
        markAvailable();
    }

    public void pauseOrResumeSplits(
            Collection<String> splitsToPause, Collection<String> splitsToResume) {
        pausedSplits.removeAll(splitsToResume);
        pausedSplits.addAll(splitsToPause);
    }

    @Override
    public void notifyNoMoreSplits() {
        splitsAssignmentState = SplitsAssignmentState.NO_MORE_SPLITS;
        markAvailable();
    }

    @Override
    public void close() throws Exception {
        timesClosed++;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        completedCheckpoints.add(checkpointId);
    }

    @Override
    public void notifyRegionalCheckpointComplete(long checkpointId, RegionalCheckpointInfo info) {
        regionalCheckpoints.put(checkpointId, info);
    }

    @Override
    public void notifyRegionalCheckpointFallback(long checkpointId, long fallbackCheckpointId) {
        checkpointFallbacks.put(checkpointId, fallbackCheckpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        abortedCheckpoints.add(checkpointId);
    }

    private synchronized void markUnavailable() {
        if (availableFuture.isDone()) {
            availableFuture = new CompletableFuture<>();
        }
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        receivedSourceEvents.add(sourceEvent);
    }

    // --------------- methods for unit tests ---------------

    public void markAvailable() {
        CompletableFuture<?> toNotify = null;
        synchronized (this) {
            if (!availableFuture.isDone()) {
                toNotify = availableFuture;
            }
        }
        if (toNotify != null) {
            toNotify.complete(null);
        }
    }

    public boolean isStarted() {
        return started;
    }

    public boolean isClosed() {
        return timesClosed > 0;
    }

    public int getTimesClosed() {
        return timesClosed;
    }

    public List<MockSourceSplit> getAssignedSplits() {
        return assignedSplits;
    }

    public List<SourceEvent> getReceivedSourceEvents() {
        return receivedSourceEvents;
    }

    public List<Long> getCompletedCheckpoints() {
        return completedCheckpoints;
    }

    public Map<Long, RegionalCheckpointInfo> getRegionalCheckpoints() {
        return regionalCheckpoints;
    }

    public Map<Long, Long> getCheckpointFallbacks() {
        return checkpointFallbacks;
    }

    public List<Long> getAbortedCheckpoints() {
        return abortedCheckpoints;
    }

    public Set<String> getPausedSplits() {
        return pausedSplits;
    }
}
