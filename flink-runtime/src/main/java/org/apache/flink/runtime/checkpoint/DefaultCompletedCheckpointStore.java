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

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.persistence.PossibleInconsistentStateException;
import org.apache.flink.runtime.persistence.ResourceVersion;
import org.apache.flink.runtime.persistence.StateHandleStore;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Default implementation of {@link CompletedCheckpointStore}. Combined with different {@link
 * org.apache.flink.runtime.persistence.StateHandleStore}, we could persist the completed
 * checkpoints to various storage.
 *
 * <p>During recovery, the latest checkpoint is read from {@link StateHandleStore}. If there is more
 * than one, only the latest one is used and older ones are discarded (even if the maximum number of
 * retained checkpoints is greater than one).
 *
 * <p>If there is a network partition and multiple JobManagers run concurrent checkpoints for the
 * same program, it is OK to take any valid successful checkpoint as long as the "history" of
 * checkpoints is consistent. Currently, after recovery we start out with only a single checkpoint
 * to circumvent those situations.
 */
public class DefaultCompletedCheckpointStore<R extends ResourceVersion<R>>
        extends AbstractCompleteCheckpointStore {

    private static final Logger LOG =
            LoggerFactory.getLogger(DefaultCompletedCheckpointStore.class);

    /** Completed checkpoints state handle store. */
    private final StateHandleStore<CompletedCheckpoint, R> checkpointStateHandleStore;

    /** The maximum number of checkpoints to retain (at least 1). */
    private final int maxNumberOfCheckpointsToRetain;

    /**
     * Local copy of the completed checkpoints in state handle store. This is restored from state
     * handle store when recovering and is maintained in parallel to the state in state handle store
     * during normal operations.
     */
    private final ArrayDeque<CompletedCheckpoint> completedCheckpoints;

    private final Executor ioExecutor;

    private final CheckpointStoreUtil completedCheckpointStoreUtil;

    /** False if store has been shutdown. */
    private final AtomicBoolean running = new AtomicBoolean(true);

    /**
     * The checkpoints whose write to the state handle store had an unknown outcome that could not
     * be resolved yet, by checkpoint id. There can be several if checkpoint failures are tolerated.
     * See {@link #resolveCheckpointsWithUnknownOutcome()}.
     */
    private final NavigableMap<Long, CompletedCheckpoint> checkpointsWithUnknownOutcome =
            new ConcurrentSkipListMap<>();

    /**
     * Creates a {@link DefaultCompletedCheckpointStore} instance.
     *
     * @param maxNumberOfCheckpointsToRetain The maximum number of checkpoints to retain (at least
     *     1). Adding more checkpoints than this results in older checkpoints being discarded. On
     *     recovery, we will only start with a single checkpoint.
     * @param stateHandleStore Completed checkpoints in external store
     * @param completedCheckpointStoreUtil utilities for completed checkpoint store
     * @param executor to execute blocking calls
     */
    public DefaultCompletedCheckpointStore(
            int maxNumberOfCheckpointsToRetain,
            StateHandleStore<CompletedCheckpoint, R> stateHandleStore,
            CheckpointStoreUtil completedCheckpointStoreUtil,
            Collection<CompletedCheckpoint> completedCheckpoints,
            SharedStateRegistry sharedStateRegistry,
            Executor executor) {
        super(sharedStateRegistry);
        checkArgument(maxNumberOfCheckpointsToRetain >= 1, "Must retain at least one checkpoint.");
        this.maxNumberOfCheckpointsToRetain = maxNumberOfCheckpointsToRetain;
        this.checkpointStateHandleStore = checkNotNull(stateHandleStore);
        this.completedCheckpoints = new ArrayDeque<>(maxNumberOfCheckpointsToRetain + 1);
        this.completedCheckpoints.addAll(completedCheckpoints);
        this.ioExecutor = checkNotNull(executor);
        this.completedCheckpointStoreUtil = checkNotNull(completedCheckpointStoreUtil);
    }

    @Override
    public boolean requiresExternalizedCheckpoints() {
        return true;
    }

    /**
     * Synchronously writes the new checkpoints to state handle store and asynchronously removes
     * older ones.
     *
     * @param checkpoint Completed checkpoint to add.
     * @throws PossibleInconsistentStateException if adding the checkpoint failed and leaving the
     *     system in a possibly inconsistent state, i.e. it's uncertain whether the checkpoint
     *     metadata was fully written to the underlying systems or not.
     */
    @Override
    public CompletedCheckpoint addCheckpointAndSubsumeOldestOne(
            final CompletedCheckpoint checkpoint,
            CheckpointsCleaner checkpointsCleaner,
            Runnable postCleanup)
            throws Exception {
        Preconditions.checkState(running.get(), "Checkpoint store has already been shutdown.");
        checkNotNull(checkpoint, "Checkpoint");

        final String path =
                completedCheckpointStoreUtil.checkpointIDToName(checkpoint.getCheckpointID());

        // Now add the new one. If it fails, we don't want to lose existing data.
        try {
            checkpointStateHandleStore.addAndLock(path, checkpoint);
        } catch (PossibleInconsistentStateException unknownOutcome) {
            if (!wasPersisted(path, unknownOutcome)) {
                // Still unknown, also if the entry was read as absent: it is read again before
                // the next restore. Nothing older may be restored before this is resolved.
                checkpointsWithUnknownOutcome.put(checkpoint.getCheckpointID(), checkpoint);
                throw unknownOutcome;
            }
            LOG.info(
                    "The write of checkpoint {} to the state handle store reported an unknown"
                            + " outcome, but the entry {} exists. The checkpoint is treated as"
                            + " completed.",
                    checkpoint.getCheckpointID(),
                    path);
        }

        // A completed checkpoint supersedes the older ones whose outcome is unknown. A newer one
        // stays: with concurrent checkpoints, an older checkpoint can complete after it.
        checkpointsWithUnknownOutcome.headMap(checkpoint.getCheckpointID()).clear();
        completedCheckpoints.addLast(checkpoint);

        // Remove completed checkpoint from queue and checkpointStateHandleStore, not discard.
        Optional<CompletedCheckpoint> subsume =
                CheckpointSubsumeHelper.subsume(
                        completedCheckpoints,
                        maxNumberOfCheckpointsToRetain,
                        completedCheckpoint -> {
                            tryRemove(completedCheckpoint.getCheckpointID());
                            checkpointsCleaner.addSubsumedCheckpoint(completedCheckpoint);
                        });

        findLowest(completedCheckpoints)
                .ifPresent(
                        id ->
                                checkpointsCleaner.cleanSubsumedCheckpoints(
                                        id,
                                        getSharedStateRegistry().unregisterUnusedState(id),
                                        postCleanup,
                                        ioExecutor));
        return subsume.orElse(null);
    }

    /**
     * A checkpoint that is in the state handle store is restored by the next JobManager and can be
     * picked up by external tooling. If this JobManager restored an older checkpoint instead, sinks
     * that clean up after a restore (e.g. abort the transactions that are not part of the restored
     * checkpoint) would lose the data of the newer checkpoint once it is restored.
     *
     * <p>The entry is read with {@link StateHandleStore#existsConsistently(String)}, so an entry
     * that is read as absent had not been written when the read was answered, and it is taken as
     * not written. A write that is applied only after that read is not handled here: this store can
     * only read the entry, it cannot cancel a write that was already sent, and there is no bound on
     * how late such a write is applied. Ruling it out would need the state handle store to fence
     * its writes. If it happens, and a later JobManager recovers before a newer checkpoint
     * completes, that JobManager restores this checkpoint, and data of transactions that were
     * aborted in the meantime is lost without the job failing.
     */
    @Override
    public void resolveCheckpointsWithUnknownOutcome() throws UnresolvedCheckpointOutcomeException {
        // highest id first: the newest one that was written is the latest checkpoint
        Map.Entry<Long, CompletedCheckpoint> entry;
        while ((entry = checkpointsWithUnknownOutcome.lastEntry()) != null) {
            final CompletedCheckpoint checkpoint = entry.getValue();
            final String path =
                    completedCheckpointStoreUtil.checkpointIDToName(checkpoint.getCheckpointID());
            final boolean persisted;
            try {
                persisted = checkpointStateHandleStore.existsConsistently(path);
            } catch (Exception e) {
                throw new UnresolvedCheckpointOutcomeException(
                        String.format(
                                "It is unknown whether checkpoint %d was written to the state"
                                        + " handle store, and the entry %s cannot be read. No"
                                        + " older checkpoint can be restored until that is known."
                                        + " The state of the checkpoint is located at '%s'.",
                                checkpoint.getCheckpointID(),
                                path,
                                checkpoint.getExternalPointer()),
                        e);
            }
            if (persisted) {
                LOG.info(
                        "Checkpoint {}, whose write to the state handle store had an unknown"
                                + " outcome, was written. It is used as the latest checkpoint.",
                        checkpoint.getCheckpointID());
                checkpointsWithUnknownOutcome.clear();
                // Not subsumed here: the store can hold more checkpoints than it retains, until
                // the next completed checkpoint subsumes down to the retention limit.
                completedCheckpoints.addLast(checkpoint);
                return;
            }
            LOG.warn(
                    "Checkpoint {}, whose write to the state handle store had an unknown outcome,"
                            + " was not written. The corresponding state located at '{}' won't be"
                            + " discarded and needs to be cleaned up manually.",
                    checkpoint.getCheckpointID(),
                    checkpoint.getExternalPointer());
            checkpointsWithUnknownOutcome.remove(entry.getKey());
        }
    }

    @Override
    public List<CompletedCheckpoint> getAllCheckpoints() {
        return new ArrayList<>(completedCheckpoints);
    }

    @Override
    public int getNumberOfRetainedCheckpoints() {
        return completedCheckpoints.size();
    }

    @Override
    public int getMaxNumberOfRetainedCheckpoints() {
        return maxNumberOfCheckpointsToRetain;
    }

    @Override
    public void shutdown(JobStatus jobStatus, CheckpointsCleaner checkpointsCleaner)
            throws Exception {
        super.shutdown(jobStatus, checkpointsCleaner);
        if (running.compareAndSet(true, false)) {
            if (jobStatus.isGloballyTerminalState()) {
                LOG.info("Shutting down");
                long lowestRetained = Long.MAX_VALUE;
                for (CompletedCheckpoint checkpoint : completedCheckpoints) {
                    try {
                        if (!tryRemoveCompletedCheckpoint(
                                checkpoint,
                                checkpoint.shouldBeDiscardedOnShutdown(jobStatus),
                                checkpointsCleaner,
                                () -> {})) {
                            lowestRetained = Math.min(lowestRetained, checkpoint.getCheckpointID());
                        }
                    } catch (Exception e) {
                        LOG.warn("Fail to remove checkpoint during shutdown.", e);
                        if (!checkpoint.shouldBeDiscardedOnShutdown(jobStatus)) {
                            lowestRetained = Math.min(lowestRetained, checkpoint.getCheckpointID());
                        }
                    }
                }
                completedCheckpoints.clear();
                checkpointStateHandleStore.clearEntries();
                // Now discard the shared state of not subsumed checkpoints - only if:
                // - the job is in a globally terminal state. Otherwise,
                // it can be a suspension, after which this state might still be needed.
                // - checkpoint is not retained (it might be used externally)
                // - checkpoint handle removal succeeded (e.g. from ZK) - otherwise, it might still
                // be used in recovery if the job status is lost
                checkpointsCleaner.cleanSubsumedCheckpoints(
                        lowestRetained,
                        getSharedStateRegistry().unregisterUnusedState(lowestRetained),
                        () -> {},
                        ioExecutor);
            } else {
                LOG.info("Suspending");
                // Clear the local handles, but don't remove any state
                completedCheckpoints.clear();
                checkpointStateHandleStore.releaseAll();
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Private methods
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Reads the entry of a write with an unknown outcome back.
     *
     * @return true if the entry was read and exists; false if it is absent or could not be read
     */
    private boolean wasPersisted(String path, Exception unknownOutcome) {
        try {
            return checkpointStateHandleStore.existsConsistently(path);
        } catch (Exception e) {
            unknownOutcome.addSuppressed(e);
            return false;
        }
    }

    private boolean tryRemoveCompletedCheckpoint(
            CompletedCheckpoint completedCheckpoint,
            boolean shouldDiscard,
            CheckpointsCleaner checkpointsCleaner,
            Runnable postCleanup)
            throws Exception {
        if (tryRemove(completedCheckpoint.getCheckpointID())) {
            checkpointsCleaner.cleanCheckpoint(
                    completedCheckpoint, shouldDiscard, postCleanup, ioExecutor);
            return shouldDiscard;
        }
        return shouldDiscard;
    }

    /**
     * Tries to remove the checkpoint identified by the given checkpoint id.
     *
     * @param checkpointId identifying the checkpoint to remove
     * @return true if the checkpoint could be removed
     */
    private boolean tryRemove(long checkpointId) throws Exception {
        return checkpointStateHandleStore.releaseAndTryRemove(
                completedCheckpointStoreUtil.checkpointIDToName(checkpointId));
    }
}
