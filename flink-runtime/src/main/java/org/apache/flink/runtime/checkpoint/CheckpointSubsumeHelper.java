/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Optional;
import java.util.Set;

/**
 * Encapsulates the logic to subsume older checkpoints by {@link CompletedCheckpointStore checkpoint
 * stores}. In general, checkpoints should be subsumed whenever execution.checkpointing.num-retained
 * is exceeded.
 *
 * <p>Additional considerations:
 *
 * <ul>
 *   <li>Savepoints must be stored in the same queue to prevent duplicates (@see <a
 *       href="https://issues.apache.org/jira/browse/FLINK-10354">FLINK-10354</a>).
 *   <li>To prevent unlimited queue growth, savepoints are also counted in num-retained together
 *       with checkpoints
 *   <li>Savepoints actual state should NOT be discarded when they are subsumed.
 *   <li>At least one (most recent) checkpoint (not savepoint) should be kept. Otherwise, subsequent
 *       incremental checkpoints may refer to a discarded state (@see <a
 *       href="https://issues.apache.org/jira/browse/FLINK-21351">FLINK-21351</a>).
 *   <li>Except when the job is stopped with savepoint when no future checkpoints will be made.
 * </ul>
 */
class CheckpointSubsumeHelper {
    private static final Logger LOG = LoggerFactory.getLogger(CheckpointSubsumeHelper.class);

    public static Optional<CompletedCheckpoint> subsume(
            Deque<CompletedCheckpoint> checkpoints, int numRetain, SubsumeAction subsumeAction)
            throws Exception {
        if (checkpoints.isEmpty() || checkpoints.size() <= numRetain) {
            return Optional.empty();
        }
        CompletedCheckpoint latest = checkpoints.peekLast();
        Optional<CompletedCheckpoint> lastSubsumedCheckpoint = Optional.empty();
        Optional<CompletedCheckpoint> latestNotSavepoint = getLatestNotSavepoint(checkpoints);
        // A protected ancestor is extra retention. It must not displace one of the last N
        // checkpoints, including when an earlier ancestor depends on another checkpoint.
        final Set<Long> referenced = computeReferencedCheckpointIds(checkpoints, numRetain);
        int protectedCount = 0;
        Iterator<CompletedCheckpoint> iterator = checkpoints.iterator();
        while (checkpoints.size() - protectedCount > numRetain && iterator.hasNext()) {
            CompletedCheckpoint next = iterator.next();
            if (referenced.contains(next.getCheckpointID())) {
                protectedCount++;
                continue;
            }
            if (canSubsume(next, latest, latestNotSavepoint)) {
                // always return the subsumed checkpoint with larger checkpoint id.
                if (!lastSubsumedCheckpoint.isPresent()
                        || next.getCheckpointID()
                                > lastSubsumedCheckpoint.get().getCheckpointID()) {
                    lastSubsumedCheckpoint = Optional.of(next);
                }
                iterator.remove();
                try {
                    subsumeAction.subsume(next);
                } catch (Exception e) {
                    LOG.warn("Fail to subsume the old checkpoint.", e);
                }
            }
            // Don't break out from the loop to subsume intermediate savepoints
        }
        return lastSubsumedCheckpoint;
    }

    /** References only point backwards, so a single newest-to-oldest pass follows the chain. */
    static Set<Long> computeReferencedCheckpointIds(
            Deque<CompletedCheckpoint> checkpoints, int numRetain) {
        final Set<Long> referenced = new HashSet<>();
        final Iterator<CompletedCheckpoint> iterator = checkpoints.descendingIterator();
        boolean seenCheckpoint = false;
        while (iterator.hasNext()) {
            final CompletedCheckpoint checkpoint = iterator.next();
            final boolean firstCheckpoint =
                    !seenCheckpoint && !checkpoint.getProperties().isSavepoint();
            seenCheckpoint |= firstCheckpoint;
            if (numRetain-- > 0
                    || firstCheckpoint
                    || referenced.contains(checkpoint.getCheckpointID())) {
                for (OperatorState operator : checkpoint.getOperatorStates().values()) {
                    if (operator.hasReferencedState()) {
                        for (OperatorSubtaskState subtask : operator.getStates()) {
                            subtask.getRefCheckpointId().ifPresent(referenced::add);
                        }
                    }
                }
            }
        }
        return referenced;
    }

    private static Optional<CompletedCheckpoint> getLatestNotSavepoint(
            Deque<CompletedCheckpoint> completed) {
        Iterator<CompletedCheckpoint> descendingIterator = completed.descendingIterator();
        while (descendingIterator.hasNext()) {
            CompletedCheckpoint next = descendingIterator.next();
            if (!next.getProperties().isSavepoint()) {
                return Optional.of(next);
            }
        }
        return Optional.empty();
    }

    private static boolean canSubsume(
            CompletedCheckpoint next,
            CompletedCheckpoint latest,
            Optional<CompletedCheckpoint> latestNonSavepoint) {
        if (next == latest) {
            return false;
        } else if (next.getProperties().isSavepoint()) {
            return true;
        } else if (latest.getProperties().isSynchronous()) {
            // If the job has stopped with a savepoint then it's safe to subsume because no future
            // snapshots will be taken during this run
            return true;
        } else {
            // Don't remove the latest non-savepoint lest invalidate future incremental snapshots
            return latestNonSavepoint.filter(checkpoint -> checkpoint != next).isPresent();
        }
    }

    @FunctionalInterface
    interface SubsumeAction {
        void subsume(CompletedCheckpoint checkpoint) throws Exception;
    }
}
