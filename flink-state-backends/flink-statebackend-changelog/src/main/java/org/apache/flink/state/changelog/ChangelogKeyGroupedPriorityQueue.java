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

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupedInternalPriorityQueue;
import org.apache.flink.runtime.state.Keyed;
import org.apache.flink.state.changelog.restore.ChangelogApplierFactory;
import org.apache.flink.state.changelog.restore.StateChangeApplier;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.ExceptionUtils;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link KeyGroupedInternalPriorityQueue} that keeps state on the underlying delegated {@link
 * KeyGroupedInternalPriorityQueue} as well as on the state change log.
 */
public class ChangelogKeyGroupedPriorityQueue<T>
        implements KeyGroupedInternalPriorityQueue<T>, ChangelogState {
    private KeyGroupedInternalPriorityQueue<T> delegatedPriorityQueue;
    private final StateChangeLogger<T, Void> logger;
    private final TypeSerializer<T> serializer;

    public ChangelogKeyGroupedPriorityQueue(
            KeyGroupedInternalPriorityQueue<T> delegatedPriorityQueue,
            StateChangeLogger<T, Void> logger,
            TypeSerializer<T> serializer) {
        this.delegatedPriorityQueue = checkNotNull(delegatedPriorityQueue);
        this.logger = checkNotNull(logger);
        this.serializer = serializer;
    }

    @Override
    public Set<T> getSubsetForKeyGroup(int keyGroupId) {
        return delegatedPriorityQueue.getSubsetForKeyGroup(keyGroupId);
    }

    @Nullable
    @Override
    public T poll() {
        T polled = delegatedPriorityQueue.poll();
        // Record poll as remove to avoid non-deterministic replay:
        // elements with equal priority can be polled in different order before and after recovrey,
        // resulting in e.g. timers being removed or not fired
        logRemoval(polled);
        return polled;
    }

    @Nullable
    @Override
    public T peek() {
        return delegatedPriorityQueue.peek();
    }

    @Override
    public boolean add(T toAdd) {
        boolean changed = delegatedPriorityQueue.add(toAdd);
        try {
            logger.valueElementAdded(out -> serializeAddition(toAdd, out), null);
        } catch (IOException e) {
            ExceptionUtils.rethrow(e);
        }
        return changed;
    }

    @Override
    public boolean remove(T toRemove) {
        boolean removed = delegatedPriorityQueue.remove(toRemove);
        logRemoval(toRemove);
        return removed;
    }

    @Override
    public boolean isEmpty() {
        return delegatedPriorityQueue.isEmpty();
    }

    @Override
    public int size() {
        return delegatedPriorityQueue.size();
    }

    @Override
    public void addAll(@Nullable Collection<? extends T> toAdd) {
        delegatedPriorityQueue.addAll(toAdd);
        try {
            for (T element : toAdd) {
                // timers are restored without a current key
                logger.valueElementAdded(
                        ((Keyed<?>) element).getKey(),
                        out -> serializeAddition(element, out),
                        null);
            }
        } catch (IOException e) {
            ExceptionUtils.rethrow(e);
        }
    }

    private void serializeAddition(T element, DataOutputView out) throws IOException {
        // number of elements
        out.writeInt(1);
        serializer.serialize(element, out);
    }

    @Override
    @Nonnull
    public CloseableIterator<T> iterator() {
        return StateChangeLoggingIterator.create(
                delegatedPriorityQueue.iterator(), logger, serializer::serialize, null);
    }

    @Override
    public StateChangeApplier getChangeApplier(ChangelogApplierFactory factory) {
        return factory.forPriorityQueue(delegatedPriorityQueue, serializer);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <IS> void setDelegatedState(IS state) {
        this.delegatedPriorityQueue = (KeyGroupedInternalPriorityQueue<T>) checkNotNull(state);
    }

    public StateChangeLogger<T, Void> getStateChangeLogger() {
        return logger;
    }

    @Override
    public void resetWritingMetaFlag() {
        logger.resetWritingMetaFlag();
    }

    private void logRemoval(T toRemove) {
        try {
            logger.valueElementRemoved(out -> serializer.serialize(toRemove, out), null);
        } catch (IOException e) {
            ExceptionUtils.rethrow(e);
        }
    }
}
