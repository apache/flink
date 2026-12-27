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

package org.apache.flink.runtime.state.heap;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.FullSnapshotResources;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyValueStateIterator;
import org.apache.flink.runtime.state.RegisteredKeyValueStateBackendMetaInfo;
import org.apache.flink.runtime.state.RegisteredPriorityQueueStateBackendMetaInfo;
import org.apache.flink.runtime.state.RegisteredStateMetaInfoBase;
import org.apache.flink.runtime.state.SnapshotResources;
import org.apache.flink.runtime.state.StateSnapshot;
import org.apache.flink.runtime.state.StateSnapshotRestore;
import org.apache.flink.runtime.state.StreamCompressionDecorator;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * A set of resources required to take a checkpoint or savepoint from a {@link
 * HeapKeyedStateBackend}.
 */
@Internal
class HeapSnapshotResources<K> implements SnapshotResources {
    private final List<StateMetaInfoSnapshot> metaInfoSnapshots;
    private final Map<StateUID, StateSnapshot> cowStateStableSnapshots;
    private final StreamCompressionDecorator streamCompressionDecorator;
    private final Map<StateUID, Integer> stateNamesToId;
    private final KeyGroupRange keyGroupRange;
    private final TypeSerializer<K> keySerializer;
    private final int totalKeyGroups;

    private HeapSnapshotResources(
            List<StateMetaInfoSnapshot> metaInfoSnapshots,
            Map<StateUID, StateSnapshot> cowStateStableSnapshots,
            StreamCompressionDecorator streamCompressionDecorator,
            Map<StateUID, Integer> stateNamesToId,
            KeyGroupRange keyGroupRange,
            TypeSerializer<K> keySerializer,
            int totalKeyGroups) {
        this.metaInfoSnapshots = metaInfoSnapshots;
        this.cowStateStableSnapshots = cowStateStableSnapshots;
        this.streamCompressionDecorator = streamCompressionDecorator;
        this.stateNamesToId = stateNamesToId;
        this.keyGroupRange = keyGroupRange;
        this.keySerializer = keySerializer;
        this.totalKeyGroups = totalKeyGroups;
    }

    public static <K> HeapSnapshotResources<K> create(
            Map<String, StateTable<K, ?, ?>> registeredKVStates,
            Map<String, HeapPriorityQueueSnapshotRestoreWrapper<?>> registeredPQStates,
            StreamCompressionDecorator streamCompressionDecorator,
            KeyGroupRange keyGroupRange,
            TypeSerializer<K> keySerializer,
            int totalKeyGroups) {

        if (registeredKVStates.isEmpty() && registeredPQStates.isEmpty()) {
            return new HeapSnapshotResources<>(
                    Collections.emptyList(),
                    Collections.emptyMap(),
                    streamCompressionDecorator,
                    Collections.emptyMap(),
                    keyGroupRange,
                    keySerializer,
                    totalKeyGroups);
        }

        int numStates = registeredKVStates.size() + registeredPQStates.size();

        Preconditions.checkState(
                numStates <= Short.MAX_VALUE,
                "Too many states: "
                        + numStates
                        + ". Currently at most "
                        + Short.MAX_VALUE
                        + " states are supported");

        final List<StateMetaInfoSnapshot> metaInfoSnapshots = new ArrayList<>(numStates);
        final Map<StateUID, Integer> stateNamesToId =
                CollectionUtil.newHashMapWithExpectedSize(numStates);
        final Map<StateUID, StateSnapshot> cowStateStableSnapshots =
                CollectionUtil.newHashMapWithExpectedSize(numStates);

        try {
            processSnapshotMetaInfoForAllStates(
                    metaInfoSnapshots,
                    cowStateStableSnapshots,
                    stateNamesToId,
                    registeredKVStates,
                    StateMetaInfoSnapshot.BackendStateType.KEY_VALUE);

            processSnapshotMetaInfoForAllStates(
                    metaInfoSnapshots,
                    cowStateStableSnapshots,
                    stateNamesToId,
                    registeredPQStates,
                    StateMetaInfoSnapshot.BackendStateType.PRIORITY_QUEUE);
        } catch (Throwable failure) {
            releaseOnFailure(cowStateStableSnapshots, failure);
            throw failure;
        }

        return new HeapSnapshotResources<>(
                metaInfoSnapshots,
                cowStateStableSnapshots,
                streamCompressionDecorator,
                stateNamesToId,
                keyGroupRange,
                keySerializer,
                totalKeyGroups);
    }

    /** Prepares canonical writers on the task thread before handing off the snapshot. */
    static <K> FullSnapshotResources<K> createForSavepoint(
            Map<String, StateTable<K, ?, ?>> registeredKVStates,
            Map<String, HeapPriorityQueueSnapshotRestoreWrapper<?>> registeredPQStates,
            StreamCompressionDecorator streamCompressionDecorator,
            KeyGroupRange keyGroupRange,
            TypeSerializer<K> keySerializer,
            int totalKeyGroups) {
        final HeapSnapshotResources<K> snapshot =
                create(
                        registeredKVStates,
                        registeredPQStates,
                        streamCompressionDecorator,
                        keyGroupRange,
                        keySerializer.duplicate(),
                        totalKeyGroups);
        try {
            return new CanonicalSnapshotResources<>(snapshot);
        } catch (Throwable failure) {
            releaseOnFailure(snapshot.cowStateStableSnapshots, failure);
            throw failure;
        }
    }

    private static void releaseOnFailure(
            Map<StateUID, StateSnapshot> snapshots, Throwable failure) {
        for (StateSnapshot snapshot : snapshots.values()) {
            try {
                snapshot.release();
            } catch (Throwable releaseFailure) {
                ExceptionUtils.firstOrSuppressed(releaseFailure, failure);
            }
        }
    }

    private static void processSnapshotMetaInfoForAllStates(
            List<StateMetaInfoSnapshot> metaInfoSnapshots,
            Map<StateUID, StateSnapshot> cowStateStableSnapshots,
            Map<StateUID, Integer> stateNamesToId,
            Map<String, ? extends StateSnapshotRestore> registeredStates,
            StateMetaInfoSnapshot.BackendStateType stateType) {

        for (Map.Entry<String, ? extends StateSnapshotRestore> kvState :
                registeredStates.entrySet()) {
            final StateUID stateUid = StateUID.of(kvState.getKey(), stateType);
            StateSnapshotRestore state = kvState.getValue();
            if (null != state) {
                final StateSnapshot stateSnapshot = state.stateSnapshot();
                cowStateStableSnapshots.put(stateUid, stateSnapshot);
                stateNamesToId.put(stateUid, metaInfoSnapshots.size());
                metaInfoSnapshots.add(stateSnapshot.getMetaInfoSnapshot());
            }
        }
    }

    @Override
    public void release() {
        for (StateSnapshot stateSnapshot : cowStateStableSnapshots.values()) {
            stateSnapshot.release();
        }
    }

    public List<StateMetaInfoSnapshot> getMetaInfoSnapshots() {
        return metaInfoSnapshots;
    }

    private KeyValueStateIterator createKVStateIterator(
            List<RegisteredStateMetaInfoBase> writerMetaInfo) throws IOException {
        return new HeapKeyValueStateIterator(
                keyGroupRange,
                keySerializer,
                totalKeyGroups,
                stateNamesToId,
                cowStateStableSnapshots,
                writerMetaInfo);
    }

    public KeyGroupRange getKeyGroupRange() {
        return keyGroupRange;
    }

    public TypeSerializer<K> getKeySerializer() {
        return keySerializer;
    }

    public StreamCompressionDecorator getStreamCompressionDecorator() {
        return streamCompressionDecorator;
    }

    public Map<StateUID, StateSnapshot> getCowStateStableSnapshots() {
        return cowStateStableSnapshots;
    }

    public Map<StateUID, Integer> getStateNamesToId() {
        return stateNamesToId;
    }

    /** The metadata list and the writer list use the same state IDs as the savepoint header. */
    private static final class CanonicalSnapshotResources<K> extends HeapSnapshotResources<K>
            implements FullSnapshotResources<K> {
        private final List<RegisteredStateMetaInfoBase> writerMetaInfo;

        private CanonicalSnapshotResources(HeapSnapshotResources<K> snapshot) {
            super(
                    snapshot.metaInfoSnapshots,
                    snapshot.cowStateStableSnapshots,
                    snapshot.streamCompressionDecorator,
                    snapshot.stateNamesToId,
                    snapshot.keyGroupRange,
                    snapshot.keySerializer,
                    snapshot.totalKeyGroups);
            writerMetaInfo = new ArrayList<>(snapshot.metaInfoSnapshots.size());
            for (StateMetaInfoSnapshot metaInfo : snapshot.metaInfoSnapshots) {
                writerMetaInfo.add(prepareWriter(metaInfo));
            }
        }

        private static RegisteredStateMetaInfoBase prepareWriter(StateMetaInfoSnapshot snapshot) {
            // Use the same schema as the reader, including for dynamically discovered POJO
            // subclasses. A restored serializer can still share nested serializers with the task.
            if (snapshot.getBackendStateType()
                    == StateMetaInfoSnapshot.BackendStateType.PRIORITY_QUEUE) {
                return new RegisteredPriorityQueueStateBackendMetaInfo<>(snapshot).deepCopy();
            }
            final RegisteredKeyValueStateBackendMetaInfo<?, ?> restored =
                    new RegisteredKeyValueStateBackendMetaInfo<>(snapshot);
            return new RegisteredKeyValueStateBackendMetaInfo<>(
                    restored.getStateType(),
                    restored.getName(),
                    restored.getNamespaceSerializer().duplicate(),
                    restored.getStateSerializer().duplicate());
        }

        @Override
        public KeyValueStateIterator createKVStateIterator() throws IOException {
            return super.createKVStateIterator(writerMetaInfo);
        }
    }
}
