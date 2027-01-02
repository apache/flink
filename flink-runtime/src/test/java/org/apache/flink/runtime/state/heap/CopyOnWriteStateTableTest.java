/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.state.heap;

import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.FloatSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.core.memory.ByteArrayOutputStreamWithPos;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.runtime.state.FullSnapshotResources;
import org.apache.flink.runtime.state.InternalKeyContext;
import org.apache.flink.runtime.state.InternalKeyContextImpl;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyValueStateIterator;
import org.apache.flink.runtime.state.RegisteredKeyValueStateBackendMetaInfo;
import org.apache.flink.runtime.state.StateSnapshot;
import org.apache.flink.runtime.state.UncompressedStreamCompressionDecorator;
import org.apache.flink.runtime.testutils.statemigration.TestType;
import org.apache.flink.util.Preconditions;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link CopyOnWriteStateTable}. */
class CopyOnWriteStateTableTest {

    /**
     * This tests that Whether serializers are consistent between {@link StateTable} and {@link
     * StateMap}.
     */
    @Test
    void testSerializerAfterMetaInfoChanged() {
        RegisteredKeyValueStateBackendMetaInfo<Integer, TestType> originalMetaInfo =
                new RegisteredKeyValueStateBackendMetaInfo<>(
                        StateDescriptor.Type.VALUE,
                        "test",
                        IntSerializer.INSTANCE,
                        new TestType.V1TestTypeSerializer());
        InternalKeyContext<Integer> mockKeyContext =
                new InternalKeyContextImpl<>(KeyGroupRange.of(0, 9), 10);
        CopyOnWriteStateTable<Integer, Integer, TestType> table =
                new CopyOnWriteStateTable<>(
                        mockKeyContext, originalMetaInfo, IntSerializer.INSTANCE);

        RegisteredKeyValueStateBackendMetaInfo<Integer, TestType> newMetaInfo =
                new RegisteredKeyValueStateBackendMetaInfo<>(
                        StateDescriptor.Type.VALUE,
                        "test",
                        IntSerializer.INSTANCE,
                        new TestType.V2TestTypeSerializer());
        table.setMetaInfo(newMetaInfo);
        Preconditions.checkState(table.getState().length > 0);
        for (StateMap<?, ?, ?> stateEntries : table.getState()) {
            assertThat(((CopyOnWriteStateMap<?, ?, ?>) stateEntries).getStateSerializer())
                    .isEqualTo(table.getStateSerializer());
        }
    }

    /**
     * This tests that serializers used for snapshots are duplicates of the ones used in processing
     * to avoid race conditions in stateful serializers.
     */
    @Test
    void testSerializerDuplicationInSnapshot() throws IOException {

        final TestDuplicateSerializer namespaceSerializer = new TestDuplicateSerializer();
        final TestDuplicateSerializer stateSerializer = new TestDuplicateSerializer();
        final TestDuplicateSerializer keySerializer = new TestDuplicateSerializer();

        RegisteredKeyValueStateBackendMetaInfo<Integer, Integer> metaInfo =
                new RegisteredKeyValueStateBackendMetaInfo<>(
                        StateDescriptor.Type.VALUE, "test", namespaceSerializer, stateSerializer);

        InternalKeyContext<Integer> mockKeyContext = new MockInternalKeyContext<>();
        CopyOnWriteStateTable<Integer, Integer, Integer> table =
                new CopyOnWriteStateTable<>(mockKeyContext, metaInfo, keySerializer);

        table.put(0, 0, 0, 0);
        table.put(1, 0, 0, 1);
        table.put(2, 0, 1, 2);

        final CopyOnWriteStateTableSnapshot<Integer, Integer, Integer> snapshot =
                table.stateSnapshot();

        final StateSnapshot.StateKeyGroupWriter partitionedSnapshot = snapshot.getKeyGroupWriter();
        namespaceSerializer.disable();
        keySerializer.disable();
        stateSerializer.disable();

        partitionedSnapshot.writeStateInKeyGroup(
                new DataOutputViewStreamWrapper(new ByteArrayOutputStreamWithPos(1024)), 0);
    }

    @Test
    void testCanonicalWritersPreparedOncePerStateBeforeHandoff() throws IOException {
        class Writer extends TestDuplicateSerializer {
            private final List<Integer> values = new ArrayList<>();

            @Override
            public void serialize(Integer value, DataOutputView out) throws IOException {
                values.add(value);
                super.serialize(value, out);
            }
        }

        final List<Writer> writers = new ArrayList<>();
        final TestDuplicateSerializer shared =
                new TestDuplicateSerializer() {
                    @Override
                    public TypeSerializer<Integer> duplicate() {
                        final Writer writer = new Writer();
                        writers.add(writer);
                        return writer;
                    }
                };
        final TestDuplicateSerializer task =
                new TestDuplicateSerializer() {
                    @Override
                    public TypeSerializerSnapshot<Integer> snapshotConfiguration() {
                        return new Snapshot() {
                            @Override
                            public TypeSerializer<Integer> restoreSerializer() {
                                return shared;
                            }
                        };
                    }
                };

        final Map<String, StateTable<Integer, ?, ?>> tables = new LinkedHashMap<>();
        tables.put("first", valueTable("first", task, 0));
        tables.put("second", valueTable("second", task, 100));
        final TestDuplicateSerializer keySerializer = new TestDuplicateSerializer();
        final FullSnapshotResources<Integer> first = snapshotResources(tables, keySerializer);
        try {
            final FullSnapshotResources<Integer> second = snapshotResources(tables, keySerializer);
            try {
                // Each state needs its own writer even if restore returns a shared serializer.
                assertThat(writers).hasSize(4);
                keySerializer.disable();
                task.disable();
                shared.disable();
                writeSnapshot(second);
                assertThat(writers.get(0).values).isEmpty();
                assertThat(writers.get(1).values).isEmpty();
                writeSnapshot(first);
                assertThat(writers).hasSize(4);
                for (int i : new int[] {0, 2}) {
                    assertThat(writers.get(i).values).containsExactly(0, 1, 2);
                    assertThat(writers.get(i + 1).values).containsExactly(100, 101, 102);
                }
            } finally {
                second.release();
            }
        } finally {
            first.release();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCanonicalPreparationFailureReleasesAllSnapshots(boolean failDuringRestore) {
        final RuntimeException failure = new IllegalStateException("Cannot prepare serializer");
        final TestDuplicateSerializer failing =
                new TestDuplicateSerializer() {
                    @Override
                    public TypeSerializerSnapshot<Integer> snapshotConfiguration() {
                        if (!failDuringRestore) {
                            throw failure;
                        }
                        return new Snapshot() {
                            @Override
                            public TypeSerializer<Integer> restoreSerializer() {
                                throw failure;
                            }
                        };
                    }
                };
        final CopyOnWriteStateTable<Integer, Integer, Integer> first =
                valueTable("first", IntSerializer.INSTANCE, 0);
        final CopyOnWriteStateTable<Integer, Integer, Integer> second =
                valueTable("second", failing, 100);
        final Map<String, StateTable<Integer, ?, ?>> tables = new LinkedHashMap<>();
        tables.put("first", first);
        tables.put("second", second);

        assertThatThrownBy(() -> snapshotResources(tables, IntSerializer.INSTANCE))
                .isSameAs(failure);
        verifyResourceIsReleasedForAllKeyGroup(first, 1);
        verifyResourceIsReleasedForAllKeyGroup(second, 1);
    }

    private CopyOnWriteStateTable<Integer, Integer, Integer> valueTable(
            String name, TypeSerializer<Integer> serializer, int offset) {
        final CopyOnWriteStateTable<Integer, Integer, Integer> table =
                new CopyOnWriteStateTable<>(
                        new MockInternalKeyContext<>(0, 2, 3),
                        new RegisteredKeyValueStateBackendMetaInfo<>(
                                StateDescriptor.Type.VALUE,
                                name,
                                IntSerializer.INSTANCE,
                                serializer),
                        IntSerializer.INSTANCE);
        for (int group = 0; group < 3; group++) {
            table.put(group, group, 17, offset + group);
        }
        return table;
    }

    private FullSnapshotResources<Integer> snapshotResources(
            Map<String, StateTable<Integer, ?, ?>> tables, TypeSerializer<Integer> keySerializer) {
        return HeapSnapshotResources.createForSavepoint(
                tables,
                Collections.emptyMap(),
                UncompressedStreamCompressionDecorator.INSTANCE,
                KeyGroupRange.of(0, 2),
                keySerializer,
                3);
    }

    private void writeSnapshot(FullSnapshotResources<Integer> resources) throws IOException {
        try (KeyValueStateIterator iterator = resources.createKVStateIterator()) {
            while (iterator.isValid()) {
                iterator.next();
            }
        }
    }

    /** This tests that resource can be released for a successful snapshot. */
    @Test
    void testReleaseForSuccessfulSnapshot() throws IOException {
        int numberOfKeyGroups = 10;
        CopyOnWriteStateTable<Integer, Integer, Float> table =
                createStateTableForSnapshotRelease(numberOfKeyGroups);

        ByteArrayOutputStreamWithPos byteArrayOutputStreamWithPos =
                new ByteArrayOutputStreamWithPos();
        DataOutputView dataOutputView =
                new DataOutputViewStreamWrapper(byteArrayOutputStreamWithPos);

        CopyOnWriteStateTableSnapshot<Integer, Integer, Float> snapshot = table.stateSnapshot();
        for (int group = 0; group < numberOfKeyGroups; group++) {
            snapshot.writeStateInKeyGroup(dataOutputView, group);
            // resource used by one key group should be released after the snapshot is successful
            assertThat(isResourceReleasedForKeyGroup(table, group)).isTrue();
        }
        snapshot.release();
        verifyResourceIsReleasedForAllKeyGroup(table, 1);
    }

    /** This tests that resource can be released for a failed snapshot. */
    @Test
    void testReleaseForFailedSnapshot() throws IOException {
        int numberOfKeyGroups = 10;
        CopyOnWriteStateTable<Integer, Integer, Float> table =
                createStateTableForSnapshotRelease(numberOfKeyGroups);

        ByteArrayOutputStreamWithPos byteArrayOutputStreamWithPos =
                new ByteArrayOutputStreamWithPos();
        DataOutputView dataOutputView =
                new DataOutputViewStreamWrapper(byteArrayOutputStreamWithPos);

        CopyOnWriteStateTableSnapshot<Integer, Integer, Float> snapshot = table.stateSnapshot();
        // only snapshot part of key groups to simulate a failed snapshot
        for (int group = 0; group < numberOfKeyGroups / 2; group++) {
            snapshot.writeStateInKeyGroup(dataOutputView, group);
            assertThat(isResourceReleasedForKeyGroup(table, group)).isTrue();
        }
        for (int group = numberOfKeyGroups / 2; group < numberOfKeyGroups; group++) {
            assertThat(isResourceReleasedForKeyGroup(table, group)).isFalse();
        }
        snapshot.release();
        verifyResourceIsReleasedForAllKeyGroup(table, 2);
    }

    private CopyOnWriteStateTable<Integer, Integer, Float> createStateTableForSnapshotRelease(
            int numberOfKeyGroups) {
        RegisteredKeyValueStateBackendMetaInfo<Integer, Float> metaInfo =
                new RegisteredKeyValueStateBackendMetaInfo<>(
                        StateDescriptor.Type.VALUE,
                        "test",
                        IntSerializer.INSTANCE,
                        FloatSerializer.INSTANCE);

        MockInternalKeyContext<Integer> mockKeyContext =
                new MockInternalKeyContext<>(0, numberOfKeyGroups - 1, numberOfKeyGroups);
        CopyOnWriteStateTable<Integer, Integer, Float> table =
                new CopyOnWriteStateTable<>(mockKeyContext, metaInfo, IntSerializer.INSTANCE);

        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < 1000; i++) {
            mockKeyContext.setCurrentKeyAndKeyGroup(i);
            table.put(random.nextInt(), random.nextFloat());
        }

        return table;
    }

    private void verifyResourceIsReleasedForAllKeyGroup(
            CopyOnWriteStateTable table, int snapshotVersion) {
        StateMap[] stateMaps = table.getState();
        for (StateMap map : stateMaps) {
            assertThat(((CopyOnWriteStateMap) map).getSnapshotVersions().contains(snapshotVersion))
                    .isFalse();
        }
    }

    private boolean isResourceReleasedForKeyGroup(CopyOnWriteStateTable table, int keyGroup) {
        CopyOnWriteStateMap stateMap = (CopyOnWriteStateMap) table.getMapForKeyGroup(keyGroup);
        return !stateMap.getSnapshotVersions().contains(1);
    }
}
