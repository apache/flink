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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.CompositeStateHandle;
import org.apache.flink.runtime.state.IncrementalKeyedStateHandle.HandleAndLocalPath;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.PlaceholderStreamStateHandle;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.runtime.state.SharedStateRegistryImpl;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.changelog.ChangelogStateBackendHandle;
import org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory;
import org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage;
import org.apache.flink.state.common.PeriodicMaterializationManager;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.state.rocksdb.RocksDBOptionsFactory;
import org.apache.flink.testutils.junit.utils.TempDirUtils;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.concurrent.FutureUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a materialization of a {@link ChangelogKeyedStateBackend} that delegates to an
 * incremental {@link EmbeddedRocksDBStateBackend} only uploads the RocksDB files that the previous
 * confirmed materialization did not upload.
 */
class ChangelogRocksDBIncrementalMaterializationTest {

    private static final int NUM_KEY_GROUPS = 10;
    private static final KeyGroupRange KEY_GROUP_RANGE = new KeyGroupRange(0, NUM_KEY_GROUPS - 1);
    private static final int NUM_KEYS = 100;

    private static final ValueStateDescriptor<String> STATE =
            new ValueStateDescriptor<>("state", StringSerializer.INSTANCE);

    @TempDir private Path tmp;

    private MockEnvironment env;
    private CheckpointStreamFactory streamFactory;
    private SharedStateRegistry sharedStateRegistry;

    @BeforeEach
    void setUp() throws Exception {
        env =
                MockEnvironment.builder()
                        .setTaskStateManager(
                                ChangelogStateBackendTestUtils.createTaskStateManager(
                                        TempDirUtils.newFolder(tmp)))
                        .build();
        env.setCheckpointStorageAccess(
                new JobManagerCheckpointStorage().createCheckpointStorage(new JobID()));
        streamFactory = new MemCheckpointStreamFactory(4 * 1024 * 1024);
        sharedStateRegistry = new SharedStateRegistryImpl();
    }

    @Test
    void testMaterializationIsIncrementalWithoutRestore() throws Exception {
        ChangelogKeyedStateBackend<Integer> backend = createChangelogBackend(null);
        try {
            assertSecondMaterializationReusesFilesOfFirst(backend, 1L);
        } finally {
            dispose(backend);
        }
    }

    @Test
    void testMaterializationIsIncrementalAfterEnablingChangelog() throws Exception {
        // A checkpoint taken while the changelog was disabled. The RocksDB backend restores its
        // checkpoint ID as the base of the next incremental snapshot.
        KeyedStateHandle checkpointWithoutChangelog = checkpointWithoutChangelog(1000L);

        ChangelogKeyedStateBackend<Integer> backend =
                createChangelogBackend(checkpointWithoutChangelog);
        try {
            assertSecondMaterializationReusesFilesOfFirst(backend, 1001L);
        } finally {
            dispose(backend);
        }
    }

    @Test
    void testMaterializationIsIncrementalAfterRestoringChangelogCheckpoint() throws Exception {
        KeyedStateHandle checkpointWithoutChangelog = checkpointWithoutChangelog(1000L);

        ChangelogStateBackendHandle changelogCheckpoint;
        ChangelogKeyedStateBackend<Integer> backend =
                createChangelogBackend(checkpointWithoutChangelog);
        try {
            PeriodicMaterializationManager materializer = materializer(backend);
            writeKeys(backend, 0, NUM_KEYS);
            materializer.triggerMaterialization();
            changelogCheckpoint = checkpointAndConfirm(backend, 1001L).handle;
        } finally {
            dispose(backend);
        }

        backend = createChangelogBackend(changelogCheckpoint);
        try {
            assertSecondMaterializationReusesFilesOfFirst(backend, 1002L);
        } finally {
            dispose(backend);
        }
    }

    @Test
    void testMaterializationIsIncrementalAfterRestartBeforeFirstMaterialization() throws Exception {
        KeyedStateHandle checkpointWithoutChangelog = checkpointWithoutChangelog(1000L);

        // A changelog checkpoint that is taken before the first materialization still contains
        // the state that was restored from the checkpoint without changelog.
        KeyedStateHandle changelogCheckpoint;
        ChangelogKeyedStateBackend<Integer> backend =
                createChangelogBackend(checkpointWithoutChangelog);
        try {
            writeKeys(backend, 0, NUM_KEYS);
            changelogCheckpoint =
                    snapshot(backend, 1001L, CheckpointOptions.forCheckpointWithDefaultLocation());
            register(changelogCheckpoint, 1001L);
            backend.notifyCheckpointComplete(1001L);
        } finally {
            dispose(backend);
        }

        backend = createChangelogBackend(changelogCheckpoint);
        try {
            assertSecondMaterializationReusesFilesOfFirst(backend, 1002L);
        } finally {
            dispose(backend);
        }
    }

    @Test
    void testMaterializationIsIncrementalAfterRestoringNativeSavepoint() throws Exception {
        KeyedStateHandle savepoint;
        ChangelogKeyedStateBackend<Integer> backend = createChangelogBackend(null);
        try {
            PeriodicMaterializationManager materializer = materializer(backend);
            writeKeys(backend, 0, NUM_KEYS);
            materializer.triggerMaterialization();
            checkpointAndConfirm(backend, 1L);
            savepoint =
                    snapshot(
                            backend,
                            2L,
                            new CheckpointOptions(
                                    SavepointType.savepoint(SavepointFormatType.NATIVE),
                                    CheckpointStorageLocationReference.getDefault()));
            register(savepoint, 2L);
        } finally {
            dispose(backend);
        }

        backend = createChangelogBackend(savepoint);
        try {
            assertSecondMaterializationReusesFilesOfFirst(backend, 3L);
        } finally {
            dispose(backend);
        }
    }

    /**
     * Runs two materializations, each confirmed by a completed checkpoint, and verifies that the
     * second materialization references the files uploaded by the first one instead of uploading
     * them again.
     */
    private void assertSecondMaterializationReusesFilesOfFirst(
            ChangelogKeyedStateBackend<Integer> backend, long firstCheckpointId) throws Exception {
        CompletableFuture<Void> asyncFailure = new CompletableFuture<>();
        PeriodicMaterializationManager materializer =
                ChangelogStateBackendTestUtils.periodicMaterializationManager(
                        backend,
                        UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup(),
                        asyncFailure);

        writeKeys(backend, NUM_KEYS, 2 * NUM_KEYS);
        materializer.triggerMaterialization();
        MaterializedFiles first = checkpointAndConfirm(backend, firstCheckpointId);

        writeKeys(backend, 2 * NUM_KEYS, 3 * NUM_KEYS);
        materializer.triggerMaterialization();
        MaterializedFiles second = checkpointAndConfirm(backend, firstCheckpointId + 1);

        assertThat(asyncFailure).isNotCompletedExceptionally();
        assertThat(second.handle.getMaterializationID())
                .as("the second checkpoint should include a new materialization")
                .isGreaterThan(first.handle.getMaterializationID());

        Set<String> uploadedByFirst = first.uploadedFiles();
        assertThat(uploadedByFirst).as("files uploaded by the first materialization").isNotEmpty();
        assertThat(second.files.keySet()).containsAll(uploadedByFirst);
        assertThat(second.uploadedFiles())
                .as(
                        "files that the second materialization uploaded again although the "
                                + "confirmed first materialization had already uploaded them")
                .doesNotContainAnyElementsOf(uploadedByFirst);
    }

    private KeyedStateHandle checkpointWithoutChangelog(long checkpointId) throws Exception {
        CheckpointableKeyedStateBackend<Integer> backend = createBackend(rocksDB(), null);
        try {
            writeKeys(backend, 0, NUM_KEYS);
            KeyedStateHandle handle =
                    snapshot(
                            backend,
                            checkpointId,
                            CheckpointOptions.forCheckpointWithDefaultLocation());
            register(handle, checkpointId);
            return handle;
        } finally {
            IOUtils.closeQuietly(backend);
            backend.dispose();
        }
    }

    /**
     * Takes a checkpoint, records which materialized files it uploads before the shared state
     * registry replaces the placeholders, and confirms the checkpoint.
     */
    private MaterializedFiles checkpointAndConfirm(
            ChangelogKeyedStateBackend<Integer> backend, long checkpointId) throws Exception {
        ChangelogStateBackendHandle handle =
                (ChangelogStateBackendHandle)
                        snapshot(
                                backend,
                                checkpointId,
                                CheckpointOptions.forCheckpointWithDefaultLocation());
        MaterializedFiles files = new MaterializedFiles(handle);
        register(handle, checkpointId);
        backend.notifyCheckpointComplete(checkpointId);
        return files;
    }

    private KeyedStateHandle snapshot(
            CheckpointableKeyedStateBackend<Integer> backend,
            long checkpointId,
            CheckpointOptions options)
            throws Exception {
        SnapshotResult<KeyedStateHandle> result =
                FutureUtils.runIfNotDoneAndGet(
                        backend.snapshot(checkpointId, checkpointId, streamFactory, options));
        return result.getJobManagerOwnedSnapshot();
    }

    private void register(KeyedStateHandle handle, long checkpointId) {
        if (handle instanceof CompositeStateHandle) {
            ((CompositeStateHandle) handle).registerSharedStates(sharedStateRegistry, checkpointId);
        }
    }

    private static void writeKeys(
            CheckpointableKeyedStateBackend<Integer> backend, int fromKey, int toKey)
            throws Exception {
        ValueState<String> state =
                backend.getPartitionedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, STATE);
        for (int key = fromKey; key < toKey; key++) {
            backend.setCurrentKey(key);
            state.update("value-" + key);
        }
    }

    private ChangelogKeyedStateBackend<Integer> createChangelogBackend(
            KeyedStateHandle restoreHandle) throws Exception {
        return (ChangelogKeyedStateBackend<Integer>)
                createBackend(new ChangelogStateBackend(rocksDB()), restoreHandle);
    }

    private CheckpointableKeyedStateBackend<Integer> createBackend(
            StateBackend stateBackend, KeyedStateHandle restoreHandle) throws Exception {
        return ChangelogStateBackendTestUtils.createKeyedBackend(
                stateBackend,
                IntSerializer.INSTANCE,
                NUM_KEY_GROUPS,
                KEY_GROUP_RANGE,
                new UnregisteredMetricsGroup(),
                restoreHandle == null ? null : metadataRoundTrip(restoreHandle),
                env);
    }

    /** Writes the handle to checkpoint metadata and reads it back, as a restore does. */
    private KeyedStateHandle metadataRoundTrip(KeyedStateHandle handle) throws Exception {
        OperatorState operatorState =
                new OperatorState(null, null, new OperatorID(), 1, NUM_KEY_GROUPS);
        operatorState.putState(
                0, OperatorSubtaskState.builder().setManagedKeyedState(handle).build());
        CheckpointMetadata metadata =
                new CheckpointMetadata(
                        1L, Collections.singletonList(operatorState), Collections.emptyList());

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            Checkpoints.storeCheckpointMetadataWithoutExclusiveDir(metadata, out);
        }
        CheckpointMetadata reloaded;
        try (DataInputStream in =
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            reloaded =
                    Checkpoints.loadCheckpointMetadata(
                            in, getClass().getClassLoader(), tmp.toString());
        }
        return reloaded.getOperatorStates()
                .iterator()
                .next()
                .getState(0)
                .getManagedKeyedState()
                .iterator()
                .next();
    }

    private EmbeddedRocksDBStateBackend rocksDB() throws Exception {
        EmbeddedRocksDBStateBackend backend = new EmbeddedRocksDBStateBackend(true);
        backend.setDbStoragePath(TempDirUtils.newFolder(tmp).getAbsolutePath());
        // Keep the files of the first materialization alive until the second one, so that the
        // second materialization can reuse them.
        backend.setRocksDBOptions(new NoAutoCompactionOptionsFactory());
        return backend;
    }

    private static PeriodicMaterializationManager materializer(
            ChangelogKeyedStateBackend<Integer> backend) {
        return ChangelogStateBackendTestUtils.periodicMaterializationManager(
                backend,
                UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup(),
                new CompletableFuture<>());
    }

    private static void dispose(CheckpointableKeyedStateBackend<Integer> backend) {
        IOUtils.closeQuietly(backend);
        backend.dispose();
    }

    /** The shared files of the materialized part of a checkpoint. */
    private static final class MaterializedFiles {
        private final ChangelogStateBackendHandle handle;

        /** Local file name to the handle that the materialization reported for it. */
        private final Map<String, StreamStateHandle> files = new HashMap<>();

        private MaterializedFiles(ChangelogStateBackendHandle handle) {
            this.handle = handle;
            for (KeyedStateHandle materialized : handle.getMaterializedStateHandles()) {
                assertThat(materialized).isInstanceOf(IncrementalRemoteKeyedStateHandle.class);
                for (HandleAndLocalPath file :
                        ((IncrementalRemoteKeyedStateHandle) materialized).getSharedState()) {
                    files.put(file.getLocalPath(), file.getHandle());
                }
            }
        }

        /** Files that this materialization uploaded instead of referencing an earlier upload. */
        private Set<String> uploadedFiles() {
            return files.entrySet().stream()
                    .filter(e -> !(e.getValue() instanceof PlaceholderStreamStateHandle))
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toSet());
        }
    }

    /** Disables automatic compactions, so that the test controls which files are live. */
    private static final class NoAutoCompactionOptionsFactory implements RocksDBOptionsFactory {
        private static final long serialVersionUID = 1L;

        @Override
        public DBOptions createDBOptions(
                DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions;
        }

        @Override
        public ColumnFamilyOptions createColumnOptions(
                ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions.setDisableAutoCompactions(true);
        }
    }
}
