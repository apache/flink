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

package org.apache.flink.runtime.state;

import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.SingleThreadAccessCheckingTypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.heap.TestDuplicateSerializer;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage;
import org.apache.flink.streaming.api.operators.StreamOperatorStateHandler;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameter;
import org.apache.flink.testutils.junit.extensions.parameterized.ParameterizedTestExtension;
import org.apache.flink.testutils.junit.extensions.parameterized.Parameters;
import org.apache.flink.testutils.junit.utils.TempDirUtils;
import org.apache.flink.util.function.SupplierWithException;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the keyed state backend and operator state backend, as created by the {@link
 * HashMapStateBackend}.
 */
@ExtendWith(ParameterizedTestExtension.class)
public class HashMapStateBackendTest extends StateBackendTestBase<HashMapStateBackend> {

    @TempDir private static java.nio.file.Path tempFolder;

    @Parameters
    public static List<Object[]> modes() {
        return Arrays.asList(
                new Object[][] {
                    {
                        (SupplierWithException<CheckpointStorage, IOException>)
                                JobManagerCheckpointStorage::new
                    },
                    {
                        (SupplierWithException<CheckpointStorage, IOException>)
                                () -> {
                                    String checkpointPath =
                                            TempDirUtils.newFolder(tempFolder).toURI().toString();
                                    return new FileSystemCheckpointStorage(
                                            new Path(checkpointPath), 0, -1);
                                }
                    }
                });
    }

    @Parameter public SupplierWithException<CheckpointStorage, IOException> storageSupplier;

    @Override
    protected ConfigurableStateBackend getStateBackend() {
        return new HashMapStateBackend();
    }

    @Override
    protected CheckpointStorage getCheckpointStorage() throws Exception {
        return storageSupplier.get();
    }

    @Override
    protected boolean supportsAsynchronousSnapshots() {
        return true;
    }

    @Override
    protected boolean isSerializerPresenceRequiredOnRestore() {
        return true;
    }

    @TestTemplate
    void testCanonicalSavepointDoesNotAccessTaskSerializerConcurrently() throws Exception {
        assertThat(SingleThreadAccessCheckingTypeSerializer.class.desiredAssertionStatus())
                .isTrue();
        final OneShotLatch copying = new OneShotLatch();
        final OneShotLatch resume = new OneShotLatch();
        class BlockingSerializer extends TestDuplicateSerializer {
            @Override
            public TypeSerializer<Integer> duplicate() {
                return new BlockingSerializer();
            }

            @Override
            public Integer copy(Integer value) {
                copying.trigger();
                resume.awaitQuietly(10, TimeUnit.SECONDS);
                return value;
            }
        }

        try (CheckpointableKeyedStateBackend<Integer> backend =
                        createKeyedBackend(IntSerializer.INSTANCE);
                CloseableRegistry registry = new CloseableRegistry()) {
            final ValueState<Integer> state =
                    backend.getPartitionedState(
                            VoidNamespace.INSTANCE,
                            VoidNamespaceSerializer.INSTANCE,
                            new ValueStateDescriptor<>(
                                    "state",
                                    new SingleThreadAccessCheckingTypeSerializer<>(
                                            new BlockingSerializer())));
            backend.setCurrentKey(1);
            state.update(42);
            final RunnableFuture<SnapshotResult<KeyedStateHandle>> savepoint =
                    canonicalSavepoint(backend, registry);

            // A read of the live state triggers copy-on-write while the savepoint is pending.
            final FutureTask<Integer> read = new FutureTask<>(state::value);
            new Thread(read, "heap-state-reader").start();
            try {
                copying.await(10, TimeUnit.SECONDS);
                savepoint.run();
                savepoint.get().getJobManagerOwnedSnapshot().discardState();
            } finally {
                resume.trigger();
                savepoint.cancel(true);
                assertThat(read.get(10, TimeUnit.SECONDS)).isEqualTo(42);
            }
        }
    }

    @TestTemplate
    void testCanonicalSavepointRestoresRegisteredPojoInsideUnregisteredSubclass() throws Exception {
        ((SerializerConfigImpl) env.getExecutionConfig().getSerializerConfig())
                .registerPojoType(RegisteredPayload.class);
        final RegisteredPayload payload = new RegisteredPayload();
        payload.size = 3;
        payload.timestamp = 12345L;
        final UnregisteredValue value = new UnregisteredValue();
        value.id = 5;
        value.payload = payload;

        final KeyedStateHandle handle;
        try (CheckpointableKeyedStateBackend<Integer> writer =
                        createKeyedBackend(IntSerializer.INSTANCE);
                CloseableRegistry registry = new CloseableRegistry();
                SharedStateRegistry sharedState = new SharedStateRegistryImpl()) {
            // The heap first serializes the outer subclass after capturing the savepoint header.
            nestedPojoState(writer).update(value);
            handle = runSnapshot(canonicalSavepoint(writer, registry), sharedState);
        }

        try (CheckpointableKeyedStateBackend<Integer> reader =
                restoreKeyedBackend(IntSerializer.INSTANCE, handle)) {
            final BaseValue restored = nestedPojoState(reader).value();
            assertThat(restored).isExactlyInstanceOf(UnregisteredValue.class);
            assertThat(restored.id).isEqualTo(value.id);
            final Payload restoredPayload = ((UnregisteredValue) restored).payload;
            assertThat(restoredPayload).isExactlyInstanceOf(RegisteredPayload.class);
            assertThat(restoredPayload.size).isEqualTo(payload.size);
            assertThat(((RegisteredPayload) restoredPayload).timestamp)
                    .isEqualTo(payload.timestamp);
        } finally {
            handle.discardState();
        }
    }

    private RunnableFuture<SnapshotResult<KeyedStateHandle>> canonicalSavepoint(
            CheckpointableKeyedStateBackend<Integer> backend, CloseableRegistry registry)
            throws Exception {
        final CheckpointOptions options =
                new CheckpointOptions(
                        SavepointType.savepoint(SavepointFormatType.CANONICAL),
                        CheckpointStorageLocationReference.getDefault());
        return StreamOperatorStateHandler.prepareCanonicalSavepoint(backend, registry)
                .snapshot(1L, 0L, createStreamFactory(), options);
    }

    private static ValueState<BaseValue> nestedPojoState(
            CheckpointableKeyedStateBackend<Integer> backend) throws Exception {
        backend.setCurrentKey(1);
        return backend.getPartitionedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ValueStateDescriptor<>("nested", BaseValue.class));
    }

    public static class BaseValue {
        public int id;
    }

    public static class UnregisteredValue extends BaseValue {
        public Payload payload;
    }

    public static class Payload {
        public int size;
    }

    public static class RegisteredPayload extends Payload {
        public long timestamp;
    }

    // disable these because the verification does not work for this state backend
    @Override
    @TestTemplate
    void testValueStateRestoreWithWrongSerializers() {}

    @Override
    @TestTemplate
    void testListStateRestoreWithWrongSerializers() {}

    @Override
    @TestTemplate
    void testReducingStateRestoreWithWrongSerializers() {}

    @Override
    @TestTemplate
    void testMapStateRestoreWithWrongSerializers() {}
}
