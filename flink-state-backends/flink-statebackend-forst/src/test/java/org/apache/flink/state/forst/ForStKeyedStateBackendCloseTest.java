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

package org.apache.flink.state.forst;

import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.util.function.ThrowingRunnable;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests what {@link ForStKeyedStateBackend} releases on close and on dispose. */
class ForStKeyedStateBackendCloseTest extends ForStStateTestBase {

    @Test
    void testCloseCancelsSnapshotAndKeepsStateAccessible() throws Exception {
        ValueState<Integer> state = createValueState();
        setCurrentContext("record", "key");
        state.update(42);

        assertCancelsSnapshot(keyedBackend::close);

        // Checked first, since accessing a closed database may crash the JVM.
        assertThat(keyedBackend.db.isOwningHandle()).isTrue();
        assertThat(state.value()).isEqualTo(42);

        keyedBackend.dispose();
        assertThat(keyedBackend.db.isOwningHandle()).isFalse();
    }

    @Test
    void testDisposeCancelsSnapshot() throws Exception {
        createValueState();

        assertCancelsSnapshot(keyedBackend::dispose);

        assertThat(keyedBackend.db.isOwningHandle()).isFalse();
    }

    /**
     * Asserts that the action cancels a snapshot that never runs but holds a lease on the database.
     * The action runs in the test thread, because ForSt may crash the JVM if the database is
     * disposed by another thread than the one that created it.
     */
    private void assertCancelsSnapshot(ThrowingRunnable<Exception> action) throws Exception {
        RunnableFuture<SnapshotResult<KeyedStateHandle>> snapshot = prepareSnapshot();
        AtomicBoolean unblocked = new AtomicBoolean();
        CompletableFuture<Void> unblock =
                CompletableFuture.runAsync(
                        () -> {
                            unblocked.set(true);
                            snapshot.cancel(true);
                        },
                        CompletableFuture.delayedExecutor(30, TimeUnit.SECONDS));
        try {
            action.run();
            assertThat(unblocked).as("unblocked by the timeout").isFalse();
            assertThat(snapshot.isCancelled()).isTrue();
        } finally {
            unblock.cancel(false);
            snapshot.cancel(true);
        }
    }

    private ValueState<Integer> createValueState() throws Exception {
        return keyedBackend.createState(
                1,
                IntSerializer.INSTANCE,
                new ValueStateDescriptor<>("value-state", IntSerializer.INSTANCE));
    }

    private RunnableFuture<SnapshotResult<KeyedStateHandle>> prepareSnapshot() throws Exception {
        return keyedBackend.snapshot(
                1L,
                System.currentTimeMillis(),
                env.getCheckpointStorageAccess()
                        .resolveCheckpointStorageLocation(
                                1L, CheckpointStorageLocationReference.getDefault()),
                CheckpointOptions.forCheckpointWithDefaultLocation());
    }
}
