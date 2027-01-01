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

import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.runtime.checkpoint.SnapshotType;

import javax.annotation.Nonnull;

import java.io.Closeable;

/**
 * Interface that combines both, the {@link KeyedStateBackend} interface, which encapsulates methods
 * responsible for keyed state management and the {@link Snapshotable} which tells the system how to
 * snapshot the underlying state.
 *
 * <p><b>NOTE:</b> State backends that need to be notified of completed checkpoints can additionally
 * implement the {@link CheckpointListener} interface.
 *
 * @param <K> Type of the key by which state is keyed.
 */
public interface CheckpointableKeyedStateBackend<K>
        extends KeyedStateBackend<K>, Snapshotable<SnapshotResult<KeyedStateHandle>>, Closeable {

    /** Returns the key groups which this state backend is responsible for. */
    KeyGroupRange getKeyGroupRange();

    /**
     * Returns a {@link SavepointResources} that can be used by {@link SavepointSnapshotStrategy} to
     * write out a savepoint in the common/unified format.
     */
    @Nonnull
    SavepointResources<K> savepoint() throws Exception;

    // TODO remove this once heap-based timers are working with RocksDB incremental snapshots!
    /**
     * Whether timers have to be written to the raw keyed state, because the snapshots of this state
     * backend do not contain them.
     */
    default boolean requiresLegacySynchronousTimerSnapshots(SnapshotType checkpointType) {
        return false;
    }
}
