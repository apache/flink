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

/** An interface that allows listening on the checkpoint lifecycle. */
public interface CheckpointStatsListener {

    /** Called when a checkpoint was completed successfully. */
    default void onCompletedCheckpoint() {
        // No-op.
    }

    /**
     * Called when a savepoint completes or fails. By default, listeners receive the same
     * notifications as for ordinary checkpoints.
     */
    default void onSavepointFinished(boolean completed) {
        if (completed) {
            onCompletedCheckpoint();
        } else {
            onFailedCheckpoint();
        }
    }

    /** Called when a checkpoint failed. */
    default void onFailedCheckpoint() {
        // No-op.
    }
}
