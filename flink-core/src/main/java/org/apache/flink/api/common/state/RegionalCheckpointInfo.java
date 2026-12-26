/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.api.common.state;

import org.apache.flink.annotation.PublicEvolving;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Describes the state reused by a completed checkpoint. A global checkpoint has no fallbacks.
 * Regional checkpoints group the affected operator subtasks by the historical checkpoint they
 * reference.
 */
@PublicEvolving
public final class RegionalCheckpointInfo implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final RegionalCheckpointInfo GLOBAL =
            new RegionalCheckpointInfo(Collections.emptyMap());

    private final Map<Long, Set<String>> fallbackCheckpointSubtasks;

    public RegionalCheckpointInfo(Map<Long, Set<String>> fallbackCheckpointSubtasks) {
        final Map<Long, Set<String>> copy = new HashMap<>();
        fallbackCheckpointSubtasks.forEach((id, subtasks) -> copy.put(id, Set.copyOf(subtasks)));
        this.fallbackCheckpointSubtasks = Collections.unmodifiableMap(copy);
    }

    /** Returns a {@link RegionalCheckpointInfo} representing a global checkpoint. */
    public static RegionalCheckpointInfo globalCheckpoint() {
        return GLOBAL;
    }

    /**
     * Returns {@code true} if this is a global checkpoint where all tasks acknowledged
     * successfully.
     */
    public boolean isGlobalCheckpoint() {
        return fallbackCheckpointSubtasks.isEmpty();
    }

    /**
     * Returns the set of fallback checkpoint IDs referenced by this regional checkpoint.
     *
     * <p>For a global checkpoint, this returns an empty set. For a regional checkpoint, each ID in
     * the returned set represents a historical checkpoint whose state is used by some subtasks in
     * this completed checkpoint.
     */
    public Set<Long> getFallbackCheckpointIds() {
        return fallbackCheckpointSubtasks.keySet();
    }

    /**
     * Returns the full mapping from fallback checkpoint IDs to the set of subtask identifiers whose
     * state originates from that historical checkpoint.
     *
     * <p>Each identifier consists of the hexadecimal operator ID, a {@code #}, and the zero-based
     * subtask index. Chained operators have separate identifiers even when they share a task name.
     *
     * <p>For a global checkpoint, this returns an empty map.
     */
    public Map<Long, Set<String>> getFallbackCheckpointSubtasks() {
        return fallbackCheckpointSubtasks;
    }
}
