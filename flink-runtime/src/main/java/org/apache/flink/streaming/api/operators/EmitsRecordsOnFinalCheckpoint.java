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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.annotation.Internal;

/**
 * Implemented by an operator factory whose operator emits records downstream on the final
 * checkpoint's {@code notifyCheckpointComplete}, that is after {@code endInput}.
 *
 * <p>A task broadcasts {@code EndOfData} after {@code endInput}, so a downstream task would finish
 * before these records arrive. The task that contains such an operator therefore defers {@code
 * EndOfData} until its final checkpoint completes, and the scheduler triggers that checkpoint
 * without waiting for the tasks downstream.
 */
@Internal
public interface EmitsRecordsOnFinalCheckpoint {

    /**
     * Whether the operator emits records on the final checkpoint's {@code
     * notifyCheckpointComplete}.
     */
    boolean emitsRecordsOnFinalCheckpoint();
}
