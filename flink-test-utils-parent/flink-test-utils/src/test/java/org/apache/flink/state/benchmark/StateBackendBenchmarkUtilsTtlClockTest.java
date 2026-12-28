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

package org.apache.flink.state.benchmark;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.StateBackendType;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.cleanUp;
import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.createKeyedStateBackend;
import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.getValueState;
import static org.assertj.core.api.Assertions.assertThat;

/** Checks that the benchmark state backends run state TTL on the supplied clock. */
class StateBackendBenchmarkUtilsTtlClockTest {

    @ParameterizedTest
    // Batch execution clears state on key changes and does not use the TTL clock.
    @EnumSource(
            value = StateBackendType.class,
            mode = EnumSource.Mode.EXCLUDE,
            names = "BATCH_EXECUTION")
    void expiresStateWithSuppliedClock(StateBackendType backendType, @TempDir File directory)
            throws Exception {
        final AtomicLong clock = new AtomicLong(1000);
        final KeyedStateBackend<Long> backend =
                createKeyedStateBackend(backendType, directory, clock::get);
        try {
            final ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("value", Long.class);
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofSeconds(1)).build());
            final ValueState<Long> state = getValueState(backend, descriptor);
            backend.setCurrentKey(1L);
            state.update(42L);

            clock.set(1999);
            assertThat(state.value()).isEqualTo(42L);
            clock.set(2000);
            assertThat(state.value()).isNull();
        } finally {
            cleanUp(backend);
        }
    }
}
