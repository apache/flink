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

package org.apache.flink.table.runtime.operators.join;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.table.runtime.operators.join.interval.RestorableCleanupTimer;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KeyedCoProcessOperatorWithWatermarkDelayTest {

    @Test
    void testFreshOperatorDoesNotRepairRestoredTimers() throws Exception {
        TrackingCleanupTimerFunction function = new TrackingCleanupTimerFunction();
        KeyedTwoInputStreamOperatorTestHarness<String, String, String, String> harness =
                createHarness(function);
        harness.open();

        advanceWatermark(harness, 1L);

        assertThat(function.repairCalls).isZero();
        harness.close();
    }

    @Test
    void testRestoredOperatorRepairsTimersExactlyOnce() throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<String, String, String, String> harness =
                createHarness(new TrackingCleanupTimerFunction());
        harness.open();
        harness.prepareSnapshotPreBarrier(0L);
        OperatorSubtaskState snapshot = harness.snapshot(0L, 0L);
        harness.close();

        TrackingCleanupTimerFunction restoredFunction = new TrackingCleanupTimerFunction();
        harness = createHarness(restoredFunction);
        harness.setup();
        harness.initializeState(snapshot);
        harness.open();

        advanceWatermark(harness, 1L);
        advanceWatermark(harness, 2L);

        assertThat(restoredFunction.repairCalls).isEqualTo(1);
        harness.close();
    }

    private static void advanceWatermark(
            KeyedTwoInputStreamOperatorTestHarness<String, String, String, String> harness,
            long timestamp)
            throws Exception {
        harness.processWatermark1(new Watermark(timestamp));
        harness.processWatermark2(new Watermark(timestamp));
    }

    private static KeyedTwoInputStreamOperatorTestHarness<String, String, String, String>
            createHarness(TrackingCleanupTimerFunction function) throws Exception {
        return new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperatorWithWatermarkDelay<>(function, 1L),
                value -> value,
                value -> value,
                Types.STRING);
    }

    private static class TrackingCleanupTimerFunction
            extends KeyedCoProcessFunction<String, String, String, String>
            implements RestorableCleanupTimer {

        private int repairCalls;

        @Override
        public void processElement1(String value, Context ctx, Collector<String> out) {}

        @Override
        public void processElement2(String value, Context ctx, Collector<String> out) {}

        @Override
        public <K> void repairRestoredCleanupTimers(
                KeyedStateBackend<K> backend, InternalTimerService<VoidNamespace> timers) {
            repairCalls++;
        }
    }
}
