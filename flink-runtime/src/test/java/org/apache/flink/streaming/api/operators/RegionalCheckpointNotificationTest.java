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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.RegionalCheckpointInfo;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.runtime.asyncprocessing.operators.AsyncStreamFlatMap;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.asyncprocessing.AsyncKeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.runtime.state.StateBackendTestUtils.buildAsyncStateBackend;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies that each UDF receives only the callback for its own region. */
class RegionalCheckpointNotificationTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversEachOutcomeExactlyOnce(boolean async) throws Exception {
        CheckpointAwareFunction function = new CheckpointAwareFunction();
        OneInputStreamOperator<Integer, Integer> operator =
                async ? new AsyncStreamFlatMap<>(function) : new StreamFlatMap<>(function);
        try (OneInputStreamOperatorTestHarness<Integer, Integer> harness =
                async
                        ? AsyncKeyedOneInputStreamOperatorTestHarness.create(
                                operator, value -> value, BasicTypeInfo.INT_TYPE_INFO)
                        : new OneInputStreamOperatorTestHarness<>(operator)) {
            if (async) {
                harness.setStateBackend(buildAsyncStateBackend(new HashMapStateBackend()));
            }
            harness.open();
            RegionalCheckpointInfo info =
                    new RegionalCheckpointInfo(Map.of(1L, Set.of("operator#0")));
            operator.notifyCheckpointComplete(1L);
            operator.notifyRegionalCheckpointComplete(2L, info);
            operator.notifyRegionalCheckpointFallback(3L, 2L);

            assertThat(function.events)
                    .containsExactly("complete 1", "regional 2", "fallback 3 to 2");
            assertThat(function.info).isSameAs(info);
        }
    }

    private static class CheckpointAwareFunction
            implements FlatMapFunction<Integer, Integer>, CheckpointListener {
        private static final long serialVersionUID = 1L;

        private final List<String> events = new ArrayList<>();
        private RegionalCheckpointInfo info;

        @Override
        public void flatMap(Integer value, Collector<Integer> output) {
            output.collect(value);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            events.add("complete " + checkpointId);
        }

        @Override
        public void notifyRegionalCheckpointComplete(
                long checkpointId, RegionalCheckpointInfo info) {
            this.info = info;
            events.add("regional " + checkpointId);
        }

        @Override
        public void notifyRegionalCheckpointFallback(long checkpointId, long fallbackCheckpointId) {
            events.add("fallback " + checkpointId + " to " + fallbackCheckpointId);
        }
    }
}
