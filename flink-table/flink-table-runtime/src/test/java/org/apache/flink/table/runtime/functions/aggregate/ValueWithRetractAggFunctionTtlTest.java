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

package org.apache.flink.table.runtime.functions.aggregate;

import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.runtime.functions.aggregate.FirstValueWithRetractAggFunction.FirstValueWithRetractAccumulator;
import org.apache.flink.table.runtime.functions.aggregate.LastValueWithRetractAggFunction.LastValueWithRetractAccumulator;
import org.apache.flink.table.types.logical.BigIntType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that FIRST_VALUE/LAST_VALUE retraction does not re-read a candidate bucket after iterating
 * the order map. With state TTL, the entry can expire between iteration and a second lookup, which
 * used to fail with a NullPointerException (FLINK-41981).
 */
class ValueWithRetractAggFunctionTtlTest {

    /**
     * A map view whose candidate bucket is visible during iteration but whose {@code get} returns
     * null for it, as if the entry expired between the two reads.
     */
    private static class ExpiringMapView extends MapView<Long, List<Long>> {
        private final Long expiringKey;

        ExpiringMapView(Long expiringKey) {
            this.expiringKey = expiringKey;
        }

        @Override
        public List<Long> get(Long key) throws Exception {
            return key.equals(expiringKey) ? null : super.get(key);
        }
    }

    @Test
    void lastValueRetractCandidateExpiresBetweenIterationAndLookup() throws Exception {
        LastValueWithRetractAggFunction<Long> function =
                new LastValueWithRetractAggFunction<>(new BigIntType());
        LastValueWithRetractAccumulator<Long> acc = function.createAccumulator();
        acc.orderToValueMap = new ExpiringMapView(1L);

        function.accumulate(acc, 101L, 1L);
        function.accumulate(acc, 102L, 2L);
        function.retract(acc, 102L, 2L);

        assertThat(function.getValue(acc)).isEqualTo(101L);
        assertThat(acc.lastOrder).isEqualTo(1L);
    }

    @Test
    void firstValueRetractCandidateExpiresBetweenIterationAndLookup() throws Exception {
        FirstValueWithRetractAggFunction<Long> function =
                new FirstValueWithRetractAggFunction<>(new BigIntType());
        FirstValueWithRetractAccumulator<Long> acc = function.createAccumulator();
        acc.orderToValueMap = new ExpiringMapView(2L);

        function.accumulate(acc, 101L, 1L);
        function.accumulate(acc, 102L, 2L);
        function.retract(acc, 101L, 1L);

        assertThat(function.getValue(acc)).isEqualTo(102L);
        assertThat(acc.firstOrder).isEqualTo(2L);
    }

    @Test
    void lastValueRetractSkipsEmptyBucket() throws Exception {
        LastValueWithRetractAggFunction<Long> function =
                new LastValueWithRetractAggFunction<>(new BigIntType());
        LastValueWithRetractAccumulator<Long> acc = function.createAccumulator();
        acc.orderToValueMap.put(1L, Collections.singletonList(101L));
        acc.orderToValueMap.put(2L, Collections.emptyList());
        acc.orderToValueMap.put(3L, new ArrayList<>(Collections.singletonList(103L)));
        acc.lastValue = 103L;
        acc.lastOrder = 3L;

        function.retract(acc, 103L, 3L);

        assertThat(function.getValue(acc)).isEqualTo(101L);
        assertThat(acc.lastOrder).isEqualTo(1L);
    }
}
