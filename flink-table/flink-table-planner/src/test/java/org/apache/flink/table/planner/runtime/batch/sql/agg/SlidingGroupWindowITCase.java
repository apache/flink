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

package org.apache.flink.table.planner.runtime.batch.sql.agg;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.config.AggregatePhaseStrategy;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.planner.runtime.utils.BatchTestBase;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

import static org.apache.flink.table.planner.utils.JavaScalaConversionUtil.toJava;
import static org.assertj.core.api.Assertions.assertThat;

/** Integration tests for batch sliding group windows. */
class SlidingGroupWindowITCase extends BatchTestBase {

    @Test
    void testSlidingWindowOnePhaseWithTimeAttributeAfterAggregateInput() {
        tableConfig()
                .set(
                        OptimizerConfigOptions.TABLE_OPTIMIZER_AGG_PHASE_STRATEGY,
                        AggregatePhaseStrategy.ONE_PHASE);
        tableConfig().setLocalTimeZone(ZoneId.of("UTC"));

        final LocalDateTime rt = LocalDateTime.parse("2001-09-09T01:46:40");
        registerJavaCollection(
                "T",
                List.of(Row.of(1, 7000L, rt)),
                Types.ROW(Types.INT, Types.LONG, Types.LOCAL_DATE_TIME),
                "k, v, rt");

        final String unkeyedQuery =
                "SELECT SUM(v), HOP_START(rt, INTERVAL '3' SECOND, INTERVAL '12' SECOND) "
                        + "FROM T GROUP BY HOP(rt, INTERVAL '3' SECOND, INTERVAL '12' SECOND)";
        assertThat(toJava(executeQuery(unkeyedQuery)))
                .containsExactlyInAnyOrder(
                        Row.of(7000L, rt.withSecond(30)),
                        Row.of(7000L, rt.withSecond(33)),
                        Row.of(7000L, rt.withSecond(36)),
                        Row.of(7000L, rt.withSecond(39)));

        final String keyedQuery =
                "SELECT k, SUM(v), HOP_START(rt, INTERVAL '3' SECOND, INTERVAL '12' SECOND) "
                        + "FROM T GROUP BY k, HOP(rt, INTERVAL '3' SECOND, INTERVAL '12' SECOND)";
        assertThat(toJava(executeQuery(keyedQuery)))
                .containsExactlyInAnyOrder(
                        Row.of(1, 7000L, rt.withSecond(30)),
                        Row.of(1, 7000L, rt.withSecond(33)),
                        Row.of(1, 7000L, rt.withSecond(36)),
                        Row.of(1, 7000L, rt.withSecond(39)));
    }
}
