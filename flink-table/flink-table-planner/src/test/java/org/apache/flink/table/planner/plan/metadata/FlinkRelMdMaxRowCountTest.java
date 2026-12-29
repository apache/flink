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

package org.apache.flink.table.planner.plan.metadata;

import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.util.ImmutableBitSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link FlinkRelMdMaxRowCount}. */
class FlinkRelMdMaxRowCountTest extends FlinkRelMdHandlerTestBase {

    @Test
    void testGetMaxRowCountOnWindowAggregateWithEmptyGroupSet() {
        assertThat(mq().getMaxRowCount(withEmptyGroupSet(logicalWindowAgg())))
                .isEqualTo(Double.POSITIVE_INFINITY);
        assertThat(mq().getMaxRowCount(withEmptyGroupSet(flinkLogicalWindowAgg())))
                .isEqualTo(Double.POSITIVE_INFINITY);
    }

    @Test
    void testGetMaxRowCountOnAggregateWithEmptyGroupSet() {
        assertThat(mq().getMaxRowCount(withEmptyGroupSet(logicalAgg()))).isEqualTo(1D);
        assertThat(mq().getMaxRowCount(withEmptyGroupSet(flinkLogicalAgg()))).isEqualTo(1D);
    }

    private static Aggregate withEmptyGroupSet(Aggregate agg) {
        final ImmutableBitSet groupSet = ImmutableBitSet.of();
        return agg.copy(agg.getTraitSet(), agg.getInput(), groupSet, List.of(groupSet), List.of());
    }
}
