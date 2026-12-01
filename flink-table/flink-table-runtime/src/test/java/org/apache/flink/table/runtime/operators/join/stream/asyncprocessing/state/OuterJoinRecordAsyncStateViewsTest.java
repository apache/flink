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

package org.apache.flink.table.runtime.operators.join.stream.asyncprocessing.state;

import org.apache.flink.api.common.state.v2.StateFuture;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.asyncprocessing.InternalAsyncFuture;
import org.apache.flink.core.state.StateFutureUtils;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.externalresource.ExternalResourceInfoProvider;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.testutils.MockEnvironmentBuilder;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.join.stream.utils.JoinInputSideSpec;
import org.apache.flink.table.runtime.operators.join.stream.utils.OuterRecord;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link OuterJoinRecordAsyncStateViews}. */
class OuterJoinRecordAsyncStateViewsTest {

    @Test
    void testFindMatchedRecordsAndNumOfAssociationsKeepsResultWhenLaterLookupHits() {
        TestRuntimeContext ctx = new TestRuntimeContext();
        OuterJoinRecordAsyncStateView stateView = createStateView(ctx);

        ctx.valueState().setValue(Tuple2.of(GenericRowData.of(11), 3));
        List<OuterRecord> first =
                resolve(stateView.findMatchedRecordsAndNumOfAssociations(r -> true));

        ctx.valueState().setValue(Tuple2.of(GenericRowData.of(22), 7));
        List<OuterRecord> second =
                resolve(stateView.findMatchedRecordsAndNumOfAssociations(r -> true));

        assertThat(first).hasSize(1);
        assertThat(first.get(0).getRecord().getInt(0)).isEqualTo(11);
        assertThat(first.get(0).getNumOfAssociations()).isEqualTo(3);
        assertThat(second).hasSize(1);
        assertThat(second.get(0).getRecord().getInt(0)).isEqualTo(22);
        assertThat(second.get(0).getNumOfAssociations()).isEqualTo(7);
    }

    @Test
    void testFindMatchedRecordsAndNumOfAssociationsKeepsResultWhenLaterLookupMisses() {
        TestRuntimeContext ctx = new TestRuntimeContext();
        OuterJoinRecordAsyncStateView stateView = createStateView(ctx);

        ctx.valueState().setValue(Tuple2.of(GenericRowData.of(11), 3));
        List<OuterRecord> first =
                resolve(stateView.findMatchedRecordsAndNumOfAssociations(r -> true));

        ctx.valueState().setValue(null);
        List<OuterRecord> second =
                resolve(stateView.findMatchedRecordsAndNumOfAssociations(r -> true));

        assertThat(first).hasSize(1);
        assertThat(first.get(0).getRecord().getInt(0)).isEqualTo(11);
        assertThat(first.get(0).getNumOfAssociations()).isEqualTo(3);
        assertThat(second).isEmpty();
    }

    private static OuterJoinRecordAsyncStateView createStateView(TestRuntimeContext ctx) {
        InternalTypeInfo<RowData> recordType =
                InternalTypeInfo.of(RowType.of(DataTypes.INT().getLogicalType()));
        return OuterJoinRecordAsyncStateViews.create(
                ctx,
                "state",
                JoinInputSideSpec.withUniqueKeyContainedByJoinKey(recordType, r -> r),
                recordType,
                0L);
    }

    @SuppressWarnings("unchecked")
    private static List<OuterRecord> resolve(StateFuture<List<OuterRecord>> future) {
        return ((InternalAsyncFuture<List<OuterRecord>>) future).get();
    }

    private static final class TestRuntimeContext extends StreamingRuntimeContext {

        private final ControllableValueState<Tuple2<RowData, Integer>> valueState =
                new ControllableValueState<>();

        private TestRuntimeContext() {
            super(
                    new MockEnvironmentBuilder().build(),
                    Collections.emptyMap(),
                    UnregisteredMetricsGroup.createOperatorMetricGroup(),
                    new OperatorID(),
                    new TestProcessingTimeService(),
                    null,
                    ExternalResourceInfoProvider.NO_EXTERNAL_RESOURCES);
        }

        ControllableValueState<Tuple2<RowData, Integer>> valueState() {
            return valueState;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> ValueState<T> getValueState(ValueStateDescriptor<T> stateProperties) {
            return (ValueState<T>) valueState;
        }
    }

    private static final class ControllableValueState<T> implements ValueState<T> {

        private T value;

        void setValue(T value) {
            this.value = value;
        }

        @Override
        public StateFuture<T> asyncValue() {
            return StateFutureUtils.completedFuture(value);
        }

        @Override
        public StateFuture<Void> asyncUpdate(T value) {
            this.value = value;
            return StateFutureUtils.completedVoidFuture();
        }

        @Override
        public T value() {
            return value;
        }

        @Override
        public void update(T value) {
            this.value = value;
        }

        @Override
        public StateFuture<Void> asyncClear() {
            this.value = null;
            return StateFutureUtils.completedVoidFuture();
        }

        @Override
        public void clear() {
            this.value = null;
        }
    }
}
