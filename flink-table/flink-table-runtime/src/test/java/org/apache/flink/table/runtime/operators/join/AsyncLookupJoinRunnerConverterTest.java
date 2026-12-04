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

import org.apache.flink.api.common.functions.AbstractRichFunction;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.async.CollectionSupplier;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.util.MockStreamingRuntimeContext;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.conversion.DataStructureConverter;
import org.apache.flink.table.runtime.generated.GeneratedFunctionWrapper;
import org.apache.flink.table.runtime.generated.GeneratedResultFutureWrapper;
import org.apache.flink.table.runtime.operators.join.lookup.AsyncLookupJoinRunner;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.data.StringData.fromString;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/** Checks that no two futures of {@link AsyncLookupJoinRunner} convert with the same converter. */
class AsyncLookupJoinRunnerConverterTest {

    private AsyncLookupJoinRunner joinRunner;

    @BeforeEach
    void before() throws Exception {
        RecordingConverter.USED.clear();
        StoringFetcherFunction.INVOKED.clear();
        StoringFetcherFunction.TIMED_OUT.clear();
        joinRunner =
                new AsyncLookupJoinRunner(
                        new GeneratedFunctionWrapper<>(new StoringFetcherFunction()),
                        new RecordingConverter(),
                        new GeneratedResultFutureWrapper<>(
                                new AsyncLookupJoinHarnessTest.TestingFetcherResultFuture()),
                        new GeneratedFunctionWrapper<>(
                                new LookupJoinHarnessTest.TestingPreFilterCondition()),
                        (RowDataSerializer)
                                InternalSerializers.<RowData>create(
                                        DataTypes.ROW(DataTypes.INT(), DataTypes.STRING())
                                                .getLogicalType()),
                        false,
                        10);
        joinRunner.setRuntimeContext(new MockStreamingRuntimeContext(1, 0));
        joinRunner.open(DefaultOpenContext.INSTANCE);
    }

    @AfterEach
    void after() throws Exception {
        joinRunner.close();
    }

    @Test
    void testInFlightFuturesUseTheirOwnConverter() throws Exception {
        final List<CapturingResultFuture> outputs = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final CapturingResultFuture output = new CapturingResultFuture();
            joinRunner.asyncInvoke(row(i, "a"), output);
            outputs.add(output);
        }
        for (int i = 0; i < 3; i++) {
            StoringFetcherFunction.INVOKED.get(i).complete(lookupResult(i));
        }

        assertThat(RecordingConverter.USED).hasSize(3).doesNotHaveDuplicates();
        for (int i = 0; i < 3; i++) {
            assertThat(outputs.get(i).result).hasSize(1);
            assertThat(outputs.get(i).result.iterator().next().getInt(2)).isEqualTo(i);
        }
    }

    @Test
    void testTimeoutReplacementsUseTheirOwnConverter() throws Exception {
        for (int i = 0; i < 2; i++) {
            final RowData input = row(i, "a");
            final CapturingResultFuture output = new CapturingResultFuture();
            joinRunner.asyncInvoke(input, output);
            joinRunner.timeout(input, output);
        }
        joinRunner.asyncInvoke(row(2, "a"), new CapturingResultFuture());

        StoringFetcherFunction.TIMED_OUT.get(0).complete(lookupResult(0));
        StoringFetcherFunction.TIMED_OUT.get(1).complete(lookupResult(1));
        StoringFetcherFunction.INVOKED.get(2).complete(lookupResult(2));

        assertThat(RecordingConverter.USED).hasSize(3).doesNotHaveDuplicates();
    }

    private static Collection<Object> lookupResult(int key) {
        return Collections.singletonList(Row.of(key, "b"));
    }

    /**
     * Converts {@link Row} to {@link RowData} and records which instance converted. Fails when it
     * was not opened.
     */
    private static final class RecordingConverter
            implements DataStructureConverter<RowData, Object> {
        private static final long serialVersionUID = 1L;
        private static final List<RecordingConverter> USED =
                Collections.synchronizedList(new ArrayList<>());

        private transient boolean opened;

        @Override
        public void open(ClassLoader classLoader) {
            opened = true;
        }

        @Override
        public RowData toInternal(Object external) {
            assertThat(opened).as("converter opened").isTrue();
            USED.add(this);
            final Row row = (Row) external;
            return GenericRowData.of(row.getField(0), fromString((String) row.getField(1)));
        }

        @Override
        public Object toExternal(RowData internal) {
            throw new UnsupportedOperationException();
        }
    }

    /** Keeps the futures of lookups and timeouts so that the test completes them. */
    public static final class StoringFetcherFunction extends AbstractRichFunction
            implements AsyncFunction<RowData, Object> {
        private static final long serialVersionUID = 1L;
        private static final List<ResultFuture<Object>> INVOKED = new ArrayList<>();
        private static final List<ResultFuture<Object>> TIMED_OUT = new ArrayList<>();

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) {
            INVOKED.add(resultFuture);
        }

        @Override
        public void timeout(RowData input, ResultFuture<Object> resultFuture) {
            TIMED_OUT.add(resultFuture);
        }
    }

    private static final class CapturingResultFuture implements ResultFuture<RowData> {
        private Collection<RowData> result;

        @Override
        public void complete(Collection<RowData> result) {
            this.result = result;
        }

        @Override
        public void complete(CollectionSupplier<RowData> supplier) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void completeExceptionally(Throwable error) {
            throw new AssertionError(error);
        }
    }
}
