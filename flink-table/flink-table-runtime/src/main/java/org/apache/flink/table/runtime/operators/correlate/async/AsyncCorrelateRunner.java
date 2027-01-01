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

package org.apache.flink.table.runtime.operators.correlate.async;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.async.CollectionSupplier;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.conversion.DataStructureConverter;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.runtime.generated.GeneratedFunction;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;

/**
 * Async function runner for {@link org.apache.flink.table.functions.AsyncTableFunction}. It invokes
 * the UDF for each of the input rows, joining the responses with the input.
 */
public class AsyncCorrelateRunner extends RichAsyncFunction<RowData, RowData> {

    private static final long serialVersionUID = 1L;

    /**
     * Retry predicate for the runner's output. A LEFT join pads an empty result before the operator
     * sees it, so the padded row counts as empty here: LEFT retries exactly like INNER, and the
     * operator emits the padded row once retries are exhausted.
     */
    public static final EmptyOrNullPaddedResultPredicate EMPTY_OR_NULL_PADDED_RESPONSE =
            new EmptyOrNullPaddedResultPredicate();

    private final GeneratedFunction<AsyncFunction<RowData, Object>> generatedFetcher;
    private final DataStructureConverter<RowData, Object> fetcherConverter;
    private final FlinkJoinType joinType;
    private final RowType resultType;
    private transient AsyncFunction<RowData, Object> fetcher;
    private transient GenericRowData nullRow;

    public AsyncCorrelateRunner(
            GeneratedFunction<AsyncFunction<RowData, Object>> generatedFetcher,
            DataStructureConverter<RowData, Object> fetcherConverter,
            FlinkJoinType joinType,
            RowType resultType) {
        Preconditions.checkArgument(
                joinType == FlinkJoinType.LEFT || joinType == FlinkJoinType.INNER,
                "Only LEFT and INNER join types are supported.");
        this.generatedFetcher = generatedFetcher;
        this.fetcherConverter = fetcherConverter;
        this.joinType = joinType;
        this.resultType = resultType;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);

        ClassLoader cl = getRuntimeContext().getUserCodeClassLoader();
        this.fetcher = generatedFetcher.newInstance(cl);

        FunctionUtils.setFunctionRuntimeContext(fetcher, getRuntimeContext());
        FunctionUtils.openFunction(fetcher, openContext);

        fetcherConverter.open(cl);
        this.nullRow = new GenericRowData(resultType.getFieldCount());
    }

    @Override
    public void asyncInvoke(RowData input, ResultFuture<RowData> resultFuture) throws Exception {
        try {
            JoinedRowResultFuture outResultFuture =
                    new JoinedRowResultFuture(input, resultFuture, fetcherConverter);

            fetcher.asyncInvoke(input, outResultFuture);
        } catch (Throwable t) {
            resultFuture.completeExceptionally(t);
        }
    }

    @Override
    public void timeout(RowData input, ResultFuture<RowData> resultFuture) throws Exception {
        // Forward to the user UDF's timeout(...) so the FLIP-498 custom-timeout contract reaches
        // correlate queries the same way it reaches lookup join.
        try {
            JoinedRowResultFuture outResultFuture =
                    new JoinedRowResultFuture(input, resultFuture, fetcherConverter);

            fetcher.timeout(input, outResultFuture);
        } catch (Throwable t) {
            resultFuture.completeExceptionally(t);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        FunctionUtils.closeFunction(fetcher);
    }

    private final class JoinedRowResultFuture implements ResultFuture<Object> {
        private final DataStructureConverter<RowData, Object> resultConverter;

        private RowData leftRow;
        private ResultFuture<RowData> realOutput;

        private JoinedRowResultFuture(
                RowData row,
                ResultFuture<RowData> resultFuture,
                DataStructureConverter<RowData, Object> resultConverter) {
            this.leftRow = row;
            this.realOutput = resultFuture;
            this.resultConverter = resultConverter;
        }

        @Override
        public void complete(Collection<Object> result) {
            try {
                completeResultFuture(result);
            } catch (Throwable t) {
                realOutput.completeExceptionally(t);
            }
        }

        private void completeResultFuture(Collection<Object> result) {
            // The converter is shared by all in-flight futures and is not thread-safe, so convert
            // in the supplier, which the operator runs on the mailbox thread.
            realOutput.complete(
                    () -> {
                        Collection<RowData> rightRows = wrapPrimitivesAndConvert(result);
                        if (rightRows == null || rightRows.isEmpty()) {
                            if (joinType == FlinkJoinType.LEFT) {
                                return Collections.singletonList(
                                        new NullPaddedRowData(
                                                leftRow.getRowKind(), leftRow, nullRow));
                            }
                            return Collections.emptyList();
                        } else {
                            List<RowData> outRows = new ArrayList<>();
                            for (RowData rightRow : rightRows) {
                                RowData outRow =
                                        new JoinedRowData(leftRow.getRowKind(), leftRow, rightRow);
                                outRows.add(outRow);
                            }
                            return outRows;
                        }
                    });
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        private Collection<RowData> wrapPrimitivesAndConvert(Collection<Object> result) {
            Collection<RowData> rowDataCollection;
            if (resultConverter.isIdentityConversion()) {
                rowDataCollection = (Collection) result;
            } else {
                rowDataCollection = new ArrayList<>(result.size());
                for (Object element : result) {
                    if (element instanceof RowData) {
                        rowDataCollection.add((RowData) element);
                    } else {
                        rowDataCollection.add(resultConverter.toInternal(element));
                    }
                }
            }
            return rowDataCollection;
        }

        @Override
        public void completeExceptionally(Throwable error) {
            realOutput.completeExceptionally(error);
        }

        @Override
        public void complete(CollectionSupplier<Object> supplier) {
            throw new UnsupportedOperationException();
        }

        public void close() throws Exception {}
    }

    /** A LEFT join row whose right side is padded with nulls because the function had no rows. */
    static final class NullPaddedRowData extends JoinedRowData {

        NullPaddedRowData(RowKind rowKind, RowData leftRow, RowData nullRow) {
            super(rowKind, leftRow, nullRow);
        }
    }

    /** Returns true if the response is null, empty, or a single null-padded row. */
    public static final class EmptyOrNullPaddedResultPredicate
            implements Predicate<Collection<RowData>>, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Collection<RowData> c) {
            return c == null
                    || c.isEmpty()
                    || (c.size() == 1 && c.iterator().next() instanceof NullPaddedRowData);
        }
    }
}
