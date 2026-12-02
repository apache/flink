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

package org.apache.flink.table.runtime.functions.ptf;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.StateTypeStrategy;
import org.apache.flink.table.types.inference.utils.CallContextUtils;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.RowKind;

import java.time.Duration;
import java.util.LinkedHashMap;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.IDLE_STATE_RETENTION;
import static org.apache.flink.table.functions.definitions.DeduplicateDefinition.ARG_INPUT;
import static org.apache.flink.table.functions.definitions.DeduplicateDefinition.ARG_STATE_TTL;

/** Base class of the {@link Deduplicate} implementations. */
@Internal
abstract class DeduplicateFunctionBase extends BuiltInProcessTableFunction<RowData> {

    private static final long serialVersionUID = 1L;

    protected final int[] outputIndices;

    protected final boolean isTtlEnabled;

    protected final boolean isUpdateBeforeEmitted;

    private final LogicalType[] inputTypes;

    private transient RowDataSerializer inputSerializer;

    private transient ProjectedRowData projectedRow;

    private transient JoinedRowData outputRow;

    private transient RowData emptyRow;

    DeduplicateFunctionBase(
            final SpecializedContext context,
            final LinkedHashMap<String, StateTypeStrategy> stateStrategies) {
        super(BuiltInFunctionDefinitions.DEDUPLICATE, context, stateStrategies);
        final CallContext callContext = context.getCallContext();
        this.outputIndices =
                CallContextUtils.computeOutputIndices(
                        CallContextUtils.getTableSemanticsOrThrow(callContext, ARG_INPUT));
        final Duration effectiveTtl =
                CallContextUtils.getStateTtl(callContext, ARG_STATE_TTL)
                        .orElseGet(() -> context.getConfiguration().get(IDLE_STATE_RETENTION));
        this.isTtlEnabled = !effectiveTtl.isZero();
        this.isUpdateBeforeEmitted =
                callContext
                        .getOutputChangelogMode()
                        .map(mode -> mode.contains(RowKind.UPDATE_BEFORE))
                        .orElse(false);
        this.inputTypes =
                DataType.getFieldDataTypes(inputRowType(context)).stream()
                        .map(DataType::getLogicalType)
                        .toArray(LogicalType[]::new);
    }

    @Override
    public void open(final FunctionContext context) throws Exception {
        super.open(context);
        inputSerializer = new RowDataSerializer(inputTypes);
        projectedRow = ProjectedRowData.from(outputIndices);
        outputRow = new JoinedRowData();
        emptyRow = GenericRowData.of();
    }

    /** Returns the type of a full input row, as kept in state. */
    static DataType inputRowType(final SpecializedContext context) {
        return DataTypes.ROW(
                DataType.getFields(
                        CallContextUtils.getTableSemanticsOrThrow(
                                        context.getCallContext(), ARG_INPUT)
                                .dataType()));
    }

    /** Returns a copy of the input row with row kind INSERT, so that equal rows compare equal. */
    protected BinaryRowData toStateRow(final RowData input) {
        return copyAsStateRow(toBinaryRow(input));
    }

    /** Returns the input as a binary row without copying it, valid until the next call. */
    protected BinaryRowData toBinaryRow(final RowData input) {
        return inputSerializer.toBinaryRow(input);
    }

    protected static BinaryRowData copyAsStateRow(final BinaryRowData row) {
        final BinaryRowData copy = row.copy();
        copy.setRowKind(RowKind.INSERT);
        return copy;
    }

    /** Returns whether the row equals the state row, ignoring its row kind. */
    protected static boolean isSameAsStateRow(final BinaryRowData row, final RowData stateRow) {
        final RowKind kind = row.getRowKind();
        row.setRowKind(RowKind.INSERT);
        final boolean isSame = row.equals(stateRow);
        row.setRowKind(kind);
        return isSame;
    }

    /** Emits the output columns of a row that is not held in state, setting its row kind. */
    protected void emit(final RowKind kind, final RowData row) {
        projectedRow.replaceRow(row);
        projectedRow.setRowKind(kind);
        collect(projectedRow);
    }

    /**
     * Emits the output columns of a row held in state with the given row kind, leaving it as is.
     */
    protected void emitStateRow(final RowKind kind, final RowData stateRow) {
        projectedRow.replaceRow(stateRow);
        outputRow.replace(projectedRow, emptyRow);
        outputRow.setRowKind(kind);
        collect(outputRow);
    }
}
