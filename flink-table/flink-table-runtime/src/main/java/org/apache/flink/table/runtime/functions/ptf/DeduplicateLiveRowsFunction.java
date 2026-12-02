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
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.api.dataview.ValueView;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.functions.definitions.DeduplicateDefinition;
import org.apache.flink.table.functions.definitions.DeduplicateDefinition.Keep;
import org.apache.flink.table.runtime.functions.ptf.DeduplicateUtils.SequenceComparator;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.StateTypeStrategy;
import org.apache.flink.table.types.inference.utils.CallContextUtils;
import org.apache.flink.types.ColumnList;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.table.functions.definitions.DeduplicateDefinition.ARG_STATE_TTL;

/**
 * {@link Deduplicate} on updating input whose PARTITION BY columns contain no upsert key: a key can
 * have several live rows. The {@code rows} state counts each live row and stamps it with its
 * arrival. The {@code currentRow} state holds the kept row, its arrival, and the arrival of the
 * key's last record. When the kept row is retracted, the next one is found among the live rows.
 */
@Internal
public class DeduplicateLiveRowsFunction extends DeduplicateFunctionBase {

    private static final long serialVersionUID = 1L;

    private static final String ROWS_STATE = "rows";

    private static final String CURRENT_ROW_STATE = "currentRow";

    private static final int COUNT = 0;

    private static final int ARRIVAL = 1;

    private static final int KEPT_ROW = 0;

    private static final int KEPT_ARRIVAL = 1;

    private static final int LAST_ARRIVAL = 2;

    private final Keep keepMode;

    private final @Nullable SequenceComparator sequenceComparator;

    private final int inputArity;

    DeduplicateLiveRowsFunction(final SpecializedContext context) {
        super(context, liveRowsState(context));
        this.keepMode = DeduplicateDefinition.keep(context.getCallContext());
        this.sequenceComparator = DeduplicateUtils.sequenceComparator(context);
        this.inputArity = DataType.getFieldCount(inputRowType(context));
    }

    @Override
    public void open(final FunctionContext context) throws Exception {
        super.open(context);
        if (sequenceComparator != null) {
            sequenceComparator.open(context);
        }
    }

    public void eval(
            final Context ctx,
            final MapView<RowData, RowData> rows,
            final ValueView<RowData> currentState,
            final RowData input,
            @Nullable final StringData keep,
            @Nullable final ColumnList sequenceBy,
            @Nullable final Long stateTtl)
            throws Exception {
        final RowKind kind = input.getRowKind();
        final BinaryRowData row = toBinaryRow(input);
        row.setRowKind(RowKind.INSERT);
        final RowData current = currentState.getValue();
        if (kind == RowKind.INSERT || kind == RowKind.UPDATE_AFTER) {
            add(rows, currentState, row, current);
        } else {
            retract(rows, currentState, row, current);
        }
    }

    private void add(
            final MapView<RowData, RowData> rows,
            final ValueView<RowData> currentState,
            final BinaryRowData row,
            @Nullable final RowData current)
            throws Exception {
        final long arrival = current == null ? 0L : current.getLong(LAST_ARRIVAL) + 1;
        final RowData entry = rows.get(row);
        final long count = entry == null ? 1L : entry.getLong(COUNT) + 1;
        final long rowArrival =
                entry == null || keepMode == Keep.LAST ? arrival : entry.getLong(ARRIVAL);
        final BinaryRowData stateRow = copyAsStateRow(row);
        rows.put(stateRow, GenericRowData.of(count, rowArrival));

        if (current == null) {
            // No remembered row outlives the kept row, so this is the only live row.
            currentState.setValue(GenericRowData.of(stateRow, rowArrival, arrival));
            emitStateRow(RowKind.INSERT, stateRow);
            return;
        }
        final RowData kept = current.getRow(KEPT_ROW, inputArity);
        final long keptArrival = current.getLong(KEPT_ARRIVAL);
        final boolean isKept = row.equals(kept);
        if (!isKept && wins(row, rowArrival, kept, keptArrival)) {
            currentState.setValue(GenericRowData.of(stateRow, rowArrival, arrival));
            if (isUpdateBeforeEmitted) {
                emitStateRow(RowKind.UPDATE_BEFORE, kept);
            }
            emitStateRow(RowKind.UPDATE_AFTER, stateRow);
        } else {
            currentState.setValue(
                    GenericRowData.of(kept, isKept ? rowArrival : keptArrival, arrival));
        }
    }

    private void retract(
            final MapView<RowData, RowData> rows,
            final ValueView<RowData> currentState,
            final BinaryRowData row,
            @Nullable final RowData current)
            throws Exception {
        final boolean isKept = current != null && row.equals(current.getRow(KEPT_ROW, inputArity));
        final RowData entry = rows.get(row);
        final long count = entry == null ? 0L : entry.getLong(COUNT);
        if (count > 1) {
            rows.put(copyAsStateRow(row), GenericRowData.of(count - 1, entry.getLong(ARRIVAL)));
        } else if (count == 1) {
            rows.remove(row);
        }
        // The entry of the kept row can expire before the kept row itself.
        if (isKept && count <= 1) {
            selectCurrent(rows, currentState, current);
        } else if (isTtlEnabled && current != null) {
            currentState.setValue(current);
        }
    }

    /** Makes the best remembered row the kept row, in place of the retracted one. */
    private void selectCurrent(
            final MapView<RowData, RowData> rows,
            final ValueView<RowData> currentState,
            final RowData current)
            throws Exception {
        RowData next = null;
        long nextArrival = 0L;
        for (final Map.Entry<RowData, RowData> candidate : rows.entries()) {
            final long candidateArrival = candidate.getValue().getLong(ARRIVAL);
            if (next == null || wins(candidate.getKey(), candidateArrival, next, nextArrival)) {
                next = candidate.getKey();
                nextArrival = candidateArrival;
            }
        }
        final RowData previous = current.getRow(KEPT_ROW, inputArity);
        if (next == null) {
            currentState.clear();
            emitStateRow(RowKind.DELETE, previous);
            return;
        }
        final BinaryRowData nextRow = ((BinaryRowData) next).copy();
        currentState.setValue(
                GenericRowData.of(nextRow, nextArrival, current.getLong(LAST_ARRIVAL)));
        if (isUpdateBeforeEmitted) {
            emitStateRow(RowKind.UPDATE_BEFORE, previous);
        }
        emitStateRow(RowKind.UPDATE_AFTER, nextRow);
    }

    /** Returns whether row {@code a} is kept over row {@code b}, with arrival breaking ties. */
    private boolean wins(
            final RowData a, final long arrivalA, final RowData b, final long arrivalB) {
        int order = sequenceComparator == null ? 0 : sequenceComparator.compare(a, b);
        if (order == 0) {
            order = Long.compare(arrivalA, arrivalB);
        }
        return keepMode == Keep.LAST ? order > 0 : order < 0;
    }

    private static LinkedHashMap<String, StateTypeStrategy> liveRowsState(
            final SpecializedContext context) {
        final DataType rowType = inputRowType(context);
        final Duration ttl =
                CallContextUtils.getStateTtl(context.getCallContext(), ARG_STATE_TTL).orElse(null);
        final DataType entryType =
                DataTypes.ROW(
                        DataTypes.FIELD("count", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("arrival", DataTypes.BIGINT().notNull()));
        final DataType currentType =
                DataTypes.ROW(
                        DataTypes.FIELD("kept_row", rowType.notNull()),
                        DataTypes.FIELD("kept_arrival", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("last_arrival", DataTypes.BIGINT().notNull()));
        return internalState(
                stateEntry(ROWS_STATE, MapView.newMapViewDataType(rowType, entryType), ttl),
                stateEntry(CURRENT_ROW_STATE, ValueView.newValueViewDataType(currentType), ttl));
    }

    private static Map.Entry<String, StateTypeStrategy> stateEntry(
            final String name, final DataType type, @Nullable final Duration ttl) {
        return Map.entry(name, StateTypeStrategy.of(callContext -> Optional.of(type), ttl));
    }
}
