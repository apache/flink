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
 * have several live rows. The {@code liveRows} state counts each live row and stamps it with its
 * arrival position. The {@code current} state holds the current row, its arrival position, and the
 * arrival position of the key's last record. When the current row is retracted, the next one is
 * found among the live rows. With {@code sequence_by}, its values order the rows, so neither state
 * holds arrival positions.
 */
@Internal
public class DeduplicateRetractFunction extends DeduplicateFunctionBase {

    private static final long serialVersionUID = 1L;

    private static final String LIVE_ROWS_STATE = "liveRows";

    private static final String CURRENT_STATE = "current";

    private static final int COUNT = 0;

    private static final int ROW = 0;

    private static final int ARRIVAL_POSITION = 1;

    private static final int LAST_ARRIVAL_POSITION = 2;

    private final Keep keepMode;

    private final @Nullable SequenceComparator sequenceComparator;

    private final boolean hasSequenceBy;

    private final int inputArity;

    DeduplicateRetractFunction(final SpecializedContext context) {
        super(context, retractState(context));
        this.keepMode = DeduplicateDefinition.keep(context.getCallContext());
        this.sequenceComparator = DeduplicateUtils.sequenceComparator(context);
        this.hasSequenceBy = sequenceComparator != null;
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
            final MapView<RowData, RowData> liveRows,
            final ValueView<RowData> current,
            final RowData input,
            @Nullable final StringData keep,
            @Nullable final ColumnList sequenceBy,
            @Nullable final Long stateTtl)
            throws Exception {
        final RowKind kind = input.getRowKind();
        final BinaryRowData row = toBinaryRow(input);
        row.setRowKind(RowKind.INSERT);
        final RowData currentEntry = current.getValue();
        if (kind != RowKind.INSERT && kind != RowKind.UPDATE_AFTER) {
            retract(liveRows, current, row, currentEntry);
        } else if (hasSequenceBy) {
            addBySequence(liveRows, current, row, currentEntry);
        } else {
            addByArrival(liveRows, current, row, currentEntry);
        }
    }

    /** The incoming row is the newest, so a tie of the sequence values is decided by keep. */
    private void addBySequence(
            final MapView<RowData, RowData> liveRows,
            final ValueView<RowData> current,
            final BinaryRowData row,
            @Nullable final RowData currentEntry)
            throws Exception {
        final RowData liveRowEntry = liveRows.get(row);
        final long count = liveRowEntry == null ? 1L : liveRowEntry.getLong(COUNT) + 1;
        final BinaryRowData stateRow = copyForState(row);
        liveRows.put(stateRow, GenericRowData.of(count));

        if (currentEntry == null) {
            // No live row outlives the current row, so this is the only live row.
            current.setValue(GenericRowData.of(stateRow));
            emitStateRow(RowKind.INSERT, stateRow);
            return;
        }
        final RowData currentRow = currentEntry.getRow(ROW, inputArity);
        if (!row.equals(currentRow)
                && DeduplicateUtils.replaces(
                        keepMode, sequenceComparator.compare(row, currentRow))) {
            current.setValue(GenericRowData.of(stateRow));
            if (isUpdateBeforeEmitted) {
                emitStateRow(RowKind.UPDATE_BEFORE, currentRow);
            }
            emitStateRow(RowKind.UPDATE_AFTER, stateRow);
        } else if (isTtlEnabled) {
            current.setValue(currentEntry);
        }
    }

    private void addByArrival(
            final MapView<RowData, RowData> liveRows,
            final ValueView<RowData> current,
            final BinaryRowData row,
            @Nullable final RowData currentEntry)
            throws Exception {
        final long arrivalPosition =
                currentEntry == null ? 0L : currentEntry.getLong(LAST_ARRIVAL_POSITION) + 1;
        final RowData liveRowEntry = liveRows.get(row);
        final long count = liveRowEntry == null ? 1L : liveRowEntry.getLong(COUNT) + 1;
        final long rowArrivalPosition =
                liveRowEntry == null || keepMode == Keep.LAST
                        ? arrivalPosition
                        : liveRowEntry.getLong(ARRIVAL_POSITION);
        final BinaryRowData stateRow = copyForState(row);
        liveRows.put(stateRow, GenericRowData.of(count, rowArrivalPosition));

        if (currentEntry == null) {
            // No live row outlives the current row, so this is the only live row.
            current.setValue(GenericRowData.of(stateRow, rowArrivalPosition, arrivalPosition));
            emitStateRow(RowKind.INSERT, stateRow);
            return;
        }
        final RowData currentRow = currentEntry.getRow(ROW, inputArity);
        final long currentArrivalPosition = currentEntry.getLong(ARRIVAL_POSITION);
        final boolean isCurrent = row.equals(currentRow);
        if (!isCurrent && wins(row, rowArrivalPosition, currentRow, currentArrivalPosition)) {
            current.setValue(GenericRowData.of(stateRow, rowArrivalPosition, arrivalPosition));
            if (isUpdateBeforeEmitted) {
                emitStateRow(RowKind.UPDATE_BEFORE, currentRow);
            }
            emitStateRow(RowKind.UPDATE_AFTER, stateRow);
        } else {
            current.setValue(
                    GenericRowData.of(
                            currentRow,
                            isCurrent ? rowArrivalPosition : currentArrivalPosition,
                            arrivalPosition));
        }
    }

    private void retract(
            final MapView<RowData, RowData> liveRows,
            final ValueView<RowData> current,
            final BinaryRowData row,
            @Nullable final RowData currentEntry)
            throws Exception {
        final boolean isCurrent =
                currentEntry != null && row.equals(currentEntry.getRow(ROW, inputArity));
        final RowData liveRowEntry = liveRows.get(row);
        final long count = liveRowEntry == null ? 0L : liveRowEntry.getLong(COUNT);
        if (count > 1) {
            liveRows.put(
                    copyForState(row),
                    hasSequenceBy
                            ? GenericRowData.of(count - 1)
                            : GenericRowData.of(count - 1, liveRowEntry.getLong(ARRIVAL_POSITION)));
        } else if (count == 1) {
            liveRows.remove(row);
        }
        // The live row of the current row can expire before the current row itself.
        if (isCurrent && count <= 1) {
            selectCurrent(liveRows, current, currentEntry);
        } else if (isTtlEnabled && currentEntry != null) {
            current.setValue(currentEntry);
        }
    }

    /**
     * Makes the best live row the current row, in place of the retracted one. With {@code
     * sequence_by}, any of the tied best rows is taken.
     */
    private void selectCurrent(
            final MapView<RowData, RowData> liveRows,
            final ValueView<RowData> current,
            final RowData currentEntry)
            throws Exception {
        RowData next = null;
        long nextArrivalPosition = 0L;
        for (final Map.Entry<RowData, RowData> candidate : liveRows.entries()) {
            final long candidateArrivalPosition =
                    hasSequenceBy ? 0L : candidate.getValue().getLong(ARRIVAL_POSITION);
            if (next == null
                    || wins(
                            candidate.getKey(),
                            candidateArrivalPosition,
                            next,
                            nextArrivalPosition)) {
                next = candidate.getKey();
                nextArrivalPosition = candidateArrivalPosition;
            }
        }
        final RowData previous = currentEntry.getRow(ROW, inputArity);
        if (next == null) {
            current.clear();
            emitStateRow(RowKind.DELETE, previous);
            return;
        }
        final BinaryRowData nextRow = ((BinaryRowData) next).copy();
        current.setValue(
                hasSequenceBy
                        ? GenericRowData.of(nextRow)
                        : GenericRowData.of(
                                nextRow,
                                nextArrivalPosition,
                                currentEntry.getLong(LAST_ARRIVAL_POSITION)));
        if (isUpdateBeforeEmitted) {
            emitStateRow(RowKind.UPDATE_BEFORE, previous);
        }
        emitStateRow(RowKind.UPDATE_AFTER, nextRow);
    }

    /**
     * Returns whether row {@code a} is kept over row {@code b}, by their {@code sequence_by} values
     * or else by their arrival positions.
     */
    private boolean wins(
            final RowData a,
            final long arrivalPositionA,
            final RowData b,
            final long arrivalPositionB) {
        final int order =
                hasSequenceBy
                        ? sequenceComparator.compare(a, b)
                        : Long.compare(arrivalPositionA, arrivalPositionB);
        return keepMode == Keep.LAST ? order > 0 : order < 0;
    }

    private static LinkedHashMap<String, StateTypeStrategy> retractState(
            final SpecializedContext context) {
        final DataType rowType = inputRowType(context);
        final Duration ttl =
                CallContextUtils.getStateTtl(context.getCallContext(), ARG_STATE_TTL).orElse(null);
        final boolean hasSequenceBy =
                DeduplicateDefinition.sequenceByOutputIndices(context.getCallContext()).length > 0;
        final DataType liveRowType =
                hasSequenceBy
                        ? DataTypes.ROW(DataTypes.FIELD("count", DataTypes.BIGINT().notNull()))
                        : DataTypes.ROW(
                                DataTypes.FIELD("count", DataTypes.BIGINT().notNull()),
                                DataTypes.FIELD("arrival_position", DataTypes.BIGINT().notNull()));
        final DataType currentType =
                hasSequenceBy
                        ? DataTypes.ROW(DataTypes.FIELD("row", rowType.notNull()))
                        : DataTypes.ROW(
                                DataTypes.FIELD("row", rowType.notNull()),
                                DataTypes.FIELD("arrival_position", DataTypes.BIGINT().notNull()),
                                DataTypes.FIELD(
                                        "last_arrival_position", DataTypes.BIGINT().notNull()));
        return internalState(
                stateEntry(LIVE_ROWS_STATE, MapView.newMapViewDataType(rowType, liveRowType), ttl),
                stateEntry(CURRENT_STATE, ValueView.newValueViewDataType(currentType), ttl));
    }

    private static Map.Entry<String, StateTypeStrategy> stateEntry(
            final String name, final DataType type, @Nullable final Duration ttl) {
        return Map.entry(name, StateTypeStrategy.of(callContext -> Optional.of(type), ttl));
    }
}
