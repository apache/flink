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
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.functions.definitions.DeduplicateDefinition;
import org.apache.flink.table.functions.definitions.DeduplicateDefinition.Keep;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.flink.table.runtime.functions.ptf.DeduplicateFunctionBase.copyForState;
import static org.apache.flink.table.runtime.functions.ptf.DeduplicateFunctionBase.inputRowType;

/**
 * A view to the {@code liveRows} state of {@link DeduplicateMaterializeFunction}, which holds the
 * rows of a key that are inserted and not yet retracted. Without {@code sequence_by}, each live row
 * also holds its arrival position.
 *
 * <p>If an upsert key of the input contains the PARTITION BY columns, an upsert key has at most one
 * live row, so the state maps that key to the row ({@link ByKey}). Otherwise, it maps each row to
 * the number of its live copies ({@link ByRow}).
 */
@Internal
abstract class DeduplicateLiveRowsStateView implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final int ARRIVAL_POSITION = 1;

    protected final boolean hasArrivalPosition;

    private DeduplicateLiveRowsStateView(final boolean hasArrivalPosition) {
        this.hasArrivalPosition = hasArrivalPosition;
    }

    static DeduplicateLiveRowsStateView of(final SpecializedContext context) {
        final boolean hasArrivalPosition =
                DeduplicateDefinition.sequenceByOutputIndices(context.getCallContext()).length == 0;
        final int[] upsertKey = DeduplicateUtils.upsertKeyContainingPartitionBy(context);
        if (upsertKey == null) {
            final boolean isKeepFirst =
                    DeduplicateDefinition.keep(context.getCallContext()) == Keep.FIRST;
            return new ByRow(hasArrivalPosition, isKeepFirst);
        }
        return new ByKey(hasArrivalPosition, upsertKey, inputRowType(context));
    }

    abstract DataType dataType(DataType rowType);

    void open() {}

    /**
     * Adds a row and returns its arrival position: the given one, or the one of an earlier copy
     * that is still live. The arrival position is ignored with {@code sequence_by}.
     */
    abstract long add(
            MapView<RowData, RowData> liveRows, BinaryRowData stateRow, long arrivalPosition)
            throws Exception;

    /**
     * Removes one copy of a retracted row. Returns whether no copy of the current row is left, so
     * that another live row must replace it.
     */
    abstract boolean retract(
            MapView<RowData, RowData> liveRows, BinaryRowData row, @Nullable RowData currentRow)
            throws Exception;

    abstract RowData row(Map.Entry<RowData, RowData> liveRow);

    long arrivalPosition(final Map.Entry<RowData, RowData> liveRow) {
        return hasArrivalPosition ? liveRow.getValue().getLong(ARRIVAL_POSITION) : 0L;
    }

    /** Maps each row to the number of its live copies. */
    private static final class ByRow extends DeduplicateLiveRowsStateView {

        private static final long serialVersionUID = 1L;

        private static final int COUNT = 0;

        private final boolean keepsEarliestArrival;

        private ByRow(final boolean hasArrivalPosition, final boolean isKeepFirst) {
            super(hasArrivalPosition);
            this.keepsEarliestArrival = hasArrivalPosition && isKeepFirst;
        }

        @Override
        DataType dataType(final DataType rowType) {
            final DataTypes.Field count = DataTypes.FIELD("count", DataTypes.BIGINT().notNull());
            final DataType liveRowType =
                    hasArrivalPosition
                            ? DataTypes.ROW(
                                    count,
                                    DataTypes.FIELD(
                                            "arrival_position", DataTypes.BIGINT().notNull()))
                            : DataTypes.ROW(count);
            return MapView.newMapViewDataType(rowType, liveRowType);
        }

        @Override
        long add(
                final MapView<RowData, RowData> liveRows,
                final BinaryRowData stateRow,
                final long arrivalPosition)
                throws Exception {
            final RowData copies = liveRows.get(stateRow);
            if (copies == null) {
                liveRows.put(stateRow, entry(1L, arrivalPosition));
                return arrivalPosition;
            }
            final long rowArrivalPosition =
                    keepsEarliestArrival ? copies.getLong(ARRIVAL_POSITION) : arrivalPosition;
            liveRows.put(stateRow, entry(copies.getLong(COUNT) + 1, rowArrivalPosition));
            return rowArrivalPosition;
        }

        @Override
        boolean retract(
                final MapView<RowData, RowData> liveRows,
                final BinaryRowData row,
                @Nullable final RowData currentRow)
                throws Exception {
            final RowData copies = liveRows.get(row);
            if (copies == null) {
                // The live row of the current row can expire before the current row itself.
                return row.equals(currentRow);
            }
            final long count = copies.getLong(COUNT);
            if (count == 1) {
                liveRows.remove(row);
                return row.equals(currentRow);
            }
            final long arrivalPosition = hasArrivalPosition ? copies.getLong(ARRIVAL_POSITION) : 0L;
            liveRows.put(copyForState(row), entry(count - 1, arrivalPosition));
            return false;
        }

        @Override
        RowData row(final Map.Entry<RowData, RowData> liveRow) {
            return liveRow.getKey();
        }

        private RowData entry(final long count, final long arrivalPosition) {
            return hasArrivalPosition
                    ? GenericRowData.of(count, arrivalPosition)
                    : GenericRowData.of(count);
        }
    }

    /** Maps an upsert key that contains the PARTITION BY columns to its live row. */
    private static final class ByKey extends DeduplicateLiveRowsStateView {

        private static final long serialVersionUID = 1L;

        private static final int ROW = 0;

        private final int[] upsertKey;

        private final LogicalType[] keyTypes;

        private final int inputArity;

        private transient ProjectedRowData keyProjection;

        private transient RowDataSerializer keySerializer;

        private ByKey(
                final boolean hasArrivalPosition, final int[] upsertKey, final DataType rowType) {
            super(hasArrivalPosition);
            this.upsertKey = upsertKey;
            this.keyTypes =
                    DataType.getFieldDataTypes(keyType(rowType)).stream()
                            .map(DataType::getLogicalType)
                            .toArray(LogicalType[]::new);
            this.inputArity = DataType.getFieldCount(rowType);
        }

        @Override
        DataType dataType(final DataType rowType) {
            final DataTypes.Field row = DataTypes.FIELD("row", rowType.notNull());
            final DataType liveRowType =
                    hasArrivalPosition
                            ? DataTypes.ROW(
                                    row,
                                    DataTypes.FIELD(
                                            "arrival_position", DataTypes.BIGINT().notNull()))
                            : DataTypes.ROW(row);
            return MapView.newMapViewDataType(keyType(rowType), liveRowType);
        }

        @Override
        void open() {
            keyProjection = ProjectedRowData.from(upsertKey);
            keySerializer = new RowDataSerializer(keyTypes);
        }

        @Override
        long add(
                final MapView<RowData, RowData> liveRows,
                final BinaryRowData stateRow,
                final long arrivalPosition)
                throws Exception {
            final RowData liveRow =
                    hasArrivalPosition
                            ? GenericRowData.of(stateRow, arrivalPosition)
                            : GenericRowData.of(stateRow);
            liveRows.put(copyForState(keyOf(stateRow)), liveRow);
            return arrivalPosition;
        }

        @Override
        boolean retract(
                final MapView<RowData, RowData> liveRows,
                final BinaryRowData row,
                @Nullable final RowData currentRow)
                throws Exception {
            final BinaryRowData key = keyOf(row).copy();
            liveRows.remove(key);
            return currentRow != null && key.equals(keyOf(currentRow));
        }

        @Override
        RowData row(final Map.Entry<RowData, RowData> liveRow) {
            return liveRow.getValue().getRow(ROW, inputArity);
        }

        /** Returns the upsert key of a row, valid until the next call. */
        private BinaryRowData keyOf(final RowData row) {
            return keySerializer.toBinaryRow(keyProjection.replaceRow(row));
        }

        private DataType keyType(final DataType rowType) {
            final List<DataTypes.Field> fields = DataType.getFields(rowType);
            return DataTypes.ROW(
                    Arrays.stream(upsertKey).mapToObj(fields::get).toArray(DataTypes.Field[]::new));
        }
    }
}
