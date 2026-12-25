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

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.flink.table.types.utils.DataTypeUtils.toInternalDataType;

/** Built-in MODE with retraction aggregate function. */
@Internal
public class ModeAggFunction<T> extends BuiltInAggregateFunction<T, ModeAggFunction.ModeAcc<T>> {

    private final transient DataType valueDataType;

    public ModeAggFunction(LogicalType valueType) {
        this.valueDataType = toInternalDataType(valueType);
    }

    @Override
    public List<DataType> getArgumentDataTypes() {
        return List.of(valueDataType);
    }

    @Override
    public DataType getOutputDataType() {
        return valueDataType;
    }

    @Override
    public @Nullable T getValue(ModeAcc<T> accumulator) {
        return accumulator.curMode;
    }

    @Override
    public ModeAcc<T> createAccumulator() {
        final ModeAcc<T> acc = new ModeAcc<>();
        acc.buffer = new MapView<>();
        return acc;
    }

    @Override
    public DataType getAccumulatorDataType() {
        return DataTypes.STRUCTURED(
                ModeAcc.class,
                DataTypes.FIELD("curCnt", DataTypes.BIGINT()),
                DataTypes.FIELD("curMode", valueDataType.nullable()),
                DataTypes.FIELD(
                        "buffer",
                        MapView.newMapViewDataType(valueDataType.notNull(), DataTypes.BIGINT())));
    }

    /** Accumulator for MODE. */
    public static class ModeAcc<T> {
        public long curCnt;
        public @Nullable T curMode;
        public MapView<T, Long> buffer;

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            ModeAcc<?> that = (ModeAcc<?>) o;
            return curCnt == that.curCnt
                    && Objects.equals(curMode, that.curMode)
                    && Objects.equals(buffer, that.buffer);
        }

        @Override
        public int hashCode() {
            return Objects.hash(curCnt, curMode, buffer);
        }
    }

    public void accumulate(ModeAcc<T> acc, @Nullable T value) throws Exception {
        if (value != null) {
            add(acc, value, 1);
        }
    }

    public void retract(ModeAcc<T> acc, @Nullable T value) throws Exception {
        if (value != null) {
            add(acc, value, -1);
        }
    }

    public void resetAccumulator(ModeAcc<T> acc) {
        acc.buffer.clear();
        acc.curCnt = 0;
        acc.curMode = null;
    }

    public void merge(ModeAcc<T> acc, Iterable<ModeAcc<T>> its) throws Exception {
        for (ModeAcc<T> otherAcc : its) {
            for (Map.Entry<T, Long> entry : otherAcc.buffer.entries()) {
                add(acc, entry.getKey(), entry.getValue());
            }
        }
    }

    private void add(ModeAcc<T> acc, T value, long delta) throws Exception {
        final Long cnt = acc.buffer.get(value);
        final long newCnt = (cnt == null ? 0L : cnt) + delta;
        if (newCnt == 0) {
            acc.buffer.remove(value);
        } else {
            acc.buffer.put(value, newCnt);
        }
        if (value.equals(acc.curMode)) {
            if (newCnt < acc.curCnt) {
                rescan(acc);
            } else {
                acc.curCnt = newCnt;
            }
        } else if (newCnt > acc.curCnt) {
            acc.curMode = value;
            acc.curCnt = newCnt;
        }
    }

    private void rescan(ModeAcc<T> acc) throws Exception {
        acc.curMode = null;
        acc.curCnt = 0;
        for (Map.Entry<T, Long> entry : acc.buffer.entries()) {
            if (entry.getValue() > acc.curCnt) {
                acc.curMode = entry.getKey();
                acc.curCnt = entry.getValue();
            }
        }
    }
}
