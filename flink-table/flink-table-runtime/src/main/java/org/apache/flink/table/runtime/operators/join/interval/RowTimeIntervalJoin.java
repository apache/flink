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

package org.apache.flink.table.runtime.operators.join.interval;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.ListTypeInfo;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/** The function to execute row(event) time interval stream inner-join. */
public final class RowTimeIntervalJoin extends TimeIntervalJoin implements RestorableCleanupTimer {

    private static final long serialVersionUID = -2923709329817468698L;

    private final int leftTimeIdx;
    private final int rightTimeIdx;

    public RowTimeIntervalJoin(
            FlinkJoinType joinType,
            long leftLowerBound,
            long leftUpperBound,
            long allowedLateness,
            long minCleanUpInterval,
            InternalTypeInfo<RowData> leftType,
            InternalTypeInfo<RowData> rightType,
            IntervalJoinFunction joinFunc,
            int leftTimeIdx,
            int rightTimeIdx,
            long earlyFireDelay,
            boolean earlyFireCrossDomain) {
        super(
                joinType,
                leftLowerBound,
                leftUpperBound,
                allowedLateness,
                minCleanUpInterval,
                leftType,
                rightType,
                joinFunc,
                earlyFireDelay,
                earlyFireCrossDomain);
        this.leftTimeIdx = leftTimeIdx;
        this.rightTimeIdx = rightTimeIdx;
    }

    /**
     * Get the maximum interval between receiving a row and emitting it (as part of a joined
     * result). This is the time interval by which watermarks need to be held back.
     *
     * @return the maximum delay for the outputs
     */
    public long getMaxOutputDelay() {
        return Math.max(leftRelativeSize, rightRelativeSize)
                + allowedLateness
                // Cleanup fires one time unit after the inclusive upper bound and can also be
                // postponed by minCleanUpInterval. Hold back the output watermark by the same
                // amount. The one-unit term matches the existing cleanup timer semantics, so
                // restored timers keep their original firing time.
                + (joinType.isOuter() ? minCleanUpInterval + 1 : 0);
    }

    @Override
    void updateOperatorTime(Context ctx) {
        leftOperatorTime =
                ctx.timerService().currentWatermark() > 0
                        ? ctx.timerService().currentWatermark()
                        : 0L;
        // We may set different operator times in the future.
        rightOperatorTime = leftOperatorTime;
    }

    @Override
    long getTimeForLeftStream(Context ctx, RowData row) {
        return row.getLong(leftTimeIdx);
    }

    @Override
    long getTimeForRightStream(Context ctx, RowData row) {
        return row.getLong(rightTimeIdx);
    }

    @Override
    public <K> void repairRestoredCleanupTimers(
            KeyedStateBackend<K> backend, InternalTimerService<VoidNamespace> timers)
            throws Exception {
        for (boolean leftCache : new boolean[] {true, false}) {
            List<RestoredTimerRepair<K>> repairs = new ArrayList<>();
            String cacheStateName = leftCache ? "IntervalJoinLeftCache" : "IntervalJoinRightCache";
            // The opposite input advances the cleanup time of this cache.
            String timerStateName =
                    leftCache ? "IntervalJoinRightTimerState" : "IntervalJoinLeftTimerState";
            MapStateDescriptor<Long, List<Tuple2<RowData, Boolean>>> cacheDescriptor =
                    new MapStateDescriptor<>(
                            cacheStateName,
                            BasicTypeInfo.LONG_TYPE_INFO,
                            new ListTypeInfo<>(
                                    new TupleTypeInfo<>(
                                            leftCache ? leftType : rightType,
                                            BasicTypeInfo.BOOLEAN_TYPE_INFO)));
            ValueStateDescriptor<Long> timerDescriptor =
                    new ValueStateDescriptor<>(timerStateName, Long.class);

            // Do not modify keyed state while the backend is iterating over it. A repair needs
            // both a cache and a timer, so cache keys are the only keys that must be buffered.
            // Scan each cache once in backend key order and never materialize all row times.
            for (K key : collectKeys(backend, cacheStateName)) {
                backend.setCurrentKey(key);
                ValueState<Long> timerState =
                        backend.getPartitionedState(
                                VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE,
                                timerDescriptor);
                Long original = timerState.value();
                if (original == null) {
                    continue;
                }

                MapState<Long, List<Tuple2<RowData, Boolean>>> cache =
                        backend.getPartitionedState(
                                VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE,
                                cacheDescriptor);
                long relativeSize = leftCache ? leftRelativeSize : rightRelativeSize;
                long expirationTime = original - relativeSize - allowedLateness - 1;
                long latestExpiringRowTime = expirationTime - minCleanUpInterval;
                Long earliestExpiringRowTime = null;
                for (Long rowTime : cache.keys()) {
                    if (rowTime <= latestExpiringRowTime
                            && (earliestExpiringRowTime == null
                                    || rowTime < earliestExpiringRowTime)) {
                        earliestExpiringRowTime = rowTime;
                    }
                }
                if (earliestExpiringRowTime == null) {
                    continue;
                }

                long repaired =
                        earliestExpiringRowTime
                                + relativeSize
                                + minCleanUpInterval
                                + allowedLateness
                                + 1;
                if (repaired < original) {
                    repairs.add(new RestoredTimerRepair<>(key, original, repaired));
                }
            }

            // Keep RocksDB cache reads separate from timer-state and timer-service writes.
            for (RestoredTimerRepair<K> repair : repairs) {
                backend.setCurrentKey(repair.key);
                ValueState<Long> timerState =
                        backend.getPartitionedState(
                                VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE,
                                timerDescriptor);
                Long registered = timerState.value();
                if (registered == null || registered != repair.original) {
                    continue;
                }
                timerState.update(repair.repaired);
                timers.deleteEventTimeTimer(VoidNamespace.INSTANCE, repair.original);
                timers.registerEventTimeTimer(VoidNamespace.INSTANCE, repair.repaired);
            }
        }
    }

    private static <K> List<K> collectKeys(KeyedStateBackend<K> backend, String stateName) {
        List<K> keys = new ArrayList<>();
        try (Stream<K> stream = backend.getKeys(stateName, VoidNamespace.INSTANCE)) {
            stream.forEach(keys::add);
        }
        return keys;
    }

    private static class RestoredTimerRepair<K> {
        private final K key;
        private final long original;
        private final long repaired;

        private RestoredTimerRepair(K key, long original, long repaired) {
            this.key = key;
            this.original = original;
            this.repaired = repaired;
        }
    }

    @Override
    void registerTimer(Context ctx, long cleanupTime) {
        // Maybe we can register timers for different streams in the future.
        ctx.timerService().registerEventTimeTimer(cleanupTime);
    }

    @Override
    void deleteTimer(Context ctx, long cleanupTime) {
        ctx.timerService().deleteEventTimeTimer(cleanupTime);
    }
}
