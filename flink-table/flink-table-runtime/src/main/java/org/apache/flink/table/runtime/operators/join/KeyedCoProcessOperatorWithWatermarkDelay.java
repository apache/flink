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

import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.runtime.operators.join.interval.RestorableCleanupTimer;

/** A {@link KeyedCoProcessOperator} that supports holding back watermarks with a static delay. */
public class KeyedCoProcessOperatorWithWatermarkDelay<K, IN1, IN2, OUT>
        extends KeyedCoProcessOperator<K, IN1, IN2, OUT> {

    private static final long serialVersionUID = -7435774708099223442L;

    private transient boolean restored;
    private transient boolean restoredCleanupTimersChecked;

    public KeyedCoProcessOperatorWithWatermarkDelay(
            KeyedCoProcessFunction<K, IN1, IN2, OUT> flatMapper, long watermarkDelay) {
        super(flatMapper, adjustOutput(watermarkDelay));
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        restored = context.isRestored();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        if (!restoredCleanupTimersChecked) {
            restoredCleanupTimersChecked = true;
            // Only restored state can contain the later cleanup timers written by the legacy path.
            if (restored && userFunction instanceof RestorableCleanupTimer) {
                InternalTimerService<VoidNamespace> timers =
                        getInternalTimerService(
                                "user-timers", VoidNamespaceSerializer.INSTANCE, this);
                ((RestorableCleanupTimer) userFunction)
                        .repairRestoredCleanupTimers(getKeyedStateBackend(), timers);
            }
        }
        super.processWatermark(mark);
    }

    private static <OUT> OutputAdjustment<OUT> adjustOutput(long watermarkDelay) {
        return watermarkDelay == 0
                ? OutputAdjustment.noAdjustment()
                : OutputAdjustment.delayedWatermarkOutput(watermarkDelay);
    }
}
