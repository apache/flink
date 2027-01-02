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

package org.apache.flink.table.runtime.generated;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.ExecutionConfigOptions.RowtimeNullHandling;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.wmassigners.WatermarkAssignerOperator;
import org.apache.flink.table.watermark.WatermarkEmitStrategy;
import org.apache.flink.table.watermark.WatermarkParams;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Wrapper of the {@link GeneratedWatermarkGenerator} that is used to create {@link
 * org.apache.flink.api.common.eventtime.WatermarkGenerator}. The {@link
 * GeneratedWatermarkGeneratorSupplier} uses the {@link Context} to init the generated watermark
 * generator.
 */
@Internal
public class GeneratedWatermarkGeneratorSupplier implements WatermarkGeneratorSupplier<RowData> {
    private static final long serialVersionUID = 1L;

    private final GeneratedWatermarkGenerator generatedWatermarkGenerator;
    private final WatermarkParams watermarkParams;
    private final RowtimeNullHandling rowtimeNullHandling;
    private final boolean checkNullRowtime;
    @Nullable private transient Counter nullRowtimeRecordsSkippedCounter;

    public GeneratedWatermarkGeneratorSupplier(
            GeneratedWatermarkGenerator generatedWatermarkGenerator,
            @Nullable WatermarkParams watermarkParams) {
        this(generatedWatermarkGenerator, watermarkParams, RowtimeNullHandling.FAIL, false);
    }

    public GeneratedWatermarkGeneratorSupplier(
            GeneratedWatermarkGenerator generatedWatermarkGenerator,
            @Nullable WatermarkParams watermarkParams,
            RowtimeNullHandling rowtimeNullHandling,
            boolean checkNullRowtime) {
        this.generatedWatermarkGenerator = generatedWatermarkGenerator;
        this.watermarkParams = watermarkParams;
        this.rowtimeNullHandling = checkNotNull(rowtimeNullHandling);
        this.checkNullRowtime = checkNullRowtime;
    }

    @Override
    public org.apache.flink.api.common.eventtime.WatermarkGenerator<RowData>
            createWatermarkGenerator(Context context) {

        List<Object> references =
                new ArrayList<>(Arrays.asList(generatedWatermarkGenerator.getReferences()));
        references.add(context);

        WatermarkGenerator innerWatermarkGenerator =
                new GeneratedWatermarkGenerator(
                                generatedWatermarkGenerator.getClassName(),
                                generatedWatermarkGenerator.getCode(),
                                references.toArray())
                        .newInstance(Thread.currentThread().getContextClassLoader());

        try {
            innerWatermarkGenerator.open(DefaultOpenContext.INSTANCE);
        } catch (Exception e) {
            throw new RuntimeException("Fail to instantiate generated watermark generator.", e);
        }

        WatermarkEmitStrategy watermarkEmitStrategy =
                watermarkParams == null
                        ? WatermarkEmitStrategy.ON_PERIODIC
                        : watermarkParams.getEmitStrategy();
        // Cache the counter on the supplier because FLIP-27 SourceOperator invokes
        // createWatermarkGenerator() once for the main output and once per split with the same
        // operator MetricGroup; re-registering would cause metric name collisions.
        if (nullRowtimeRecordsSkippedCounter == null
                && context != null
                && context.getMetricGroup() != null) {
            nullRowtimeRecordsSkippedCounter =
                    context.getMetricGroup()
                            .counter(WatermarkAssignerOperator.METRIC_NULL_ROWTIME_RECORDS_SKIPPED);
        }
        return new GeneratedWatermarkGeneratorSupplier.DefaultWatermarkGenerator(
                innerWatermarkGenerator,
                watermarkEmitStrategy,
                rowtimeNullHandling,
                checkNullRowtime,
                nullRowtimeRecordsSkippedCounter);
    }

    /** Wrapper of the code-generated {@link WatermarkGenerator}. */
    public static class DefaultWatermarkGenerator
            implements org.apache.flink.api.common.eventtime.WatermarkGenerator<RowData>,
                    Serializable {
        private static final long serialVersionUID = 1L;

        private final WatermarkGenerator innerWatermarkGenerator;
        private final org.apache.flink.table.watermark.WatermarkEmitStrategy watermarkEmitStrategy;
        private final RowtimeNullHandling rowtimeNullHandling;
        private final boolean checkNullRowtime;
        @Nullable private final transient Counter nullRowtimeRecordsSkippedCounter;
        private Long currentWatermark = Long.MIN_VALUE;

        public DefaultWatermarkGenerator(
                WatermarkGenerator watermarkGenerator,
                org.apache.flink.table.watermark.WatermarkEmitStrategy watermarkEmitStrategy) {
            this(watermarkGenerator, watermarkEmitStrategy, RowtimeNullHandling.FAIL, false, null);
        }

        public DefaultWatermarkGenerator(
                WatermarkGenerator watermarkGenerator,
                org.apache.flink.table.watermark.WatermarkEmitStrategy watermarkEmitStrategy,
                RowtimeNullHandling rowtimeNullHandling,
                boolean checkNullRowtime,
                @Nullable Counter nullRowtimeRecordsSkippedCounter) {
            this.innerWatermarkGenerator = watermarkGenerator;
            this.watermarkEmitStrategy = watermarkEmitStrategy;
            this.rowtimeNullHandling = checkNotNull(rowtimeNullHandling);
            this.checkNullRowtime = checkNullRowtime;
            this.nullRowtimeRecordsSkippedCounter = nullRowtimeRecordsSkippedCounter;
        }

        public long extractTimestamp(RowData event) {
            try {
                return innerWatermarkGenerator.extractTimestamp(event);
            } catch (Exception e) {
                throw new TableRuntimeException(
                        String.format(
                                "Unable to generate an event-time timestamp for row: %s.", event),
                        e);
            }
        }

        @Override
        public void onEvent(RowData event, long eventTimestamp, WatermarkOutput output) {
            try {
                if (checkNullRowtime
                        && innerWatermarkGenerator.extractTimestamp(event) == Long.MIN_VALUE) {
                    switch (rowtimeNullHandling) {
                        case FAIL:
                            throw new TableRuntimeException(
                                    "RowTime field should not be null. "
                                            + "Please convert it to a non-null long value, or set '"
                                            + ExecutionConfigOptions
                                                    .TABLE_EXEC_SOURCE_ROWTIME_NULL_HANDLING
                                                    .key()
                                            + "' to DROP or SKIP_WATERMARK to handle null rowtime fields. "
                                            + "Row data: "
                                            + event);
                        case SKIP_WATERMARK:
                            if (nullRowtimeRecordsSkippedCounter != null) {
                                nullRowtimeRecordsSkippedCounter.inc();
                            }
                            return;
                        case DROP:
                            throw new IllegalStateException(
                                    "Watermark push-down should not be used with DROP strategy.");
                        default:
                            throw new IllegalStateException(
                                    "Unknown RowtimeNullHandling: " + rowtimeNullHandling);
                    }
                }
                Long watermark = innerWatermarkGenerator.currentWatermark(event);
                if (watermark != null && watermark > currentWatermark) {
                    currentWatermark = watermark;
                    if (watermarkEmitStrategy.isOnEvent()) {
                        output.emitWatermark(new Watermark(currentWatermark));
                    }
                }
            } catch (TableRuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new TableRuntimeException(
                        String.format("Unable to generate a watermark for row: %s.", event), e);
            }
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {
            if (watermarkEmitStrategy.isOnPeriodic()) {
                output.emitWatermark(new Watermark(currentWatermark));
            }
        }
    }
}
