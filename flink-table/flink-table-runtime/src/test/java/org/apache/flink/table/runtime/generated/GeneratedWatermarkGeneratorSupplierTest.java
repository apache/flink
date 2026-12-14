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

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.api.TableRuntimeException;
import org.apache.flink.table.api.config.ExecutionConfigOptions.RowtimeNullHandling;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedWatermarkGeneratorSupplier.DefaultWatermarkGenerator;
import org.apache.flink.table.runtime.operators.wmassigners.WatermarkAssignerOperator;
import org.apache.flink.table.watermark.WatermarkEmitStrategy;
import org.apache.flink.util.clock.RelativeClock;
import org.apache.flink.util.clock.SystemClock;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link GeneratedWatermarkGeneratorSupplier}. */
class GeneratedWatermarkGeneratorSupplierTest {

    private static final WatermarkGenerator TEST_WATERMARK_GENERATOR =
            new WatermarkGenerator() {
                private static final long serialVersionUID = 1L;

                @Override
                public long extractTimestamp(RowData row) {
                    return row.isNullAt(0) ? Long.MIN_VALUE : row.getLong(0);
                }

                @Override
                public Long currentWatermark(RowData row) {
                    return row.isNullAt(0) ? null : row.getLong(0) - 1L;
                }
            };

    @Test
    void testNullRowtimeWithFailStrategy() {
        DefaultWatermarkGenerator generator =
                new DefaultWatermarkGenerator(
                        TEST_WATERMARK_GENERATOR,
                        WatermarkEmitStrategy.ON_EVENT,
                        RowtimeNullHandling.FAIL,
                        true,
                        null);
        List<Watermark> emitted = new ArrayList<>();
        WatermarkOutput output = createWatermarkOutput(emitted);

        generator.onEvent(GenericRowData.of(10L), Long.MIN_VALUE, output);
        assertThat(emitted).containsExactly(new Watermark(9L));

        assertThatThrownBy(
                        () ->
                                generator.onEvent(
                                        GenericRowData.of((Object) null), Long.MIN_VALUE, output))
                .isInstanceOf(TableRuntimeException.class)
                .hasMessageContaining("RowTime field should not be null")
                .hasMessageContaining("table.exec.source.rowtime-null-handling");
    }

    @Test
    void testNullRowtimeWithSkipWatermarkStrategyAndMetric() {
        Counter skippedCounter = new SimpleCounter();
        DefaultWatermarkGenerator generator =
                new DefaultWatermarkGenerator(
                        TEST_WATERMARK_GENERATOR,
                        WatermarkEmitStrategy.ON_EVENT,
                        RowtimeNullHandling.SKIP_WATERMARK,
                        true,
                        skippedCounter);
        List<Watermark> emitted = new ArrayList<>();
        WatermarkOutput output = createWatermarkOutput(emitted);

        generator.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);
        generator.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);
        assertThat(emitted).isEmpty();
        assertThat(skippedCounter.getCount()).isEqualTo(2L);

        generator.onEvent(GenericRowData.of(100L), Long.MIN_VALUE, output);
        assertThat(emitted).containsExactly(new Watermark(99L));
        assertThat(skippedCounter.getCount()).isEqualTo(2L);
    }

    @Test
    void testLegacyGeneratorWithoutRowtimeExprDoesNotFail() {
        DefaultWatermarkGenerator generator =
                new DefaultWatermarkGenerator(
                        TEST_WATERMARK_GENERATOR,
                        WatermarkEmitStrategy.ON_EVENT,
                        RowtimeNullHandling.FAIL,
                        false,
                        null);
        List<Watermark> emitted = new ArrayList<>();
        WatermarkOutput output = createWatermarkOutput(emitted);

        generator.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);
        assertThat(emitted).isEmpty();

        generator.onEvent(GenericRowData.of(50L), Long.MIN_VALUE, output);
        assertThat(emitted).containsExactly(new Watermark(49L));
    }

    @Test
    void testSupplierSharesSkippedCounterAcrossSplits() {
        AtomicInteger counterRegistrations = new AtomicInteger();
        Counter sharedCounter = new SimpleCounter();
        MetricGroup metricGroup =
                new UnregisteredMetricsGroup() {
                    @Override
                    public Counter counter(String name) {
                        assertThat(name)
                                .isEqualTo(
                                        WatermarkAssignerOperator
                                                .METRIC_NULL_ROWTIME_RECORDS_SKIPPED);
                        counterRegistrations.incrementAndGet();
                        return sharedCounter;
                    }
                };
        WatermarkGeneratorSupplier.Context context =
                new WatermarkGeneratorSupplier.Context() {
                    @Override
                    public MetricGroup getMetricGroup() {
                        return metricGroup;
                    }

                    @Override
                    public RelativeClock getInputActivityClock() {
                        return SystemClock.getInstance();
                    }
                };

        String code =
                "public final class TestSupplierWatermarkGen extends "
                        + WatermarkGenerator.class.getCanonicalName()
                        + " {\n"
                        + "  public TestSupplierWatermarkGen(Object[] references) {}\n"
                        + "  @Override\n"
                        + "  public long extractTimestamp("
                        + RowData.class.getCanonicalName()
                        + " row) {\n"
                        + "    return row.isNullAt(0) ? Long.MIN_VALUE : row.getLong(0);\n"
                        + "  }\n"
                        + "  @Override\n"
                        + "  public Long currentWatermark("
                        + RowData.class.getCanonicalName()
                        + " row) {\n"
                        + "    return row.isNullAt(0) ? null : row.getLong(0) - 1L;\n"
                        + "  }\n"
                        + "}";
        GeneratedWatermarkGenerator generated =
                new GeneratedWatermarkGenerator("TestSupplierWatermarkGen", code, new Object[0]);

        GeneratedWatermarkGeneratorSupplier supplier =
                new GeneratedWatermarkGeneratorSupplier(
                        generated, null, RowtimeNullHandling.SKIP_WATERMARK, true);

        // Simulate FLIP-27 SourceOperator creating a main generator and per-split generators.
        org.apache.flink.api.common.eventtime.WatermarkGenerator<RowData> mainGen =
                supplier.createWatermarkGenerator(context);
        org.apache.flink.api.common.eventtime.WatermarkGenerator<RowData> split1Gen =
                supplier.createWatermarkGenerator(context);
        org.apache.flink.api.common.eventtime.WatermarkGenerator<RowData> split2Gen =
                supplier.createWatermarkGenerator(context);

        assertThat(counterRegistrations.get()).isEqualTo(1);

        WatermarkOutput output = createWatermarkOutput(new ArrayList<>());
        mainGen.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);
        split1Gen.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);
        split2Gen.onEvent(GenericRowData.of((Object) null), Long.MIN_VALUE, output);

        assertThat(sharedCounter.getCount()).isEqualTo(3L);
    }

    @Test
    void testNullRowtimeWithDropStrategyThrowsIllegalState() {
        DefaultWatermarkGenerator generator =
                new DefaultWatermarkGenerator(
                        TEST_WATERMARK_GENERATOR,
                        WatermarkEmitStrategy.ON_EVENT,
                        RowtimeNullHandling.DROP,
                        true,
                        null);
        WatermarkOutput output = createWatermarkOutput(new ArrayList<>());

        assertThatThrownBy(
                        () ->
                                generator.onEvent(
                                        GenericRowData.of((Object) null), Long.MIN_VALUE, output))
                .isInstanceOf(TableRuntimeException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    private static WatermarkOutput createWatermarkOutput(List<Watermark> emitted) {
        return new WatermarkOutput() {
            @Override
            public void emitWatermark(Watermark watermark) {
                emitted.add(watermark);
            }

            @Override
            public void markIdle() {}

            @Override
            public void markActive() {}
        };
    }
}
