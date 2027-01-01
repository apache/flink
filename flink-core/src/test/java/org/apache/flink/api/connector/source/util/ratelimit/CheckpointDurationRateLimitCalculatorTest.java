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

package org.apache.flink.api.connector.source.util.ratelimit;

import org.apache.flink.configuration.SourceOptions;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/** Unit tests for {@link CheckpointDurationRateLimitCalculator}. */
class CheckpointDurationRateLimitCalculatorTest {

    private static final double MAX_RECORDS_PER_SECOND = 1000.0;
    private static final double PEAK_TARGET = 300.0;
    private static final double THROTTLE_DOWN_FACTOR = 0.5;
    private static final double RAMP_UP_FACTOR = 1.1;
    private static final double MIN_DURATION_FRACTION = 0.1;
    private static final double TARGET_DURATION_FRACTION = 0.5;
    private static final double MAX_DURATION_FRACTION = 0.8;
    private static final long CHECKPOINT_INTERVAL_MS = 1000L;
    private static final long UNKNOWN_INTERVAL_MS = -1L;

    private final CheckpointDurationRateLimitCalculator calculator =
            new CheckpointDurationRateLimitCalculator();

    private static DynamicRateLimitParams params() {
        return params(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TREND_THROTTLE_RATIO.defaultValue());
    }

    private static DynamicRateLimitParams params(double trendThrottleRatio) {
        return DynamicRateLimitParams.builder()
                .enabled(true)
                .rollingWindowSize(10)
                .maxRecordsPerSecond(MAX_RECORDS_PER_SECOND)
                .throttleDownFactor(THROTTLE_DOWN_FACTOR)
                .rampUpFactor(RAMP_UP_FACTOR)
                .minDurationFraction(MIN_DURATION_FRACTION)
                .targetDurationFraction(TARGET_DURATION_FRACTION)
                .maxDurationFraction(MAX_DURATION_FRACTION)
                .trendThrottleRatio(trendThrottleRatio)
                .build();
    }

    private double compute(List<Long> durations, double throughput, long intervalMs) {
        return calculator.computeNewRate(
                durations, throughput, PEAK_TARGET, intervalMs, Double.NaN, params());
    }

    @Test
    void testDurationBelowMinKeepsPeakTargetRegardlessOfThroughput() {
        // min = 0.1 * 1000ms = 100ms; the latest duration is below it despite the rising trend.
        final List<Long> durations = Arrays.asList(10L, 10L, 50L, 50L);
        assertThat(compute(durations, 200.0, CHECKPOINT_INTERVAL_MS)).isEqualTo(PEAK_TARGET);
        assertThat(compute(durations, 5.0, CHECKPOINT_INTERVAL_MS)).isEqualTo(PEAK_TARGET);
        assertThat(compute(durations, 900.0, CHECKPOINT_INTERVAL_MS)).isEqualTo(PEAK_TARGET);
    }

    @Test
    void testEmptyWindowReturnsThroughputUnchanged() {
        assertThat(compute(Collections.emptyList(), 100.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(100.0);
        assertThat(compute(Collections.emptyList(), 100.0, UNKNOWN_INTERVAL_MS)).isEqualTo(100.0);
    }

    @Test
    void testSingleSampleBelowTargetRampsUp() {
        assertThat(compute(Collections.singletonList(200L), 100.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(100.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testAverageAboveTargetThrottlesDown() {
        // target = 0.5 * 1000ms = 500ms; max = 800ms is not exceeded.
        assertThat(compute(Arrays.asList(600L, 600L, 600L, 600L), 200.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testAverageBelowTargetRampsUp() {
        assertThat(compute(Arrays.asList(100L, 100L, 100L, 100L), 200.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testAverageIsUsedToSmoothOutASingleSlowCheckpointBelowMax() {
        // average = 400ms is below the target although the latest duration (700ms) is above it.
        assertThat(compute(Arrays.asList(300L, 300L, 300L, 700L), 200.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testLatestDurationAboveMaxThrottlesDownDespiteLowAverage() {
        // max = 800ms; the average (300ms) is below the target but the latest duration is not.
        assertThat(compute(Arrays.asList(100L, 100L, 100L, 900L), 200.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testSingleSampleAboveMaxThrottlesDown() {
        assertThat(compute(Collections.singletonList(900L), 200.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testRampUpIsCappedAtConfiguredMax() {
        // already at the ceiling
        assertThat(
                        compute(
                                Arrays.asList(100L, 100L),
                                MAX_RECORDS_PER_SECOND,
                                CHECKPOINT_INTERVAL_MS))
                .isEqualTo(MAX_RECORDS_PER_SECOND);
    }

    @Test
    void testThrottleDownIsCappedAtConfiguredMax() {
        // 4000 * 0.5 = 2000 is still above the max
        assertThat(compute(Arrays.asList(600L, 600L), 4000.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(MAX_RECORDS_PER_SECOND);
    }

    @Test
    void testUnchangedRateIsCappedAtConfiguredMax() {
        assertThat(compute(Collections.emptyList(), 4000.0, CHECKPOINT_INTERVAL_MS))
                .isEqualTo(MAX_RECORDS_PER_SECOND);
        assertThat(compute(Collections.singletonList(100L), 4000.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(MAX_RECORDS_PER_SECOND);
    }

    @Test
    void testResultNeverGoesBelowMinimumRate() {
        assertThat(compute(Arrays.asList(100L, 500L), 0.0, CHECKPOINT_INTERVAL_MS))
                .isCloseTo(1.0, within(1e-9));
    }

    @Test
    void testUnknownIntervalFallsBackToTrend() {
        // rising: older half avg = 100, recent half avg = 500
        assertThat(compute(Arrays.asList(100L, 100L, 500L, 500L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
        // flat
        assertThat(compute(Arrays.asList(900L, 900L, 900L, 900L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
        // improving: older half avg = 500, recent half avg = 100
        assertThat(compute(Arrays.asList(500L, 500L, 100L, 100L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testUnknownIntervalSmallIncreaseBelowRatioRampsUp() {
        // older half avg = 100, recent half avg = 140: +40%, below the 50% ratio
        assertThat(compute(Arrays.asList(100L, 100L, 140L, 140L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
        // older half avg = 100, recent half avg = 160: +60%, above the 50% ratio
        assertThat(compute(Arrays.asList(100L, 100L, 160L, 160L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testUnknownIntervalHonorsConfiguredTrendThrottleRatio() {
        // +40% increase: ramps up with the default ratio, throttles with a stricter 0.2 ratio
        List<Long> durations = Arrays.asList(100L, 100L, 140L, 140L);
        assertThat(
                        calculator.computeNewRate(
                                durations,
                                200.0,
                                PEAK_TARGET,
                                UNKNOWN_INTERVAL_MS,
                                Double.NaN,
                                params(0.2)))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
        assertThat(
                        calculator.computeNewRate(
                                durations,
                                200.0,
                                PEAK_TARGET,
                                UNKNOWN_INTERVAL_MS,
                                Double.NaN,
                                params(1.0)))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testUnknownIntervalSingleSampleReturnsThroughputUnchanged() {
        assertThat(compute(Collections.singletonList(100L), 100.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(100.0);
    }

    @Test
    void testUnknownIntervalZeroOlderHalfAverageIsTreatedAsThrottleDown() {
        // older half avg = 0 (checkpoints used to complete instantly), recent half avg = 100 ->
        // treated as an unbounded/infinite worsening trend.
        assertThat(compute(Arrays.asList(0L, 0L, 100L, 100L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testUnknownIntervalAllZeroDurationsIsTreatedAsFlatTrend() {
        assertThat(compute(Arrays.asList(0L, 0L, 0L, 0L), 200.0, UNKNOWN_INTERVAL_MS))
                .isEqualTo(200.0 * RAMP_UP_FACTOR);
    }

    private double computeWithLag(
            List<Long> durations, double throughput, long intervalMs, double lagMillis) {
        return calculator.computeNewRate(
                durations, throughput, PEAK_TARGET, intervalMs, lagMillis, params());
    }

    private static final double LAGGING = 600_000;
    private static final double LAGGING_RAMP_UP =
            1
                    + (RAMP_UP_FACTOR - 1)
                            * SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_RAMP_UP_MULTIPLIER
                                    .defaultValue();

    @Test
    void testLagCatchesUpFasterWhenCheckpointDurationIsHealthy() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(200L, 200L), 100.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isCloseTo(100.0 * LAGGING_RAMP_UP, within(1e-9));
    }

    @Test
    void testLagRampsUpWhenCheckpointDurationIsBelowMin() {
        // the observed throughput is at the peak, so the peak may ramp up a full step
        assertThat(computeWithLag(Arrays.asList(10L, 10L), 300.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isCloseTo(PEAK_TARGET * LAGGING_RAMP_UP, within(1e-9));
    }

    @Test
    void testLagRampUpBelowMinIsBoundedByObservedThroughput() {
        // 260 * 1.3 = 338 is below the 300 * 1.3 = 390 an unbounded ramp-up would give
        assertThat(computeWithLag(Arrays.asList(10L, 10L), 260.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isCloseTo(260.0 * LAGGING_RAMP_UP, within(1e-9));
    }

    @Test
    void testLagBelowMinKeepsPeakWhenSourceCannotUseTheRate() {
        assertThat(computeWithLag(Arrays.asList(10L, 10L), 5.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isEqualTo(PEAK_TARGET);
    }

    @Test
    void testRepeatedLaggingBelowMinDoesNotGrowWithoutBoundForAStuckSource() {
        double target = PEAK_TARGET;
        for (int i = 0; i < 50; i++) {
            // the peak follows the target, as the source coordinator tracks it
            target =
                    calculator.computeNewRate(
                            Arrays.asList(10L, 10L),
                            50.0,
                            target,
                            CHECKPOINT_INTERVAL_MS,
                            LAGGING,
                            params());
        }
        assertThat(target).isEqualTo(PEAK_TARGET);
    }

    @Test
    void testLagDoesNotPreventThrottlingDown() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(900L, 900L), 100.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isEqualTo(100.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testLagCatchesUpFasterWithUnknownInterval() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(100L, 100L, 90L, 90L),
                                100.0,
                                UNKNOWN_INTERVAL_MS,
                                LAGGING))
                .isCloseTo(100.0 * LAGGING_RAMP_UP, within(1e-9));
    }

    @Test
    void testLagBelowThresholdOrUnknownBehavesLikeNoLag() {
        assertThat(computeWithLag(Arrays.asList(10L, 10L), 100.0, CHECKPOINT_INTERVAL_MS, 1_000))
                .isEqualTo(PEAK_TARGET);
        assertThat(
                        computeWithLag(
                                Arrays.asList(10L, 10L), 100.0, CHECKPOINT_INTERVAL_MS, Double.NaN))
                .isEqualTo(PEAK_TARGET);
        assertThat(
                        computeWithLag(
                                Arrays.asList(200L, 200L),
                                100.0,
                                CHECKPOINT_INTERVAL_MS,
                                Double.NaN))
                .isEqualTo(100.0 * RAMP_UP_FACTOR);
    }

    @Test
    void testLaggingRampUpIsCappedAtConfiguredMax() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(200L, 200L), 900.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isEqualTo(MAX_RECORDS_PER_SECOND);
    }

    @Test
    void testLagDoesNotChangeRateWithoutDurations() {
        assertThat(computeWithLag(Collections.emptyList(), 100.0, CHECKPOINT_INTERVAL_MS, LAGGING))
                .isEqualTo(100.0);
    }

    @Test
    void testLagDoesNotChangeRateWithoutTrendData() {
        assertThat(computeWithLag(Arrays.asList(100L), 100.0, UNKNOWN_INTERVAL_MS, LAGGING))
                .isEqualTo(100.0);
    }

    @Test
    void testLagDoesNotPreventThrottlingDownOnRisingTrend() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(50L, 50L, 100L, 100L),
                                100.0,
                                UNKNOWN_INTERVAL_MS,
                                LAGGING))
                .isEqualTo(100.0 * THROTTLE_DOWN_FACTOR);
    }

    @Test
    void testLagExactlyAtThresholdIsNotLagging() {
        assertThat(
                        computeWithLag(
                                Arrays.asList(200L, 200L),
                                100.0,
                                CHECKPOINT_INTERVAL_MS,
                                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_THRESHOLD
                                        .defaultValue()
                                        .toMillis()))
                .isEqualTo(100.0 * RAMP_UP_FACTOR);
    }
}
