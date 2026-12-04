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

import org.apache.flink.core.testutils.CommonTestUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DynamicRateLimitParams}. */
class DynamicRateLimitParamsTest {

    private static final RateLimitCalculator CALCULATOR = new TestCalculator();
    private static final RateAllocator ALLOCATOR = new TestAllocator();

    @Test
    void testGettersReturnConstructorArguments() {
        final DynamicRateLimitParams params =
                new DynamicRateLimitParams(
                        true, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, CALCULATOR, ALLOCATOR);

        assertThat(params.isEnabled()).isTrue();
        assertThat(params.getRollingWindowSize()).isEqualTo(5);
        assertThat(params.getMaxRecordsPerSecond()).isEqualTo(1000.0);
        assertThat(params.getThrottleDownFactor()).isEqualTo(0.5);
        assertThat(params.getRampUpFactor()).isEqualTo(1.5);
        assertThat(params.getMinDurationFraction()).isEqualTo(0.2);
        assertThat(params.getTargetDurationFraction()).isEqualTo(0.5);
        assertThat(params.getMaxDurationFraction()).isEqualTo(0.8);
        assertThat(params.getRateLimitCalculator()).isSameAs(CALCULATOR);
        assertThat(params.getRateAllocator()).isSameAs(ALLOCATOR);
    }

    @Test
    void testBoundaryValuesAccepted() {
        final DynamicRateLimitParams params =
                new DynamicRateLimitParams(
                        false, 1, Double.MIN_VALUE, 1.0, 1.0, 0.3, 0.3, 0.3, CALCULATOR, ALLOCATOR);

        assertThat(params.isEnabled()).isFalse();
        assertThat(params.getRollingWindowSize()).isEqualTo(1);
        assertThat(params.getMaxRecordsPerSecond()).isEqualTo(Double.MIN_VALUE);
        assertThat(params.getThrottleDownFactor()).isEqualTo(1.0);
        assertThat(params.getRampUpFactor()).isEqualTo(1.0);
    }

    @Test
    void testInvalidThrottleDownFactorRejected() {
        for (final double invalid : new double[] {0.0, 1.01, Double.NaN}) {
            assertThatThrownBy(() -> create(true, invalid, 1.5, 0.2, 0.5, 0.8))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("throttle-down factor in (0, 1]");
        }
    }

    @Test
    void testInvalidRampUpFactorRejected() {
        for (final double invalid : new double[] {0.99, Double.NaN}) {
            assertThatThrownBy(() -> create(true, 0.5, invalid, 0.2, 0.5, 0.8))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("ramp-up factor >= 1.0");
        }
    }

    @Test
    void testInvalidDurationFractionOrderingRejected() {
        assertThatThrownBy(() -> create(true, 0.5, 1.5, 0.6, 0.5, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("min (0.6) <= target (0.5) <= max (0.8)");
        assertThatThrownBy(() -> create(true, 0.5, 1.5, 0.2, 0.9, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("min (0.2) <= target (0.9) <= max (0.8)");
    }

    @Test
    void testNullCalculatorOrAllocatorRejected() {
        assertThatThrownBy(
                        () ->
                                new DynamicRateLimitParams(
                                        true, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, null, ALLOCATOR))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(
                        () ->
                                new DynamicRateLimitParams(
                                        true, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, CALCULATOR, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testInvalidRollingWindowSizeRejected() {
        for (final int invalid : new int[] {0, -1}) {
            assertThatThrownBy(
                            () ->
                                    new DynamicRateLimitParams(
                                            true,
                                            invalid,
                                            1000.0,
                                            0.5,
                                            1.5,
                                            0.2,
                                            0.5,
                                            0.8,
                                            CALCULATOR,
                                            ALLOCATOR))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("rolling window size > 0");
        }
    }

    @Test
    void testInvalidMaxRecordsPerSecondRejected() {
        for (final double invalid : new double[] {0.0, Double.NaN}) {
            assertThatThrownBy(
                            () ->
                                    new DynamicRateLimitParams(
                                            true,
                                            5,
                                            invalid,
                                            0.5,
                                            1.5,
                                            0.2,
                                            0.5,
                                            0.8,
                                            CALCULATOR,
                                            ALLOCATOR))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("max records per second > 0");
        }
    }

    @Test
    void testSerializationRoundTrip() throws IOException, ClassNotFoundException {
        final DynamicRateLimitParams copy =
                CommonTestUtils.createCopySerializable(
                        new DynamicRateLimitParams(
                                true, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, CALCULATOR, ALLOCATOR));

        assertThat(copy.getRollingWindowSize()).isEqualTo(5);
        assertThat(copy.getMaxDurationFraction()).isEqualTo(0.8);
        assertThat(copy.getRateLimitCalculator()).isInstanceOf(TestCalculator.class);
        assertThat(copy.getRateAllocator()).isInstanceOf(TestAllocator.class);
    }

    private static DynamicRateLimitParams create(
            boolean enabled,
            double throttleDownFactor,
            double rampUpFactor,
            double min,
            double target,
            double max) {
        return new DynamicRateLimitParams(
                enabled,
                5,
                1000.0,
                throttleDownFactor,
                rampUpFactor,
                min,
                target,
                max,
                CALCULATOR,
                ALLOCATOR);
    }

    private static class TestCalculator implements RateLimitCalculator {
        private static final long serialVersionUID = 1L;

        @Override
        public double computeNewRate(
                List<Long> recentDurationsMillis,
                double currentThroughput,
                long checkpointIntervalMillis,
                double maxEmitTimeLagMillis,
                DynamicRateLimitParams params) {
            return currentThroughput;
        }
    }

    private static class TestAllocator implements RateAllocator {
        private static final long serialVersionUID = 1L;

        @Override
        public Map<Integer, Double> allocate(
                double totalRecordsPerSecond, List<SubtaskRateInfo> subtasks) {
            return Collections.emptyMap();
        }
    }
}
