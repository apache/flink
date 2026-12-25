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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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

    @ParameterizedTest
    @CsvSource({"0.2, 0.2, 0.8", "0.2, 0.8, 0.8", "0.0, 0.0, 0.0", "0.2, 0.5, 0.8"})
    void testDurationFractionOrderingAccepted(double min, double target, double max) {
        final DynamicRateLimitParams params = create(true, 0.5, 1.5, min, target, max);

        assertThat(params.getMinDurationFraction()).isEqualTo(min);
        assertThat(params.getTargetDurationFraction()).isEqualTo(target);
        assertThat(params.getMaxDurationFraction()).isEqualTo(max);
    }

    @Test
    void testLargeFactorsAndRatesAccepted() {
        final DynamicRateLimitParams params =
                new DynamicRateLimitParams(
                        true,
                        Integer.MAX_VALUE,
                        Double.MAX_VALUE,
                        0.5,
                        Double.MAX_VALUE,
                        0.2,
                        0.5,
                        0.8,
                        CALCULATOR,
                        ALLOCATOR);

        assertThat(params.getRollingWindowSize()).isEqualTo(Integer.MAX_VALUE);
        assertThat(params.getMaxRecordsPerSecond()).isEqualTo(Double.MAX_VALUE);
        assertThat(params.getRampUpFactor()).isEqualTo(Double.MAX_VALUE);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, -0.5, 1.01, Double.NaN, Double.POSITIVE_INFINITY})
    void testInvalidThrottleDownFactorRejected(double invalid) {
        assertThatThrownBy(() -> create(true, invalid, 1.5, 0.2, 0.5, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("throttle-down factor in (0, 1] but was " + invalid);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.99, 0.0, -1.0, Double.NaN, Double.NEGATIVE_INFINITY})
    void testInvalidRampUpFactorRejected(double invalid) {
        assertThatThrownBy(() -> create(true, 0.5, invalid, 0.2, 0.5, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ramp-up factor >= 1.0 but was " + invalid);
    }

    @ParameterizedTest
    @CsvSource({
        "0.6, 0.5, 0.8, 'min (0.6) <= target (0.5) <= max (0.8)'",
        "0.2, 0.9, 0.8, 'min (0.2) <= target (0.9) <= max (0.8)'",
        "0.9, 0.5, 0.1, 'min (0.9) <= target (0.5) <= max (0.1)'",
        "NaN, 0.5, 0.8, 'min (NaN) <= target (0.5) <= max (0.8)'",
        "0.2, NaN, 0.8, 'min (0.2) <= target (NaN) <= max (0.8)'",
        "0.2, 0.5, NaN, 'min (0.2) <= target (0.5) <= max (NaN)'"
    })
    void testInvalidDurationFractionOrderingRejected(
            double min, double target, double max, String expectedMessage) {
        assertThatThrownBy(() -> create(true, 0.5, 1.5, min, target, max))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expectedMessage);
    }

    @Test
    void testNullCalculatorRejected() {
        assertThatThrownBy(() -> createWith(null, ALLOCATOR))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testNullAllocatorRejected() {
        assertThatThrownBy(() -> createWith(CALCULATOR, null))
                .isInstanceOf(NullPointerException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void testInvalidRollingWindowSizeRejected(int invalid) {
        assertThatThrownBy(() -> create(invalid, 1000.0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rolling window size > 0 but was " + invalid);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, -0.0, -1.0, Double.NaN, Double.NEGATIVE_INFINITY})
    void testInvalidMaxRecordsPerSecondRejected(double invalid) {
        assertThatThrownBy(() -> create(5, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max records per second > 0 but was " + invalid);
    }

    @Test
    void testValidationErrorsReportedInDeclarationOrder() {
        // The window size and max rate are validated before the factors and fractions.
        assertThatThrownBy(
                        () ->
                                new DynamicRateLimitParams(
                                        true,
                                        0,
                                        -1.0,
                                        0.0,
                                        0.0,
                                        0.9,
                                        0.5,
                                        0.1,
                                        CALCULATOR,
                                        ALLOCATOR))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rolling window size");
        assertThatThrownBy(
                        () ->
                                new DynamicRateLimitParams(
                                        true,
                                        5,
                                        1000.0,
                                        0.0,
                                        0.0,
                                        0.9,
                                        0.5,
                                        0.1,
                                        CALCULATOR,
                                        ALLOCATOR))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("throttle-down factor");
    }

    @Test
    void testSerializationRoundTrip() throws IOException, ClassNotFoundException {
        final DynamicRateLimitParams original =
                new DynamicRateLimitParams(
                        false, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, CALCULATOR, ALLOCATOR);

        final DynamicRateLimitParams copy = CommonTestUtils.createCopySerializable(original);

        assertThat(copy).isNotSameAs(original);
        assertThat(copy.isEnabled()).isFalse();
        assertThat(copy.getRollingWindowSize()).isEqualTo(5);
        assertThat(copy.getMaxRecordsPerSecond()).isEqualTo(1000.0);
        assertThat(copy.getThrottleDownFactor()).isEqualTo(0.5);
        assertThat(copy.getRampUpFactor()).isEqualTo(1.5);
        assertThat(copy.getMinDurationFraction()).isEqualTo(0.2);
        assertThat(copy.getTargetDurationFraction()).isEqualTo(0.5);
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

    private static DynamicRateLimitParams create(
            int rollingWindowSize, double maxRecordsPerSecond) {
        return new DynamicRateLimitParams(
                true,
                rollingWindowSize,
                maxRecordsPerSecond,
                0.5,
                1.5,
                0.2,
                0.5,
                0.8,
                CALCULATOR,
                ALLOCATOR);
    }

    private static DynamicRateLimitParams createWith(
            RateLimitCalculator calculator, RateAllocator allocator) {
        return new DynamicRateLimitParams(
                true, 5, 1000.0, 0.5, 1.5, 0.2, 0.5, 0.8, calculator, allocator);
    }

    private static class TestCalculator implements RateLimitCalculator {
        private static final long serialVersionUID = 1L;

        @Override
        public double computeNewRate(
                List<Long> recentDurationsMillis,
                double currentThroughput,
                double peakTargetRate,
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
