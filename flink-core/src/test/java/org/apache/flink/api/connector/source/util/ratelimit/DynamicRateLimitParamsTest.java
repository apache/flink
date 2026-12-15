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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SourceOptions;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link DynamicRateLimitParams#fromConfiguration}. */
class DynamicRateLimitParamsTest {

    @Test
    void testDisabledByDefault() {
        DynamicRateLimitParams params =
                DynamicRateLimitParams.fromConfiguration(new Configuration());

        assertThat(params.isEnabled()).isFalse();
        assertThat(params).isSameAs(DynamicRateLimitParams.DISABLED);
    }

    @Test
    void testEnabledReadsAllConfiguredValues() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ROLLING_WINDOW_SIZE, 20);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX_RECORDS_PER_SECOND, 5000.0);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR, 0.7);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_RAMP_UP_FACTOR, 1.2);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MIN, 0.05);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET, 0.4);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX, 0.9);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TREND_THROTTLE_RATIO, 0.25);
        config.set(
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_THRESHOLD,
                java.time.Duration.ofSeconds(30));
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_RAMP_UP_MULTIPLIER, 2.0);

        DynamicRateLimitParams params = DynamicRateLimitParams.fromConfiguration(config);

        assertThat(params.isEnabled()).isTrue();
        assertThat(params.getRollingWindowSize()).isEqualTo(20);
        assertThat(params.getMaxRecordsPerSecond()).isEqualTo(5000.0);
        assertThat(params.getThrottleDownFactor()).isEqualTo(0.7);
        assertThat(params.getRampUpFactor()).isEqualTo(1.2);
        assertThat(params.getMinDurationFraction()).isEqualTo(0.05);
        assertThat(params.getTargetDurationFraction()).isEqualTo(0.4);
        assertThat(params.getMaxDurationFraction()).isEqualTo(0.9);
        assertThat(params.getTrendThrottleRatio()).isEqualTo(0.25);
        assertThat(params.getLaggingThresholdMillis()).isEqualTo(30_000L);
        assertThat(params.getLaggingRampUpMultiplier()).isEqualTo(2.0);
    }

    @Test
    void testCheckpointIntervalIsUnknownUnlessProvided() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);

        assertThat(DynamicRateLimitParams.fromConfiguration(config).getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
    }

    @Test
    void testWithCheckpointIntervalKeepsAllOtherSettings() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR, 0.7);
        DynamicRateLimitParams original = DynamicRateLimitParams.fromConfiguration(config);

        DynamicRateLimitParams withInterval = original.withCheckpointIntervalMillis(120_000L);

        assertThat(withInterval.getCheckpointIntervalMillis()).isEqualTo(120_000L);
        assertThat(withInterval.isEnabled()).isTrue();
        assertThat(withInterval.getThrottleDownFactor()).isEqualTo(0.7);
        assertThat(withInterval.getRateLimitCalculator())
                .isSameAs(original.getRateLimitCalculator());
        assertThat(withInterval.getRateAllocator()).isSameAs(original.getRateAllocator());
        // the original is immutable
        assertThat(original.getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
    }

    @Test
    void testDisabledOrUnboundedCheckpointIntervalIsTreatedAsUnknown() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);
        DynamicRateLimitParams params = DynamicRateLimitParams.fromConfiguration(config);

        // -1 is what CheckpointConfig reports when checkpointing is disabled
        assertThat(params.withCheckpointIntervalMillis(-1L).getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
        assertThat(params.withCheckpointIntervalMillis(0L).getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
        assertThat(
                        params.withCheckpointIntervalMillis(Long.MAX_VALUE)
                                .getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
    }

    @Test
    void testDefaultValuesAreUsedWhenEnabledWithoutOverrides() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);

        DynamicRateLimitParams params = DynamicRateLimitParams.fromConfiguration(config);

        assertThat(params.getRollingWindowSize())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ROLLING_WINDOW_SIZE.defaultValue());
        assertThat(params.getMaxRecordsPerSecond())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX_RECORDS_PER_SECOND
                                .defaultValue());
        assertThat(params.getThrottleDownFactor())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR
                                .defaultValue());
        assertThat(params.getRampUpFactor())
                .isEqualTo(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_RAMP_UP_FACTOR.defaultValue());
        assertThat(params.getMinDurationFraction())
                .isEqualTo(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MIN.defaultValue());
        assertThat(params.getTargetDurationFraction())
                .isEqualTo(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET.defaultValue());
        assertThat(params.getMaxDurationFraction())
                .isEqualTo(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX.defaultValue());
    }

    @Test
    void testNonPositiveRollingWindowSizeFails() {
        for (int size : new int[] {-1, 0}) {
            DynamicRateLimitParams.Builder builder =
                    DynamicRateLimitParams.builder().enabled(true).rollingWindowSize(size);

            assertThatThrownBy(builder::build)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("rolling window size");
        }
    }

    @Test
    void testRampUpFactorBelowOneFails() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_RAMP_UP_FACTOR, 0.3);

        assertThatThrownBy(() -> DynamicRateLimitParams.fromConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ramp-up factor");
    }

    @Test
    void testThrottleDownFactorOutsideZeroToOneFails() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);

        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR, 0.0);
        assertThatThrownBy(() -> DynamicRateLimitParams.fromConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("throttle-down factor");

        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR, 1.5);
        assertThatThrownBy(() -> DynamicRateLimitParams.fromConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("throttle-down factor");
    }

    @Test
    void testTargetOutsideMinMaxBandFails() {
        Configuration config = new Configuration();
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED, true);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MIN, 0.2);
        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX, 0.6);

        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET, 0.1);
        assertThatThrownBy(() -> DynamicRateLimitParams.fromConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class);

        config.set(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET, 0.7);
        assertThatThrownBy(() -> DynamicRateLimitParams.fromConfiguration(config))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testBuilderDefaultsAreTheOptionDefaults() {
        DynamicRateLimitParams params = DynamicRateLimitParams.builder().build();

        assertThat(params.isEnabled()).isFalse();
        assertThat(params.getRollingWindowSize())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ROLLING_WINDOW_SIZE.defaultValue());
        assertThat(params.getThrottleDownFactor())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR
                                .defaultValue());
        assertThat(params.getLaggingThresholdMillis())
                .isEqualTo(
                        SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_THRESHOLD
                                .defaultValue()
                                .toMillis());
        assertThat(params.getCheckpointIntervalMillis())
                .isEqualTo(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL);
    }

    @Test
    void testToBuilderRoundTrips() {
        DynamicRateLimitParams original =
                DynamicRateLimitParams.builder()
                        .enabled(true)
                        .rampUpFactor(1.7)
                        .laggingRampUpMultiplier(2.5)
                        .checkpointIntervalMillis(1000L)
                        .build();

        DynamicRateLimitParams copy = original.toBuilder().build();

        assertThat(copy.isEnabled()).isTrue();
        assertThat(copy.getRampUpFactor()).isEqualTo(1.7);
        assertThat(copy.getLaggingRampUpMultiplier()).isEqualTo(2.5);
        assertThat(copy.getCheckpointIntervalMillis()).isEqualTo(1000L);
    }

    @Test
    void testBuildRejectsInvalidLaggingValues() {
        assertThatThrownBy(
                        () -> DynamicRateLimitParams.builder().laggingThresholdMillis(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () -> DynamicRateLimitParams.builder().laggingRampUpMultiplier(0.5).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testBuildRejectsNonPositiveMaxWhenEnabled() {
        for (double max : new double[] {0, -1, Double.NaN}) {
            assertThatThrownBy(
                            () ->
                                    DynamicRateLimitParams.builder()
                                            .enabled(true)
                                            .maxRecordsPerSecond(max)
                                            .build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("max records per second");
        }
        // A disabled limiter never applies the maximum, so it is not validated.
        assertThat(
                        DynamicRateLimitParams.builder()
                                .enabled(false)
                                .maxRecordsPerSecond(0)
                                .build()
                                .isEnabled())
                .isFalse();
    }
}
