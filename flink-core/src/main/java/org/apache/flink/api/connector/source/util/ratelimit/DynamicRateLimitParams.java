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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.configuration.SourceOptions;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;

/**
 * Configuration parameters for the dynamic, checkpoint-duration-driven source rate limit controlled
 * by the source coordinator.
 *
 * <p>Instances are created through {@link #builder()}, whose defaults are the defaults of the
 * corresponding {@link SourceOptions}.
 */
@PublicEvolving
public final class DynamicRateLimitParams implements Serializable {
    private static final long serialVersionUID = 1L;

    /** Marks a checkpoint interval that is not known, e.g. because checkpointing is disabled. */
    public static final long UNKNOWN_CHECKPOINT_INTERVAL = -1L;

    public static final DynamicRateLimitParams DISABLED =
            builder()
                    .enabled(false)
                    .rollingWindowSize(0)
                    .maxRecordsPerSecond(Double.MAX_VALUE)
                    .throttleDownFactor(1.0)
                    .rampUpFactor(1.0)
                    .minDurationFraction(0)
                    .targetDurationFraction(0)
                    .maxDurationFraction(Double.MAX_VALUE)
                    .build();

    /**
     * The configured checkpoint interval, or {@link #UNKNOWN_CHECKPOINT_INTERVAL}. The duration
     * band (min / target / max) is a fraction of this interval; without it the calculator falls
     * back to comparing checkpoint durations against each other.
     */
    private final long checkpointIntervalMillis;

    private final boolean enabled;
    private final int rollingWindowSize;
    private final double maxRecordsPerSecond;
    private final double throttleDownFactor;
    private final double rampUpFactor;
    private final double minDurationFraction;
    private final double targetDurationFraction;
    private final double maxDurationFraction;
    private final double trendThrottleRatio;
    private final long laggingThresholdMillis;
    private final double laggingRampUpMultiplier;
    private final RateLimitCalculator rateLimitCalculator;
    private final RateAllocator rateAllocator;

    private DynamicRateLimitParams(Builder b) {
        // The reader's Guava limiter requires a positive rate, so reject an invalid maximum here
        // rather than failing the task on every restart. Also rejects NaN.
        Preconditions.checkArgument(
                !b.enabled || b.maxRecordsPerSecond > 0,
                "Expected max records per second > 0 but was %s",
                b.maxRecordsPerSecond);
        // A negative window would make the checkpoint duration tracker evict from an empty window.
        Preconditions.checkArgument(
                b.enabled ? b.rollingWindowSize > 0 : b.rollingWindowSize >= 0,
                "Expected rolling window size > 0 but was %s",
                b.rollingWindowSize);
        Preconditions.checkArgument(
                b.throttleDownFactor > 0 && b.throttleDownFactor <= 1.0,
                "Expected throttle-down factor in (0, 1] but was %s",
                b.throttleDownFactor);
        Preconditions.checkArgument(
                b.rampUpFactor >= 1.0, "Expected ramp-up factor >= 1.0 but was %s", b.rampUpFactor);
        Preconditions.checkArgument(
                b.minDurationFraction <= b.targetDurationFraction
                        && b.targetDurationFraction <= b.maxDurationFraction,
                "Expected min (%s) <= target (%s) <= max (%s)",
                b.minDurationFraction,
                b.targetDurationFraction,
                b.maxDurationFraction);
        Preconditions.checkArgument(
                b.trendThrottleRatio >= 0,
                "Expected trend throttle ratio >= 0 but was %s",
                b.trendThrottleRatio);
        Preconditions.checkArgument(
                b.laggingThresholdMillis >= 0,
                "Expected lagging threshold >= 0 but was %s",
                b.laggingThresholdMillis);
        Preconditions.checkArgument(
                b.laggingRampUpMultiplier >= 1.0,
                "Expected lagging ramp-up multiplier >= 1.0 but was %s",
                b.laggingRampUpMultiplier);

        this.enabled = b.enabled;
        this.rollingWindowSize = b.rollingWindowSize;
        this.maxRecordsPerSecond = b.maxRecordsPerSecond;
        this.throttleDownFactor = b.throttleDownFactor;
        this.rampUpFactor = b.rampUpFactor;
        this.minDurationFraction = b.minDurationFraction;
        this.targetDurationFraction = b.targetDurationFraction;
        this.maxDurationFraction = b.maxDurationFraction;
        this.trendThrottleRatio = b.trendThrottleRatio;
        this.laggingThresholdMillis = b.laggingThresholdMillis;
        this.laggingRampUpMultiplier = b.laggingRampUpMultiplier;
        this.rateLimitCalculator = Preconditions.checkNotNull(b.rateLimitCalculator);
        this.rateAllocator = Preconditions.checkNotNull(b.rateAllocator);
        this.checkpointIntervalMillis = b.checkpointIntervalMillis;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int getRollingWindowSize() {
        return rollingWindowSize;
    }

    public double getMaxRecordsPerSecond() {
        return maxRecordsPerSecond;
    }

    public double getThrottleDownFactor() {
        return throttleDownFactor;
    }

    public double getRampUpFactor() {
        return rampUpFactor;
    }

    /** Fraction of the checkpoint interval below which the rate is left unchanged. */
    public double getMinDurationFraction() {
        return minDurationFraction;
    }

    /** Fraction of the checkpoint interval the checkpoint duration should settle at. */
    public double getTargetDurationFraction() {
        return targetDurationFraction;
    }

    /** Fraction of the checkpoint interval above which the rate is always throttled down. */
    public double getMaxDurationFraction() {
        return maxDurationFraction;
    }

    /**
     * Relative increase of the recent half of the rolling window over the older half above which
     * the rate is throttled down. Only used when the checkpoint interval is unknown.
     */
    public double getTrendThrottleRatio() {
        return trendThrottleRatio;
    }

    /** Emit time lag in milliseconds above which the source is considered to be behind. */
    public long getLaggingThresholdMillis() {
        return laggingThresholdMillis;
    }

    /** How many times stronger than the ramp-up factor a lagging source ramps up. */
    public double getLaggingRampUpMultiplier() {
        return laggingRampUpMultiplier;
    }

    /**
     * The configured checkpoint interval in milliseconds, or {@link #UNKNOWN_CHECKPOINT_INTERVAL}
     * if checkpointing is disabled or the interval was not provided.
     */
    public long getCheckpointIntervalMillis() {
        return checkpointIntervalMillis;
    }

    /**
     * Returns a copy of these params with the given checkpoint interval, so that the duration band
     * is resolved against it. A non-positive or unbounded value means the interval is unknown.
     */
    public DynamicRateLimitParams withCheckpointIntervalMillis(long checkpointIntervalMillis) {
        final long interval =
                checkpointIntervalMillis > 0 && checkpointIntervalMillis != Long.MAX_VALUE
                        ? checkpointIntervalMillis
                        : UNKNOWN_CHECKPOINT_INTERVAL;
        if (interval == this.checkpointIntervalMillis) {
            return this;
        }
        return toBuilder().checkpointIntervalMillis(interval).build();
    }

    /** The strategy that computes the new global target rate after each checkpoint. */
    public RateLimitCalculator getRateLimitCalculator() {
        return rateLimitCalculator;
    }

    /** The strategy that splits the global target rate across the subtasks. */
    public RateAllocator getRateAllocator() {
        return rateAllocator;
    }

    /** Creates a builder with the defaults of the corresponding {@link SourceOptions}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Creates a builder initialized with the values of these params. */
    public Builder toBuilder() {
        return new Builder()
                .enabled(enabled)
                .rollingWindowSize(rollingWindowSize)
                .maxRecordsPerSecond(maxRecordsPerSecond)
                .throttleDownFactor(throttleDownFactor)
                .rampUpFactor(rampUpFactor)
                .minDurationFraction(minDurationFraction)
                .targetDurationFraction(targetDurationFraction)
                .maxDurationFraction(maxDurationFraction)
                .trendThrottleRatio(trendThrottleRatio)
                .laggingThresholdMillis(laggingThresholdMillis)
                .laggingRampUpMultiplier(laggingRampUpMultiplier)
                .rateLimitCalculator(rateLimitCalculator)
                .rateAllocator(rateAllocator)
                .checkpointIntervalMillis(checkpointIntervalMillis);
    }

    /** Builds a {@code DynamicRateLimitParams} from the {@link SourceOptions}. */
    public static DynamicRateLimitParams fromConfiguration(ReadableConfig config) {
        return fromConfiguration(config, Thread.currentThread().getContextClassLoader());
    }

    /**
     * Same as {@link #fromConfiguration(ReadableConfig)}, loading custom calculator and allocator
     * classes with the given class loader.
     */
    public static DynamicRateLimitParams fromConfiguration(
            ReadableConfig config, ClassLoader classLoader) {
        if (!config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ENABLED)) {
            return DISABLED;
        }
        return builder()
                .enabled(true)
                .rollingWindowSize(
                        config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ROLLING_WINDOW_SIZE))
                .maxRecordsPerSecond(
                        config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX_RECORDS_PER_SECOND))
                .throttleDownFactor(
                        config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR))
                .rampUpFactor(config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_RAMP_UP_FACTOR))
                .minDurationFraction(config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MIN))
                .targetDurationFraction(config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET))
                .maxDurationFraction(config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX))
                .trendThrottleRatio(
                        config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TREND_THROTTLE_RATIO))
                .laggingThresholdMillis(
                        config.get(SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_THRESHOLD)
                                .toMillis())
                .laggingRampUpMultiplier(
                        config.get(
                                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_RAMP_UP_MULTIPLIER))
                .rateLimitCalculator(
                        RateLimitCalculatorFactory.fromConfiguration(config, classLoader))
                .rateAllocator(RateAllocatorFactory.fromConfiguration(config, classLoader))
                .build();
    }

    /**
     * Builder for {@link DynamicRateLimitParams}. All validation happens in {@link #build()}.
     * Unless set, a value defaults to the default of the corresponding {@link SourceOptions}; the
     * params are disabled by default.
     */
    @PublicEvolving
    public static final class Builder {
        private boolean enabled = false;
        private int rollingWindowSize =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_ROLLING_WINDOW_SIZE.defaultValue();
        private double maxRecordsPerSecond =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX_RECORDS_PER_SECOND.defaultValue();
        private double throttleDownFactor =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_THROTTLE_DOWN_FACTOR.defaultValue();
        private double rampUpFactor =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_RAMP_UP_FACTOR.defaultValue();
        private double minDurationFraction =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MIN.defaultValue();
        private double targetDurationFraction =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TARGET.defaultValue();
        private double maxDurationFraction =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_MAX.defaultValue();
        private double trendThrottleRatio =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_TREND_THROTTLE_RATIO.defaultValue();
        private long laggingThresholdMillis =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_THRESHOLD.defaultValue().toMillis();
        private double laggingRampUpMultiplier =
                SourceOptions.SOURCE_DYNAMIC_RATE_LIMIT_LAGGING_RAMP_UP_MULTIPLIER.defaultValue();
        private RateLimitCalculator rateLimitCalculator =
                new CheckpointDurationRateLimitCalculator();
        private RateAllocator rateAllocator = new DemandAwareRateAllocator();
        private long checkpointIntervalMillis = UNKNOWN_CHECKPOINT_INTERVAL;

        private Builder() {}

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder rollingWindowSize(int rollingWindowSize) {
            this.rollingWindowSize = rollingWindowSize;
            return this;
        }

        public Builder maxRecordsPerSecond(double maxRecordsPerSecond) {
            this.maxRecordsPerSecond = maxRecordsPerSecond;
            return this;
        }

        public Builder throttleDownFactor(double throttleDownFactor) {
            this.throttleDownFactor = throttleDownFactor;
            return this;
        }

        public Builder rampUpFactor(double rampUpFactor) {
            this.rampUpFactor = rampUpFactor;
            return this;
        }

        public Builder minDurationFraction(double minDurationFraction) {
            this.minDurationFraction = minDurationFraction;
            return this;
        }

        public Builder targetDurationFraction(double targetDurationFraction) {
            this.targetDurationFraction = targetDurationFraction;
            return this;
        }

        public Builder maxDurationFraction(double maxDurationFraction) {
            this.maxDurationFraction = maxDurationFraction;
            return this;
        }

        public Builder trendThrottleRatio(double trendThrottleRatio) {
            this.trendThrottleRatio = trendThrottleRatio;
            return this;
        }

        public Builder laggingThresholdMillis(long laggingThresholdMillis) {
            this.laggingThresholdMillis = laggingThresholdMillis;
            return this;
        }

        public Builder laggingRampUpMultiplier(double laggingRampUpMultiplier) {
            this.laggingRampUpMultiplier = laggingRampUpMultiplier;
            return this;
        }

        public Builder rateLimitCalculator(RateLimitCalculator rateLimitCalculator) {
            this.rateLimitCalculator = rateLimitCalculator;
            return this;
        }

        public Builder rateAllocator(RateAllocator rateAllocator) {
            this.rateAllocator = rateAllocator;
            return this;
        }

        /**
         * The checkpoint interval the duration band is a fraction of; {@link
         * #UNKNOWN_CHECKPOINT_INTERVAL} if not known.
         */
        public Builder checkpointIntervalMillis(long checkpointIntervalMillis) {
            this.checkpointIntervalMillis = checkpointIntervalMillis;
            return this;
        }

        public DynamicRateLimitParams build() {
            return new DynamicRateLimitParams(this);
        }
    }
}
