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

import org.apache.flink.annotation.Experimental;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;

/**
 * Configuration parameters for the dynamic, checkpoint-duration-driven source rate limit controlled
 * by the source coordinator.
 */
@Experimental
public final class DynamicRateLimitParams implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean enabled;
    private final int rollingWindowSize;
    private final double maxRecordsPerSecond;
    private final double throttleDownFactor;
    private final double rampUpFactor;
    private final double minDurationFraction;
    private final double targetDurationFraction;
    private final double maxDurationFraction;
    private final RateLimitCalculator rateLimitCalculator;
    private final RateAllocator rateAllocator;

    public DynamicRateLimitParams(
            boolean enabled,
            int rollingWindowSize,
            double maxRecordsPerSecond,
            double throttleDownFactor,
            double rampUpFactor,
            double minDurationFraction,
            double targetDurationFraction,
            double maxDurationFraction,
            RateLimitCalculator rateLimitCalculator,
            RateAllocator rateAllocator) {
        this.enabled = enabled;
        Preconditions.checkArgument(
                rollingWindowSize > 0,
                "Expected rolling window size > 0 but was %s",
                rollingWindowSize);
        Preconditions.checkArgument(
                maxRecordsPerSecond > 0,
                "Expected max records per second > 0 but was %s",
                maxRecordsPerSecond);
        this.rollingWindowSize = rollingWindowSize;
        this.maxRecordsPerSecond = maxRecordsPerSecond;
        Preconditions.checkArgument(
                throttleDownFactor > 0 && throttleDownFactor <= 1.0,
                "Expected throttle-down factor in (0, 1] but was %s",
                throttleDownFactor);
        Preconditions.checkArgument(
                rampUpFactor >= 1.0, "Expected ramp-up factor >= 1.0 but was %s", rampUpFactor);
        this.throttleDownFactor = throttleDownFactor;
        this.rampUpFactor = rampUpFactor;
        Preconditions.checkArgument(
                minDurationFraction <= targetDurationFraction
                        && targetDurationFraction <= maxDurationFraction,
                "Expected min (%s) <= target (%s) <= max (%s)",
                minDurationFraction,
                targetDurationFraction,
                maxDurationFraction);
        this.targetDurationFraction = targetDurationFraction;
        this.minDurationFraction = minDurationFraction;
        this.maxDurationFraction = maxDurationFraction;
        this.rateLimitCalculator = Preconditions.checkNotNull(rateLimitCalculator);
        this.rateAllocator = Preconditions.checkNotNull(rateAllocator);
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

    /** The strategy that computes the new global target rate after each checkpoint. */
    public RateLimitCalculator getRateLimitCalculator() {
        return rateLimitCalculator;
    }

    /** The strategy that splits the global target rate across the subtasks. */
    public RateAllocator getRateAllocator() {
        return rateAllocator;
    }
}
