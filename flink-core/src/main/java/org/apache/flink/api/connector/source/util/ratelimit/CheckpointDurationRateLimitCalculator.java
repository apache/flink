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

import org.apache.flink.annotation.Internal;

import java.util.List;

/**
 * Computes a new target source rate (records per second, across all subtasks) from a rolling window
 * of recent checkpoint durations, compared against fractions of the checkpoint interval. Below
 * {@code min} the peak target rate since the last throttle down is kept, whatever throughput was
 * observed, and above {@code max} the rate is throttled down immediately. Within that band the
 * average duration of the window is compared against {@code target}: above it the rate is throttled
 * down, otherwise it is ramped up. The result is always clamped to the configured maximum.
 *
 * <p>If the checkpoint interval is unknown, the fractions cannot be resolved and the average
 * duration of the more recent half of the window is compared against the older half instead: a
 * rising trend throttles the rate down, while a flat or improving trend ramps the rate back up.
 *
 * <p>If the largest reported emit time lag exceeds the configured lagging threshold, the source is
 * behind. Whenever the rate is not throttled down, including when the checkpoint duration is below
 * {@code min} (where it is ramped up from the peak target rate), it is then ramped up the
 * configured lagging ramp-up multiplier times as strongly, so that the source catches up faster
 * once checkpoints are healthy. Below {@code min} the ramp-up is bounded by one such step above the
 * observed throughput, as the target would otherwise keep growing for a source that cannot use it.
 * Throttling is never relaxed because of lag.
 *
 * <p>The rate is scaled off the actually observed throughput rather than the previously broadcast
 * target rate, so that the adjustment reacts to reality directly instead of compounding off a value
 * that may already be stale, converging faster.
 *
 * <p>This is a pure function with no coordinator dependencies, making it independently
 * unit-testable.
 */
@Internal
public class CheckpointDurationRateLimitCalculator implements RateLimitCalculator {
    private static final long serialVersionUID = 1L;

    private static final double MIN_RATE = 1.0;

    /**
     * @param recentDurationsMillis rolling window of checkpoint durations, oldest first.
     * @param currentThroughput the current observed throughput (records/sec, summed across
     *     subtasks) to scale the adjustment off of; callers should fall back to the last target
     *     rate when no throughput has been observed yet.
     * @param peakTargetRate the highest target rate (records/sec) set since the last throttle down;
     *     kept as is while the latest checkpoint duration is below {@code min}, regardless of the
     *     observed throughput.
     * @param checkpointIntervalMillis the checkpoint interval the duration band is a fraction of;
     *     non-positive or unbounded values fall back to the trend comparison.
     * @param maxEmitTimeLagMillis the largest reported emit time lag, or {@code NaN} if unknown, in
     *     which case lag has no effect.
     * @param params the configured thresholds and factors.
     * @return the new target rate (records/sec), clamped to {@code [MIN_RATE,
     *     params.getMaxRecordsPerSecond()]}.
     */
    @Override
    public double computeNewRate(
            List<Long> recentDurationsMillis,
            double currentThroughput,
            double peakTargetRate,
            long checkpointIntervalMillis,
            double maxEmitTimeLagMillis,
            DynamicRateLimitParams params) {
        final boolean lagging = maxEmitTimeLagMillis > params.getLaggingThresholdMillis();
        if (recentDurationsMillis.isEmpty()) {
            return clamp(currentThroughput, params);
        }

        final boolean shouldThrottle;
        if (hasKnownInterval(checkpointIntervalMillis)) {
            final long latestDurationMillis =
                    recentDurationsMillis.get(recentDurationsMillis.size() - 1);
            if (latestDurationMillis < params.getMinDurationFraction() * checkpointIntervalMillis) {
                return clamp(
                        lagging
                                ? rampUpPeak(peakTargetRate, currentThroughput, params)
                                : peakTargetRate,
                        params);
            }
            shouldThrottle =
                    latestDurationMillis
                                    > params.getMaxDurationFraction() * checkpointIntervalMillis
                            || average(recentDurationsMillis)
                                    > params.getTargetDurationFraction() * checkpointIntervalMillis;
        } else {
            if (recentDurationsMillis.size() < 2) {
                // not enough data points to establish a trend
                return clamp(currentThroughput, params);
            }
            shouldThrottle = computeTrend(recentDurationsMillis) > params.getTrendThrottleRatio();
        }

        return clamp(
                shouldThrottle
                        ? currentThroughput * params.getThrottleDownFactor()
                        : lagging
                                ? rampUp(currentThroughput, params)
                                : currentThroughput * params.getRampUpFactor(),
                params);
    }

    /**
     * Ramps the peak target rate up, but never beyond one lagging ramp-up step above the observed
     * throughput. The peak is not fed back by the observed throughput, so without this bound a
     * source that cannot use the rate it is given would see the target grow on every checkpoint.
     * The peak itself is never lowered.
     */
    private static double rampUpPeak(
            double peakTargetRate, double currentThroughput, DynamicRateLimitParams params) {
        return Math.max(
                peakTargetRate,
                Math.min(rampUp(peakTargetRate, params), rampUp(currentThroughput, params)));
    }

    private static double rampUp(double throughput, DynamicRateLimitParams params) {
        return throughput
                * (1 + (params.getRampUpFactor() - 1) * params.getLaggingRampUpMultiplier());
    }

    private static double clamp(double rate, DynamicRateLimitParams params) {
        return Math.min(Math.max(rate, MIN_RATE), params.getMaxRecordsPerSecond());
    }

    private boolean hasKnownInterval(long checkpointIntervalMillis) {
        return checkpointIntervalMillis > 0 && checkpointIntervalMillis != Long.MAX_VALUE;
    }

    /**
     * Returns the relative change between the average of the older half and the average of the more
     * recent half of the window, e.g. {@code 0.1} means checkpoints got 10% slower.
     */
    private double computeTrend(List<Long> durationsMillis) {
        int mid = durationsMillis.size() / 2;
        double olderHalfAvg = average(durationsMillis.subList(0, mid));
        double recentHalfAvg = average(durationsMillis.subList(mid, durationsMillis.size()));
        if (olderHalfAvg == 0) {
            return recentHalfAvg == 0 ? 0 : Double.POSITIVE_INFINITY;
        }
        return (recentHalfAvg - olderHalfAvg) / olderHalfAvg;
    }

    private double average(List<Long> values) {
        return values.stream().mapToLong(Long::longValue).average().orElse(0);
    }
}
