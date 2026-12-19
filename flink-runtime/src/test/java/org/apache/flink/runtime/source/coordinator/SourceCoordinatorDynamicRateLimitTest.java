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

package org.apache.flink.runtime.source.coordinator;

import org.apache.flink.api.connector.source.util.ratelimit.DynamicRateLimitParams;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimitCalculator;
import org.apache.flink.core.fs.AutoCloseableRegistry;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.source.event.DynamicRateLimitEvent;
import org.apache.flink.runtime.source.event.ReaderRegistrationEvent;
import org.apache.flink.runtime.source.event.ReportedRecordsEvent;
import org.apache.flink.util.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Unit tests for the dynamic, checkpoint-duration-driven rate limit feature of {@link
 * SourceCoordinator}.
 */
@SuppressWarnings("serial")
class SourceCoordinatorDynamicRateLimitTest extends SourceCoordinatorTestBase {

    private final ManualClock clock = new ManualClock();

    @Test
    void testDisabledSendsNoDynamicRateLimitEvents() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(
                            DynamicRateLimitParams.DISABLED, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 100L, 0);

            assertThat(getSentDynamicRateLimitEvents(0)).isEmpty();
        }
    }

    @Test
    void testReaderRegisteringBeforeAnyAdjustmentDoesNotReceiveTheMaxRate() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(10)
                            .maxRecordsPerSecond(250.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);

            registerReader(coordinator, 0);

            // The max rate must not override the rate a restored reader recovered itself.
            assertThat(getSentDynamicRateLimitEvents(0)).isEmpty();
        }
    }

    @Test
    void testNewlyRegisteredReaderImmediatelyReceivesTheCurrentRate() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(10)
                            .maxRecordsPerSecond(250.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);
            completeCheckpointCycle(coordinator, 1L, 0, 90, 0, 0);

            registerReader(coordinator, 1);

            assertThat(getLatestDynamicRateLimitEvent(1))
                    .isEqualTo(new DynamicRateLimitEvent(90.0 / NUM_SUBTASKS));
        }
    }

    @Test
    void testNoRateIsBroadcastWithoutObservedRecordRates() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(10)
                            .maxRecordsPerSecond(100.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 0);

            assertThat(getSentDynamicRateLimitEvents(0)).isEmpty();
        }
    }

    @Test
    void testAdjustmentUsesObservedThroughputRatherThanThePreviousTarget() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 5);

            // 40 records over the 1000ms reported period is 40 records/s, far below the initial max
            // rate (1000.0): if the adjustment were still scaling off
            // the previous target instead of this observation, the result would be 1000.0 * 0.5 =
            // 500.0 rather than 40.0 * 0.5 = 20.0 (split evenly over the subtasks). The slower
            // second checkpoint is a worsening trend, so the rate is throttled down.
            completeCheckpointCycle(coordinator, 2L, 200, 40, 0, 0);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(40.0 * 0.5 / NUM_SUBTASKS);
        }
    }

    @Test
    void testAdjustmentSumsThroughputAcrossAllReportingSubtasks() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);
            registerReader(coordinator, 1);

            completeCheckpointCycle(coordinator, 1L, 5);
            completeCheckpointCycle(coordinator, 2L, 300, 30, 20, 0);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo((30.0 + 20.0) * 0.5 / NUM_SUBTASKS);
        }
    }

    @Test
    void testRecordsReportedForTheFirstCheckpointAreUsed() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            // a single duration shows no trend, so the observed throughput is kept as the target
            completeCheckpointCycle(coordinator, 1L, 5, 40, 0, 0);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(40.0 / NUM_SUBTASKS);
        }
    }

    @Test
    void testThroughputIsRecordsOverReportedElapsedTime() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            coordinator.checkpointCoordinator(1L, new CompletableFuture<>());
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
            reportRecords(coordinator, 0, 1L, 100, 2000);
            reportRecords(coordinator, 1, 1L, 0, 1000);
            reportRecords(coordinator, 2, 1L, 0, 1000);
            clock.advanceTime(Duration.ofMillis(5));
            coordinator.notifyCheckpointComplete(1L);
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());

            // 100 records over 2000ms
            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(50.0 / NUM_SUBTASKS);
        }
    }

    @Test
    void testReportWithoutElapsedTimeIsIgnored() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            coordinator.checkpointCoordinator(1L, new CompletableFuture<>());
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
            reportRecords(coordinator, 0, 1L, 100, 0);
            coordinator.notifyCheckpointComplete(1L);
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());

            // no usable record rate was observed, so the rate is not adjusted
            assertThat(getSentDynamicRateLimitEvents(0)).isEmpty();
        }
    }

    @Test
    void testRecordsReportedForOtherCheckpointsAreIgnored() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 5, 40, 40, 40);
            reportRecords(coordinator, 0, 99L, 400, 1000);
            completeCheckpointCycle(coordinator, 2L, 200, 40, 40, 40);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(40.0 * 0.5);
        }
    }

    @Test
    void testIdleSourceDoesNotAdjustTheRate() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            for (int subtask = 0; subtask < NUM_SUBTASKS; subtask++) {
                registerReader(coordinator, subtask);
            }

            completeCheckpointCycle(coordinator, 1L, 5, 0);
            completeCheckpointCycle(coordinator, 2L, 5, 0);

            // zero observed throughput is treated as unknown, so no rate is adjusted at all
            for (int subtask = 0; subtask < NUM_SUBTASKS; subtask++) {
                assertThat(getSentDynamicRateLimitEvents(subtask)).isEmpty();
            }
        }
    }

    @Test
    void testRecordsReportedForAnAbortedCheckpointAreDropped() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            coordinator.checkpointCoordinator(1L, new CompletableFuture<>());
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
            reportRecords(coordinator, 0, 1L, 40, 1000);
            coordinator.notifyCheckpointAborted(1L);
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());

            // checkpoint 1 was aborted, so its report is not used for checkpoint 2
            completeCheckpointCycle(coordinator, 2L, 5, 20, 20, 20);
            completeCheckpointCycle(coordinator, 3L, 200, 20, 20, 20);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(20.0 * 0.5);
        }
    }

    @Test
    void testTargetIsCappedAtConfiguredMaxEvenIfTheCalculatorExceedsIt() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            // a calculator that ignores the configured maximum
            final RateLimitCalculator unbounded =
                    (durations, throughput, peak, interval, lag, params) -> throughput * 1000;
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(100.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .rateLimitCalculator(unbounded)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 5, 40, 0, 0);
            completeCheckpointCycle(coordinator, 2L, 5, 40, 0, 0);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isLessThanOrEqualTo(100.0);
        }
    }

    @Test
    void testAllocatorMovesUnusedBudgetToSaturatedSubtasks() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(300.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(2.0)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            for (int subtask = 0; subtask < NUM_SUBTASKS; subtask++) {
                registerReader(coordinator, subtask);
            }

            // Everyone starts with an even share of 100. Subtasks 1 and 2 only manage 10 records/s
            // (skewed away from them), subtask 0 uses its whole share.
            completeCheckpointCycle(coordinator, 1L, 5, 100, 100, 100);
            completeCheckpointCycle(coordinator, 2L, 5, 100, 10, 10);

            // total = 120 * ramp-up 2.0 = 240; idle subtasks need 10 * 1.2 = 12 each
            assertThat(getLatestDynamicRateLimitEvent(1).getRecordsPerSecond())
                    .isCloseTo(12.0, within(1e-9));
            assertThat(getLatestDynamicRateLimitEvent(2).getRecordsPerSecond())
                    .isCloseTo(12.0, within(1e-9));
            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isCloseTo(240.0 - 24.0, within(1e-9));
        }
    }

    @Test
    void testFirstCheckpointAfterRestoreReportsTheRateWithoutObservedThroughput() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getRestoredAndStartedSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            // With restored state the rate is reported right away, based on the current target,
            // even though no throughput was observed yet.
            completeCheckpointCycle(coordinator, 101L, 5);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isEqualTo(1000.0 / NUM_SUBTASKS);
        }
    }

    @Test
    void testAdjustsAgainOnceThroughputIsObservedAfterRestore() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            SourceCoordinator<?, ?> coordinator =
                    getRestoredAndStartedSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);
            completeCheckpointCycle(coordinator, 101L, 5);

            completeCheckpointCycle(coordinator, 102L, 5, 40, 40, 40);

            // 40 records/s observed, ramped up by 1.1 and split over the subtasks
            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isCloseTo(40.0 * 1.1, within(1e-9));
        }
    }

    @Test
    void testReportedRecordsAreNotRetainedWhenDisabled() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(
                            DynamicRateLimitParams.DISABLED, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 5, 40);
            completeCheckpointCycle(coordinator, 2L, 5, 40);

            assertThat(coordinator.getNumCheckpointsWithReportedRecords()).isZero();
        }
    }

    @Test
    void testLaggingSubtaskRampsUpStrongerThanHealthyOnes() throws Exception {
        // flat checkpoint durations mean no throttling, so the rate ramps up
        assertThat(rateAfterFlatCheckpointsWithLags(600_000L, -1L))
                .isCloseTo(40.0 * (1 + 0.1 * 3) / NUM_SUBTASKS, within(1e-9));
    }

    @Test
    void testLargestLagAcrossSubtasksDecides() throws Exception {
        assertThat(rateAfterFlatCheckpointsWithLags(1_000L, 600_000L))
                .isCloseTo(rateAfterFlatCheckpointsWithLags(600_000L, 1_000L), within(1e-9))
                .isCloseTo(40.0 * (1 + 0.1 * 3) / NUM_SUBTASKS, within(1e-9));
    }

    @Test
    void testLagBelowThresholdAndUndefinedLagRampUpNormally() throws Exception {
        assertThat(rateAfterFlatCheckpointsWithLags(1_000L, 2_000L))
                .isEqualTo(40.0 * 1.1 / NUM_SUBTASKS);
        assertThat(rateAfterFlatCheckpointsWithLags(-1L, -1L)).isEqualTo(40.0 * 1.1 / NUM_SUBTASKS);
    }

    @Test
    void testKnownIntervalHoldsThePeakRateForDurationsBelowMin() throws Exception {
        // 5.5s, 7.3s and 10s are +57% on the trend, which would throttle, but they are all below
        // min (10% of a 2 minute interval = 12s), so the peak target rate is held instead. On a
        // fresh run that is the rate the readers were observed to run at (300 records/s), not
        // the configured maximum of 1,000,000 that was never broadcast.
        assertThat(rateAfterWorseningTrend(600_000L)).isCloseTo(300.0 / NUM_SUBTASKS, within(1e-6));
    }

    @Test
    void testKnownIntervalRampsUpWhenDurationsAreWithinTheBandAndBelowTarget() throws Exception {
        // With a 30s interval the band is 3s / 9s / 15s: the latest duration (10s) is above min
        // and below max, and the average (7.6s) is below target, so despite the worsening trend
        // the rate is ramped up from the observed 300 records/s.
        assertThat(rateAfterWorseningTrend(30_000L))
                .isCloseTo(300.0 * 1.3 / NUM_SUBTASKS, within(1e-6));
    }

    @Test
    void testUnknownIntervalFallsBackToTheTrendAndThrottles() throws Exception {
        // The same durations without a known interval are a worsening trend of more than 50%.
        assertThat(rateAfterWorseningTrend(DynamicRateLimitParams.UNKNOWN_CHECKPOINT_INTERVAL))
                .isCloseTo(300.0 * 0.8 / NUM_SUBTASKS, within(1e-6));
    }

    @Test
    void testKnownIntervalThrottlesWhenDurationExceedsTheMaxFraction() throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            final DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(3)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.8)
                            .rampUpFactor(1.3)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.3)
                            .maxDurationFraction(0.5)
                            .build()
                            .withCheckpointIntervalMillis(120_000L);
            final SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            // Flat but slow checkpoints: 70s is above max (50% of 120s). The trend alone would
            // see no change and ramp up.
            completeCheckpointCycle(coordinator, 1L, 70_000L);
            completeCheckpointCycle(coordinator, 2L, 70_000L, 100, 100, 100);

            assertThat(getLatestDynamicRateLimitEvent(0).getRecordsPerSecond())
                    .isCloseTo(300.0 * 0.8 / NUM_SUBTASKS, within(1e-6));
        }
    }

    /**
     * Completes checkpoints taking 5.5s, 7.3s and 10s, each with the subtasks emitting 300 records
     * per second in total, and returns the per-subtask rate broadcast after the last one.
     */
    private double rateAfterWorseningTrend(long checkpointIntervalMillis) throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            final DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(3)
                            .maxRecordsPerSecond(1_000_000.0)
                            .throttleDownFactor(0.8)
                            .rampUpFactor(1.3)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.3)
                            .maxDurationFraction(0.5)
                            .build()
                            .withCheckpointIntervalMillis(checkpointIntervalMillis);
            final SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);

            completeCheckpointCycle(coordinator, 1L, 5_500L);
            completeCheckpointCycle(coordinator, 2L, 7_300L, 100, 100, 100);
            completeCheckpointCycle(coordinator, 3L, 10_000L, 100, 100, 100);

            return getLatestDynamicRateLimitEvent(0).getRecordsPerSecond();
        }
    }

    /** Runs two equally slow checkpoints, the second one reporting the given lags. */
    private double rateAfterFlatCheckpointsWithLags(long lagOfSubtask0, long lagOfSubtask1)
            throws Exception {
        try (AutoCloseableRegistry closeableRegistry = new AutoCloseableRegistry()) {
            final DynamicRateLimitParams params =
                    DynamicRateLimitParams.builder()
                            .enabled(true)
                            .rollingWindowSize(4)
                            .maxRecordsPerSecond(1000.0)
                            .throttleDownFactor(0.5)
                            .rampUpFactor(1.1)
                            .minDurationFraction(0.1)
                            .targetDurationFraction(0.5)
                            .maxDurationFraction(0.8)
                            .build();
            final SourceCoordinator<?, ?> coordinator =
                    getAndStartNewSourceCoordinator(params, closeableRegistry);
            registerReader(coordinator, 0);
            registerReader(coordinator, 1);
            completeCheckpointCycle(coordinator, 1L, 5);

            coordinator.checkpointCoordinator(2L, new CompletableFuture<>());
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
            reportRecords(coordinator, 0, 2L, 20, 1000, lagOfSubtask0);
            reportRecords(coordinator, 1, 2L, 20, 1000, lagOfSubtask1);
            reportRecords(coordinator, 2, 2L, 0, 1000);
            clock.advanceTime(Duration.ofMillis(5));
            coordinator.notifyCheckpointComplete(2L);
            CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());

            return getLatestDynamicRateLimitEvent(0).getRecordsPerSecond();
        }
    }

    // ------------------------------------------------------------------------

    private SourceCoordinator<?, ?> getAndStartNewSourceCoordinator(
            DynamicRateLimitParams dynamicRateLimitParams, AutoCloseableRegistry closeableRegistry)
            throws Exception {
        SourceCoordinator<?, ?> coordinator =
                getNewSourceCoordinator(dynamicRateLimitParams, clock);
        closeableRegistry.registerCloseable(coordinator);
        coordinator.start();
        setAllReaderTasksReady(coordinator);
        return coordinator;
    }

    /** Starts a coordinator that was restored from a checkpoint of checkpoint id 100. */
    private SourceCoordinator<?, ?> getRestoredAndStartedSourceCoordinator(
            DynamicRateLimitParams dynamicRateLimitParams, AutoCloseableRegistry closeableRegistry)
            throws Exception {
        final SourceCoordinator<?, ?> previous =
                getNewSourceCoordinator(dynamicRateLimitParams, clock);
        closeableRegistry.registerCloseable(previous);
        previous.start();
        final CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
        previous.checkpointCoordinator(100L, checkpoint);
        CoordinatorTestUtils.waitForCoordinatorToProcessActions(previous.getContext());

        final SourceCoordinator<?, ?> restored =
                getNewSourceCoordinator(dynamicRateLimitParams, clock);
        closeableRegistry.registerCloseable(restored);
        restored.resetToCheckpoint(100L, checkpoint.get());
        restored.start();
        setAllReaderTasksReady(restored);
        return restored;
    }

    private void registerReader(SourceCoordinator<?, ?> coordinator, int subtask) {
        coordinator.handleEventFromOperator(
                subtask, 0, new ReaderRegistrationEvent(subtask, createLocationFor(subtask, 0)));
        CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
    }

    private void reportRecords(
            SourceCoordinator<?, ?> coordinator,
            int subtask,
            long checkpointId,
            long numRecords,
            long elapsedMillis) {
        reportRecords(coordinator, subtask, checkpointId, numRecords, elapsedMillis, -1L);
    }

    private void reportRecords(
            SourceCoordinator<?, ?> coordinator,
            int subtask,
            long checkpointId,
            long numRecords,
            long elapsedMillis,
            long emitTimeLagMillis) {
        coordinator.handleEventFromOperator(
                subtask,
                0,
                new ReportedRecordsEvent(
                        checkpointId, numRecords, elapsedMillis, emitTimeLagMillis));
        CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
    }

    /**
     * Triggers a checkpoint, lets each subtask report the given number of records over a period of
     * one second, and completes the checkpoint after {@code durationMillis}.
     */
    private void completeCheckpointCycle(
            SourceCoordinator<?, ?> coordinator,
            long checkpointId,
            long durationMillis,
            long... recordsPerSubtask)
            throws Exception {
        coordinator.checkpointCoordinator(checkpointId, new CompletableFuture<>());
        CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
        for (int subtask = 0; subtask < recordsPerSubtask.length; subtask++) {
            reportRecords(coordinator, subtask, checkpointId, recordsPerSubtask[subtask], 1000);
        }
        clock.advanceTime(Duration.ofMillis(durationMillis));
        coordinator.notifyCheckpointComplete(checkpointId);
        CoordinatorTestUtils.waitForCoordinatorToProcessActions(coordinator.getContext());
    }

    private List<DynamicRateLimitEvent> getSentDynamicRateLimitEvents(int subtask) {
        List<OperatorEvent> events = receivingTasks.getSentEventsForSubtask(subtask);
        return events.stream()
                .filter(DynamicRateLimitEvent.class::isInstance)
                .map(DynamicRateLimitEvent.class::cast)
                .collect(Collectors.toList());
    }

    private DynamicRateLimitEvent getLatestDynamicRateLimitEvent(int subtask) {
        List<DynamicRateLimitEvent> events = getSentDynamicRateLimitEvents(subtask);
        assertThat(events).isNotEmpty();
        return events.get(events.size() - 1);
    }
}
