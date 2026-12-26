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

package org.apache.flink.runtime.jobgraph.tasks;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.runtime.checkpoint.CheckpointCoordinator;
import org.apache.flink.runtime.checkpoint.CheckpointRetentionPolicy;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Configuration settings for the {@link CheckpointCoordinator}. This includes the checkpoint
 * interval, the checkpoint timeout, the pause between checkpoints, the maximum number of concurrent
 * checkpoints and settings for externalized checkpoints.
 */
public class CheckpointCoordinatorConfiguration implements Serializable {

    public static final long MINIMAL_CHECKPOINT_TIME = 10;

    // interval of max value means disable periodic checkpoint
    public static final long DISABLED_CHECKPOINT_INTERVAL = Long.MAX_VALUE;

    private static final long serialVersionUID = 2L;

    private final long checkpointInterval;

    private final long checkpointIntervalDuringBacklog;

    private final long checkpointTimeout;

    private final long minPauseBetweenCheckpoints;

    private final int maxConcurrentCheckpoints;

    private final int tolerableCheckpointFailureNumber;

    /** Settings for what to do with checkpoints when a job finishes. */
    private final CheckpointRetentionPolicy checkpointRetentionPolicy;

    /**
     * Flag indicating whether exactly once checkpoint mode has been configured. If <code>false
     * </code>, at least once mode has been configured. This is not a necessary attribute, because
     * the checkpointing mode is only relevant for the stream tasks, but we expose it here to
     * forward it to the web runtime UI.
     */
    private final boolean isExactlyOnce;

    private final boolean isUnalignedCheckpointsEnabled;

    private final long alignedCheckpointTimeout;

    private final long checkpointIdOfIgnoredInFlightData;

    private final boolean enableCheckpointsAfterTasksFinish;

    private final boolean recoverOutputOnDownstreamTask;

    private final boolean pauseSourcesUntilFirstCheckpoint;

    private final boolean createDirectoriesOnJobStart;

    private final boolean regionalCheckpointEnabled;

    private final double regionalMaxFailureRatio;

    private final int regionalMaxConsecutiveFailures;

    /**
     * @deprecated use {@link #builder()}.
     */
    @Deprecated
    @VisibleForTesting
    public CheckpointCoordinatorConfiguration(
            long checkpointInterval,
            long checkpointTimeout,
            long minPauseBetweenCheckpoints,
            int maxConcurrentCheckpoints,
            CheckpointRetentionPolicy checkpointRetentionPolicy,
            boolean isExactlyOnce,
            boolean isUnalignedCheckpoint,
            int tolerableCpFailureNumber,
            long checkpointIdOfIgnoredInFlightData) {
        this(
                checkpointInterval,
                checkpointInterval,
                checkpointTimeout,
                minPauseBetweenCheckpoints,
                maxConcurrentCheckpoints,
                checkpointRetentionPolicy,
                isExactlyOnce,
                tolerableCpFailureNumber,
                isUnalignedCheckpoint,
                0,
                checkpointIdOfIgnoredInFlightData,
                false,
                false,
                false,
                true,
                CheckpointingOptions.REGIONAL_CHECKPOINT_ENABLED.defaultValue(),
                CheckpointingOptions.REGIONAL_CHECKPOINT_MAX_FAILURE_RATIO.defaultValue(),
                CheckpointingOptions.REGIONAL_CHECKPOINT_MAX_CONSECUTIVE_FAILURES.defaultValue());
    }

    private CheckpointCoordinatorConfiguration(
            long checkpointInterval,
            long checkpointIntervalDuringBacklog,
            long checkpointTimeout,
            long minPauseBetweenCheckpoints,
            int maxConcurrentCheckpoints,
            CheckpointRetentionPolicy checkpointRetentionPolicy,
            boolean isExactlyOnce,
            int tolerableCpFailureNumber,
            boolean isUnalignedCheckpointsEnabled,
            long alignedCheckpointTimeout,
            long checkpointIdOfIgnoredInFlightData,
            boolean enableCheckpointsAfterTasksFinish,
            boolean recoverOutputOnDownstreamTask,
            boolean pauseSourcesUntilFirstCheckpoint,
            boolean createDirectoriesOnJobStart,
            boolean regionalCheckpointEnabled,
            double regionalMaxFailureRatio,
            int regionalMaxConsecutiveFailures) {

        if (checkpointIntervalDuringBacklog < MINIMAL_CHECKPOINT_TIME) {
            // interval of max value means disable periodic checkpoint
            checkpointIntervalDuringBacklog = DISABLED_CHECKPOINT_INTERVAL;
        }

        // sanity checks
        if (checkpointInterval < MINIMAL_CHECKPOINT_TIME
                || checkpointTimeout < MINIMAL_CHECKPOINT_TIME
                || minPauseBetweenCheckpoints < 0
                || maxConcurrentCheckpoints < 1
                || tolerableCpFailureNumber < 0) {
            throw new IllegalArgumentException();
        }
        Preconditions.checkArgument(
                !isUnalignedCheckpointsEnabled || maxConcurrentCheckpoints <= 1,
                "maxConcurrentCheckpoints can't be > 1 if UnalignedCheckpoints enabled");

        Preconditions.checkArgument(
                regionalMaxFailureRatio >= 0.0 && regionalMaxFailureRatio <= 1.0,
                "Regional checkpoint failure ratio must be between 0 and 1");
        Preconditions.checkArgument(
                regionalMaxConsecutiveFailures >= 0,
                "Regional checkpoint consecutive failure limit must be non-negative");

        // max "in between duration" can be one year - this is to prevent numeric overflows
        if (minPauseBetweenCheckpoints > 365L * 24 * 60 * 60 * 1_000) {
            minPauseBetweenCheckpoints = 365L * 24 * 60 * 60 * 1_000;
        }
        this.minPauseBetweenCheckpoints = minPauseBetweenCheckpoints;
        // it does not make sense to schedule checkpoints more often then the desired
        // time between checkpoints
        if (checkpointInterval < minPauseBetweenCheckpoints) {
            checkpointInterval = minPauseBetweenCheckpoints;
        }
        this.checkpointInterval = checkpointInterval;
        this.checkpointIntervalDuringBacklog = checkpointIntervalDuringBacklog;
        this.checkpointTimeout = checkpointTimeout;
        this.maxConcurrentCheckpoints = maxConcurrentCheckpoints;
        this.checkpointRetentionPolicy = Preconditions.checkNotNull(checkpointRetentionPolicy);
        this.isExactlyOnce = isExactlyOnce;
        this.tolerableCheckpointFailureNumber = tolerableCpFailureNumber;
        this.isUnalignedCheckpointsEnabled = isUnalignedCheckpointsEnabled;
        this.alignedCheckpointTimeout = alignedCheckpointTimeout;
        this.checkpointIdOfIgnoredInFlightData = checkpointIdOfIgnoredInFlightData;
        this.enableCheckpointsAfterTasksFinish = enableCheckpointsAfterTasksFinish;
        this.recoverOutputOnDownstreamTask = recoverOutputOnDownstreamTask;
        this.pauseSourcesUntilFirstCheckpoint = pauseSourcesUntilFirstCheckpoint;
        this.createDirectoriesOnJobStart = createDirectoriesOnJobStart;
        this.regionalCheckpointEnabled = regionalCheckpointEnabled;
        this.regionalMaxFailureRatio = regionalMaxFailureRatio;
        this.regionalMaxConsecutiveFailures = regionalMaxConsecutiveFailures;
    }

    public long getCheckpointInterval() {
        return checkpointInterval;
    }

    public boolean isCheckpointingEnabled() {
        return checkpointInterval > 0 && checkpointInterval < DISABLED_CHECKPOINT_INTERVAL;
    }

    public long getCheckpointIntervalDuringBacklog() {
        return checkpointIntervalDuringBacklog;
    }

    public long getCheckpointTimeout() {
        return checkpointTimeout;
    }

    public long getMinPauseBetweenCheckpoints() {
        return minPauseBetweenCheckpoints;
    }

    public int getMaxConcurrentCheckpoints() {
        return maxConcurrentCheckpoints;
    }

    public CheckpointRetentionPolicy getCheckpointRetentionPolicy() {
        return checkpointRetentionPolicy;
    }

    public boolean isExactlyOnce() {
        return isExactlyOnce;
    }

    public int getTolerableCheckpointFailureNumber() {
        return tolerableCheckpointFailureNumber;
    }

    public boolean isUnalignedCheckpointsEnabled() {
        return isUnalignedCheckpointsEnabled;
    }

    public long getAlignedCheckpointTimeout() {
        return alignedCheckpointTimeout;
    }

    public long getCheckpointIdOfIgnoredInFlightData() {
        return checkpointIdOfIgnoredInFlightData;
    }

    public boolean isEnableCheckpointsAfterTasksFinish() {
        return enableCheckpointsAfterTasksFinish;
    }

    public boolean isRecoverOutputOnDownstreamTask() {
        return recoverOutputOnDownstreamTask;
    }

    public boolean isCreateDirectoriesOnJobStart() {
        return createDirectoriesOnJobStart;
    }

    public boolean isRegionalCheckpointEnabled() {
        return regionalCheckpointEnabled;
    }

    public double getRegionalMaxFailureRatio() {
        return regionalMaxFailureRatio;
    }

    public int getRegionalMaxConsecutiveFailures() {
        return regionalMaxConsecutiveFailures;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        CheckpointCoordinatorConfiguration that = (CheckpointCoordinatorConfiguration) o;
        return checkpointInterval == that.checkpointInterval
                && checkpointTimeout == that.checkpointTimeout
                && minPauseBetweenCheckpoints == that.minPauseBetweenCheckpoints
                && maxConcurrentCheckpoints == that.maxConcurrentCheckpoints
                && isExactlyOnce == that.isExactlyOnce
                && isUnalignedCheckpointsEnabled == that.isUnalignedCheckpointsEnabled
                && alignedCheckpointTimeout == that.alignedCheckpointTimeout
                && checkpointRetentionPolicy == that.checkpointRetentionPolicy
                && tolerableCheckpointFailureNumber == that.tolerableCheckpointFailureNumber
                && checkpointIdOfIgnoredInFlightData == that.checkpointIdOfIgnoredInFlightData
                && enableCheckpointsAfterTasksFinish == that.enableCheckpointsAfterTasksFinish
                && recoverOutputOnDownstreamTask == that.recoverOutputOnDownstreamTask
                && createDirectoriesOnJobStart == that.createDirectoriesOnJobStart
                && regionalCheckpointEnabled == that.regionalCheckpointEnabled
                && Double.compare(regionalMaxFailureRatio, that.regionalMaxFailureRatio) == 0
                && regionalMaxConsecutiveFailures == that.regionalMaxConsecutiveFailures;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                checkpointInterval,
                checkpointTimeout,
                minPauseBetweenCheckpoints,
                maxConcurrentCheckpoints,
                checkpointRetentionPolicy,
                isExactlyOnce,
                isUnalignedCheckpointsEnabled,
                alignedCheckpointTimeout,
                tolerableCheckpointFailureNumber,
                checkpointIdOfIgnoredInFlightData,
                enableCheckpointsAfterTasksFinish,
                recoverOutputOnDownstreamTask,
                createDirectoriesOnJobStart,
                regionalCheckpointEnabled,
                regionalMaxFailureRatio,
                regionalMaxConsecutiveFailures);
    }

    @Override
    public String toString() {
        return "JobCheckpointingConfiguration{"
                + "checkpointInterval="
                + checkpointInterval
                + ", checkpointTimeout="
                + checkpointTimeout
                + ", minPauseBetweenCheckpoints="
                + minPauseBetweenCheckpoints
                + ", maxConcurrentCheckpoints="
                + maxConcurrentCheckpoints
                + ", checkpointRetentionPolicy="
                + checkpointRetentionPolicy
                + ", isExactlyOnce="
                + isExactlyOnce
                + ", isUnalignedCheckpoint="
                + isUnalignedCheckpointsEnabled
                + ", alignedCheckpointTimeout="
                + alignedCheckpointTimeout
                + ", tolerableCheckpointFailureNumber="
                + tolerableCheckpointFailureNumber
                + ", checkpointIdOfIgnoredInFlightData="
                + checkpointIdOfIgnoredInFlightData
                + ", enableCheckpointsAfterTasksFinish="
                + enableCheckpointsAfterTasksFinish
                + ", recoverOutputOnDownstreamTask="
                + recoverOutputOnDownstreamTask
                + ", createDirectoriesOnJobStart="
                + createDirectoriesOnJobStart
                + ", regionalCheckpointEnabled="
                + regionalCheckpointEnabled
                + ", regionalMaxFailureRatio="
                + regionalMaxFailureRatio
                + ", regionalMaxConsecutiveFailures="
                + regionalMaxConsecutiveFailures
                + '}';
    }

    public static CheckpointCoordinatorConfigurationBuilder builder() {
        return new CheckpointCoordinatorConfigurationBuilder();
    }

    public long getInitialTriggeringDelay() {
        return pauseSourcesUntilFirstCheckpoint
                // if sources a waiting for a checkpoint then trigger a checkpoint ASAP (not waiting
                // for checkpoint interval) to unblock them; however, we still need to:
                // 1. honor the min pause between checkpoints
                // 2. avoid checkpointing all the jobs on this JM simultaneously (hence *2)
                // 3. account for 0 configured min pause (hence +1)
                ? ThreadLocalRandom.current()
                        .nextLong(minPauseBetweenCheckpoints, minPauseBetweenCheckpoints * 2 + 1)
                // otherwise, we can delay the first checkpoint by checkpoint interval
                // additionally, increase the upper bound by 1 to avoid equal lower/upper bounds -
                // unless it might cause an overflow
                : ThreadLocalRandom.current()
                        .nextLong(
                                minPauseBetweenCheckpoints,
                                checkpointInterval
                                        + (checkpointInterval == Long.MAX_VALUE ? 0L : 1L));
    }

    /** {@link CheckpointCoordinatorConfiguration} builder. */
    public static class CheckpointCoordinatorConfigurationBuilder {
        private long checkpointInterval = MINIMAL_CHECKPOINT_TIME;
        private long checkpointIntervalDuringBacklog = MINIMAL_CHECKPOINT_TIME;
        private long checkpointTimeout = MINIMAL_CHECKPOINT_TIME;
        private long minPauseBetweenCheckpoints;
        private int maxConcurrentCheckpoints = 1;
        private CheckpointRetentionPolicy checkpointRetentionPolicy =
                CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION;
        private boolean isExactlyOnce = true;
        private int tolerableCheckpointFailureNumber;
        private boolean isUnalignedCheckpointsEnabled;
        private long alignedCheckpointTimeout = 0;
        private long checkpointIdOfIgnoredInFlightData;
        private boolean enableCheckpointsAfterTasksFinish;
        private boolean recoverOutputOnDownstreamTask;
        private boolean pauseSourcesUntilFirstCheckpoint;
        private boolean createDirectoriesOnJobStart = true;
        private boolean regionalCheckpointEnabled =
                CheckpointingOptions.REGIONAL_CHECKPOINT_ENABLED.defaultValue();
        private double regionalMaxFailureRatio =
                CheckpointingOptions.REGIONAL_CHECKPOINT_MAX_FAILURE_RATIO.defaultValue();
        private int regionalMaxConsecutiveFailures =
                CheckpointingOptions.REGIONAL_CHECKPOINT_MAX_CONSECUTIVE_FAILURES.defaultValue();

        public CheckpointCoordinatorConfiguration build() {
            return new CheckpointCoordinatorConfiguration(
                    checkpointInterval,
                    checkpointIntervalDuringBacklog,
                    checkpointTimeout,
                    minPauseBetweenCheckpoints,
                    maxConcurrentCheckpoints,
                    checkpointRetentionPolicy,
                    isExactlyOnce,
                    tolerableCheckpointFailureNumber,
                    isUnalignedCheckpointsEnabled,
                    alignedCheckpointTimeout,
                    checkpointIdOfIgnoredInFlightData,
                    enableCheckpointsAfterTasksFinish,
                    recoverOutputOnDownstreamTask,
                    pauseSourcesUntilFirstCheckpoint,
                    createDirectoriesOnJobStart,
                    regionalCheckpointEnabled,
                    regionalMaxFailureRatio,
                    regionalMaxConsecutiveFailures);
        }

        public CheckpointCoordinatorConfigurationBuilder setCheckpointInterval(
                long checkpointInterval) {
            this.checkpointInterval = checkpointInterval;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setCheckpointIntervalDuringBacklog(
                long checkpointIntervalDuringBacklog) {
            this.checkpointIntervalDuringBacklog = checkpointIntervalDuringBacklog;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setCheckpointTimeout(
                long checkpointTimeout) {
            this.checkpointTimeout = checkpointTimeout;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setMinPauseBetweenCheckpoints(
                long minPauseBetweenCheckpoints) {
            this.minPauseBetweenCheckpoints = minPauseBetweenCheckpoints;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setMaxConcurrentCheckpoints(
                int maxConcurrentCheckpoints) {
            this.maxConcurrentCheckpoints = maxConcurrentCheckpoints;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setCheckpointRetentionPolicy(
                CheckpointRetentionPolicy checkpointRetentionPolicy) {
            this.checkpointRetentionPolicy = checkpointRetentionPolicy;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setExactlyOnce(boolean exactlyOnce) {
            isExactlyOnce = exactlyOnce;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setTolerableCheckpointFailureNumber(
                int tolerableCheckpointFailureNumber) {
            this.tolerableCheckpointFailureNumber = tolerableCheckpointFailureNumber;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setUnalignedCheckpointsEnabled(
                boolean unalignedCheckpointsEnabled) {
            isUnalignedCheckpointsEnabled = unalignedCheckpointsEnabled;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setAlignedCheckpointTimeout(
                long alignedCheckpointTimeout) {
            this.alignedCheckpointTimeout = alignedCheckpointTimeout;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setCheckpointIdOfIgnoredInFlightData(
                long checkpointIdOfIgnoredInFlightData) {
            this.checkpointIdOfIgnoredInFlightData = checkpointIdOfIgnoredInFlightData;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setEnableCheckpointsAfterTasksFinish(
                boolean enableCheckpointsAfterTasksFinish) {
            this.enableCheckpointsAfterTasksFinish = enableCheckpointsAfterTasksFinish;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setPauseSourcesUntilFirstCheckpoint(
                boolean pauseSourcesUntilFirstCheckpoint1) {
            pauseSourcesUntilFirstCheckpoint = pauseSourcesUntilFirstCheckpoint1;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setRecoverOutputOnDownstreamTask(
                boolean recoverOutputOnDownstreamTask) {
            this.recoverOutputOnDownstreamTask = recoverOutputOnDownstreamTask;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setCreateDirectoriesOnJobStart(
                boolean createDirectoriesOnJobStart) {
            this.createDirectoriesOnJobStart = createDirectoriesOnJobStart;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setRegionalCheckpointEnabled(
                boolean regionalCheckpointEnabled) {
            this.regionalCheckpointEnabled = regionalCheckpointEnabled;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setRegionalMaxFailureRatio(
                double regionalMaxFailureRatio) {
            this.regionalMaxFailureRatio = regionalMaxFailureRatio;
            return this;
        }

        public CheckpointCoordinatorConfigurationBuilder setRegionalMaxConsecutiveFailures(
                int regionalMaxConsecutiveFailures) {
            this.regionalMaxConsecutiveFailures = regionalMaxConsecutiveFailures;
            return this;
        }
    }
}
