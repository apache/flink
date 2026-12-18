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

package org.apache.flink.runtime.resourcemanager.active;

import org.apache.flink.util.concurrent.ScheduledExecutor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

/**
 * Checks for inconsistent common pool counters after a worker registration timeout. All checks run
 * on the resource manager's main thread, independently of the pool being diagnosed.
 */
final class CommonPoolStallDetector {
    private static final Logger LOG = LoggerFactory.getLogger(CommonPoolStallDetector.class);

    private static final int REQUIRED_SAMPLES = 5;
    private static final Duration SAMPLE_INTERVAL = Duration.ofMinutes(5);

    private final ScheduledExecutor mainThreadExecutor;
    private final ForkJoinPool pool;
    private final Runtime.Version javaVersion;

    private int consecutiveStalls;

    CommonPoolStallDetector(
            ScheduledExecutor mainThreadExecutor, ForkJoinPool pool, Runtime.Version javaVersion) {
        this.mainThreadExecutor = mainThreadExecutor;
        this.pool = pool;
        this.javaVersion = javaVersion;
    }

    void onRegistrationTimeout() {
        // Timeouts of other workers must not advance or restart an ongoing check.
        if (consecutiveStalls == 0) {
            checkPool();
        }
    }

    private void checkPool() {
        // These are estimates read separately. Require repeated evidence of active threads
        // in an empty pool with outstanding work before reporting a possible stall.
        final int size = pool.getPoolSize();
        final int active = pool.getActiveThreadCount();
        final int running = pool.getRunningThreadCount();
        final int queued = pool.getQueuedSubmissionCount();
        if (size != 0 || active <= 0 || running != 0 || queued == 0) {
            consecutiveStalls = 0;
            return;
        }

        if (++consecutiveStalls < REQUIRED_SAMPLES) {
            mainThreadExecutor.schedule(
                    this::checkPool, SAMPLE_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
            return;
        }

        consecutiveStalls = 0;
        final String advice =
                javaVersion.feature() == 17 && javaVersion.update() < 17
                        ? " This may indicate a ForkJoinPool counter error (JDK-8351935)."
                                + " Upgrade to JDK 17.0.17 or a newer supported JDK 17 update containing the fix."
                        : "";
        LOG.warn(
                "After a TaskManager registration timeout, the JobManager ForkJoinPool.commonPool()"
                        + " appeared stalled in {} consecutive samples (parallelism={}, size={}, active={},"
                        + " running={}, queuedSubmissions={}, JDK={}). No workers are available to process queued submissions.{}",
                REQUIRED_SAMPLES,
                pool.getParallelism(),
                size,
                active,
                running,
                queued,
                javaVersion,
                advice);
    }
}
