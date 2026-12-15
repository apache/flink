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

import org.apache.flink.testutils.logging.LoggerAuditingExtension;
import org.apache.flink.util.concurrent.ManuallyTriggeredScheduledExecutor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.event.Level;

import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CommonPoolStallDetector}. */
class CommonPoolStallDetectorTest {

    @RegisterExtension
    final LoggerAuditingExtension logger =
            new LoggerAuditingExtension(CommonPoolStallDetector.class, Level.WARN);

    private final ManuallyTriggeredScheduledExecutor executor =
            new ManuallyTriggeredScheduledExecutor();
    private final TestingForkJoinPool pool = new TestingForkJoinPool();

    @AfterEach
    void shutdownPool() {
        pool.shutdown();
    }

    @Test
    void warnsOnlyAfterFiveConsecutiveSamplesDespiteConcurrentTimeouts() {
        final CommonPoolStallDetector detector = stalledPool("17.0.15+6");
        detector.onRegistrationTimeout();

        for (int i = 0; i < 4; i++) {
            detector.onRegistrationTimeout();
            assertThat(logger.getMessages()).isEmpty();
            assertThat(executor.getActiveScheduledTasks())
                    .singleElement()
                    .satisfies(
                            task ->
                                    assertThat(task.getDelay(TimeUnit.MILLISECONDS))
                                            .isEqualTo(TimeUnit.MINUTES.toMillis(5)));
            executor.triggerNonPeriodicScheduledTask();
        }

        assertThat(executor.getActiveScheduledTasks()).isEmpty();
        assertThat(logger.getMessages())
                .singleElement()
                .asString()
                .contains(
                        "ForkJoinPool.commonPool()",
                        "parallelism=2",
                        "size=0",
                        "active=32769",
                        "running=0",
                        "queuedSubmissions=2587",
                        "17.0.15+6",
                        "17.0.17",
                        "JDK-8351935");
    }

    @ParameterizedTest
    @CsvSource({
        "0, 0, 0, 0",
        "0, 0, 0, 1",
        "2, 2, 2, 10",
        "0, 32769, 0, 0",
        "1, 32769, 0, 1",
        "0, 32769, 1, 1"
    })
    void ignoresInconclusiveSamples(int size, int active, int running, int queued) {
        pool.size = size;
        pool.active = active;
        pool.running = running;
        pool.queued = queued;

        new CommonPoolStallDetector(executor, pool, Runtime.Version.parse("17.0.15"))
                .onRegistrationTimeout();

        assertThat(executor.getActiveScheduledTasks()).isEmpty();
        assertThat(logger.getMessages()).isEmpty();
    }

    @Test
    void recoveryStopsSamplingAndResetsTheCount() {
        final CommonPoolStallDetector detector = stalledPool("17.0.15");
        detector.onRegistrationTimeout();
        pool.queued = 0;
        executor.triggerNonPeriodicScheduledTask();
        assertThat(executor.getActiveScheduledTasks()).isEmpty();

        pool.queued = 10;
        detector.onRegistrationTimeout();
        for (int i = 0; i < 3; i++) {
            executor.triggerNonPeriodicScheduledTask();
        }
        assertThat(logger.getMessages()).isEmpty();
        executor.triggerNonPeriodicScheduledTask();
        assertThat(logger.getMessages()).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"17.0.17+10", "17.0.18", "21.0.5"})
    void omitsUpgradeAdviceOnOtherJdks(String version) {
        stalledPool(version).onRegistrationTimeout();
        executor.triggerNonPeriodicScheduledTasksWithRecursion();
        assertThat(logger.getMessages())
                .singleElement()
                .asString()
                .contains(version)
                .doesNotContain("upgrade", "JDK-8351935");
    }

    private CommonPoolStallDetector stalledPool(String version) {
        pool.active = 32769;
        pool.queued = 2587;
        return new CommonPoolStallDetector(executor, pool, Runtime.Version.parse(version));
    }

    /** Exposes deterministic counter values without submitting work to the JVM's shared pool. */
    private static final class TestingForkJoinPool extends ForkJoinPool {
        private int size;
        private int active;
        private int running;
        private int queued;

        private TestingForkJoinPool() {
            super(2);
        }

        @Override
        public int getPoolSize() {
            return size;
        }

        @Override
        public int getActiveThreadCount() {
            return active;
        }

        @Override
        public int getRunningThreadCount() {
            return running;
        }

        @Override
        public int getQueuedSubmissionCount() {
            return queued;
        }
    }
}
