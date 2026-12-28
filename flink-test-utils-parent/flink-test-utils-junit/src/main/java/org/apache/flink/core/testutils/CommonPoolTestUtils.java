/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.core.testutils;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

/** Test utilities for the common {@link ForkJoinPool}. */
public final class CommonPoolTestUtils {

    private CommonPoolTestUtils() {}

    /** Blocks every common pool worker until the returned latch is triggered. */
    public static OneShotLatch blockCommonPool() throws InterruptedException {
        final int workers = ForkJoinPool.getCommonPoolParallelism();
        final CountDownLatch workersBlocked = new CountDownLatch(workers);
        final OneShotLatch releaseWorkers = new OneShotLatch();
        for (int i = 0; i < workers; i++) {
            ForkJoinPool.commonPool()
                    .execute(
                            () -> {
                                workersBlocked.countDown();
                                releaseWorkers.awaitQuietly();
                            });
        }
        try {
            if (!workersBlocked.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Common pool workers did not block in time");
            }
        } catch (Throwable t) {
            releaseWorkers.trigger();
            throw t;
        }
        return releaseWorkers;
    }
}
