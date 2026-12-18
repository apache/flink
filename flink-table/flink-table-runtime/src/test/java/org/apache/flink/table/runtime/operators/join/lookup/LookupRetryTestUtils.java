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

package org.apache.flink.table.runtime.operators.join.lookup;

import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.table.data.RowData;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/** Test utilities for controlling async lookup completions and retry timers. */
public final class LookupRetryTestUtils {

    private LookupRetryTestUtils() {}

    /** Runs the delegator's whenCompleteAsync callback on the executor controlled by the test. */
    public static CompletableFuture<Collection<RowData>> newLookupFuture(Executor executor) {
        return new CompletableFuture<>() {
            @Override
            public Executor defaultExecutor() {
                return executor;
            }
        };
    }

    public static void setProcessingTimeService(
            RetryableAsyncLookupFunctionDelegator delegator,
            ProcessingTimeService processingTimeService) {
        delegator.setProcessingTimeService(processingTimeService);
    }
}
