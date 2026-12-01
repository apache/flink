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

package org.apache.flink.runtime.operators.coordination;

import org.apache.flink.core.testutils.CheckedThread;
import org.apache.flink.core.testutils.OneShotLatch;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.apache.flink.runtime.testutils.CommonTestUtils.waitUntilCondition;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CoordinatorStoreImpl}. */
class CoordinatorStoreImplTest {

    @Test
    void testApplyOnAbsentKeyDoesNotInsertEntry() {
        CoordinatorStoreImpl store = new CoordinatorStoreImpl();

        Object result = store.apply("missing", value -> value == null ? "absent" : "present");

        assertThat(result).isEqualTo("absent");
        assertThat(store.containsKey("missing")).isFalse();
    }

    @Test
    void testApplyWaitsForConcurrentComputeIfPresent() throws Exception {
        CoordinatorStoreImpl store = new CoordinatorStoreImpl();
        store.putIfAbsent("k", new StringBuilder("a"));
        Function<Object, Integer> lengthOf = value -> ((StringBuilder) value).length();
        assertThat(store.apply("k", lengthOf)).isOne();

        OneShotLatch inRemapping = new OneShotLatch();
        OneShotLatch release = new OneShotLatch();
        CheckedThread writer =
                new CheckedThread() {
                    @Override
                    public void go() {
                        store.computeIfPresent(
                                "k",
                                (key, value) -> {
                                    StringBuilder builder = (StringBuilder) value;
                                    builder.setLength(0);
                                    inRemapping.trigger();
                                    release.awaitQuietly();
                                    return builder.append('a');
                                });
                    }
                };
        AtomicInteger observedLength = new AtomicInteger(-1);
        CheckedThread reader =
                new CheckedThread() {
                    @Override
                    public void go() {
                        observedLength.set(store.apply("k", lengthOf));
                    }
                };

        writer.start();
        inRemapping.await();
        reader.start();
        // without the lock the reader sees the value mid-update
        waitUntilCondition(
                () ->
                        reader.getState() == Thread.State.BLOCKED
                                || reader.getState() == Thread.State.TERMINATED);
        release.trigger();
        writer.sync();
        reader.sync();

        assertThat(observedLength).hasValue(1);
    }
}
