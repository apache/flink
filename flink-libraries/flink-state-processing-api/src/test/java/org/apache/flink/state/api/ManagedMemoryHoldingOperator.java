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

package org.apache.flink.state.api;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Reserves the share of the slot's managed memory assigned to it for its whole lifetime, like the
 * operators that sort or hash in managed memory do.
 *
 * <p>The transformation of the operator must declare the {@link ManagedMemoryUseCase#OPERATOR} use
 * case, otherwise the operator is not assigned any managed memory.
 *
 * <p>Downstream operators that allocate managed memory while they are initialized, like the nested
 * state backend of a state writer, must do so while this operator holds its share. Such a test
 * registers the number of operators it waits for with {@link #expectOpenings(String, int)}, each of
 * them calls {@link #reportOpened(String)} once it has allocated, and the operator keeps its memory
 * until all of them have. The MiniCluster of the test runs in the same JVM, so the registry is
 * static.
 */
class ManagedMemoryHoldingOperator<T> extends AbstractStreamOperator<T>
        implements OneInputStreamOperator<T, T> {

    private static final long serialVersionUID = 1L;

    private static final int DECLARED_WEIGHT_MEBI_BYTES = 64;

    private static final Duration OPENINGS_TIMEOUT = Duration.ofSeconds(60);

    private static final ConcurrentMap<String, CountDownLatch> OPENINGS = new ConcurrentHashMap<>();

    @Nullable private final String openingsKey;

    private ManagedMemoryHoldingOperator(@Nullable String openingsKey) {
        this.openingsKey = openingsKey;
    }

    /** Appends an operator that holds its memory until the end of its input. */
    static <T> DataStream<T> hold(DataStream<T> input, TypeInformation<T> type) {
        return hold(input, type, null);
    }

    /**
     * Appends an operator that holds its memory until the operators counted under {@code
     * openingsKey} have all reported that they are opened.
     */
    static <T> DataStream<T> hold(
            DataStream<T> input, TypeInformation<T> type, @Nullable String openingsKey) {
        final DataStream<T> held =
                input.transform(
                        "memory-holder", type, new ManagedMemoryHoldingOperator<>(openingsKey));
        held.getTransformation()
                .declareManagedMemoryUseCaseAtOperatorScope(
                        ManagedMemoryUseCase.OPERATOR, DECLARED_WEIGHT_MEBI_BYTES);
        return held;
    }

    /** Registers that {@code count} operators will call {@link #reportOpened(String)}. */
    static void expectOpenings(String openingsKey, int count) {
        OPENINGS.put(openingsKey, new CountDownLatch(count));
    }

    static void reportOpened(String openingsKey) {
        getOpenings(openingsKey).countDown();
    }

    static void forget(String openingsKey) {
        OPENINGS.remove(openingsKey);
    }

    private static CountDownLatch getOpenings(String openingsKey) {
        final CountDownLatch openings = OPENINGS.get(openingsKey);
        Preconditions.checkState(
                openings != null, "No openings are expected under the key '%s'.", openingsKey);
        return openings;
    }

    @Override
    public void open() throws Exception {
        super.open();
        final Environment environment = getContainingTask().getEnvironment();
        final long bytes =
                environment
                        .getMemoryManager()
                        .computeMemorySize(
                                getRuntimeContext()
                                        .getManagedMemoryFractionOfSlot(
                                                ManagedMemoryUseCase.OPERATOR));
        environment.getMemoryManager().reserveMemory(this, bytes);
    }

    @Override
    public void processElement(StreamRecord<T> element) throws Exception {
        output.collect(element);
    }

    @Override
    public void finish() throws Exception {
        if (openingsKey != null) {
            awaitOpenings(openingsKey);
        }
        super.finish();
    }

    private static void awaitOpenings(String openingsKey) throws InterruptedException {
        final CountDownLatch openings = getOpenings(openingsKey);
        if (!openings.await(OPENINGS_TIMEOUT.getSeconds(), TimeUnit.SECONDS)) {
            throw new IllegalStateException(
                    "The memory holder waited "
                            + OPENINGS_TIMEOUT.getSeconds()
                            + " seconds for the downstream operators to open, but "
                            + openings.getCount()
                            + " did not report that they are opened.");
        }
    }

    @Override
    public void close() throws Exception {
        getContainingTask().getEnvironment().getMemoryManager().releaseAllMemory(this);
        super.close();
    }
}
