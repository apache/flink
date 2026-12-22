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

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.state.api.functions.KeyedStateBootstrapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.util.AbstractID;
import org.apache.flink.util.ExceptionUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests that a failure inside the nested bootstrap task fails the job instead of being lost. */
class SavepointWriterFailureITCase extends AbstractTestBase {

    private static final String FAILURE_MESSAGE = "bootstrap function failed on purpose";

    private static final String ERROR_MESSAGE = "bootstrap function threw an error on purpose";

    @Test
    void testFailureInBootstrapFunctionFailsTheJob() throws Exception {
        assertBootstrapFailureFailsTheJob(
                Arrays.asList(1, 2, 3), new IllegalStateException(FAILURE_MESSAGE));
    }

    /**
     * An {@link Error} is not an {@link Exception}: without recording it, the nested task thread
     * dies silently and the job ends with a savepoint that holds no state.
     */
    @Test
    @Timeout(60)
    void testErrorInBootstrapFunctionFailsTheJob() throws Exception {
        assertBootstrapFailureFailsTheJob(
                Arrays.asList(1, 2, 3), new AssertionError(ERROR_MESSAGE));
    }

    /**
     * More records than the hand-off queue of the runner holds: without a failure check the runner
     * blocks forever on a nested task thread that is already dead.
     */
    @Test
    @Timeout(60)
    void testFailureWithMoreRecordsThanTheQueueHoldsFailsTheJob() throws Exception {
        assertBootstrapFailureFailsTheJob(
                moreRecordsThanTheQueueHolds(), new IllegalStateException(FAILURE_MESSAGE));
    }

    /** The queue variant of {@link #testErrorInBootstrapFunctionFailsTheJob()}: it would hang. */
    @Test
    @Timeout(60)
    void testErrorWithMoreRecordsThanTheQueueHoldsFailsTheJob() throws Exception {
        assertBootstrapFailureFailsTheJob(
                moreRecordsThanTheQueueHolds(), new AssertionError(ERROR_MESSAGE));
    }

    private static List<Integer> moreRecordsThanTheQueueHolds() {
        return IntStream.range(0, 1_000).boxed().collect(Collectors.toList());
    }

    private void assertBootstrapFailureFailsTheJob(List<Integer> records, Throwable failure)
            throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        final StateBootstrapTransformation<Integer> transformation =
                OperatorTransformation.bootstrapWith(env.fromData(records), 1L)
                        .keyBy(value -> value)
                        .transform(new FailingBootstrapFunction(failure));

        SavepointWriter.newSavepoint(env, new HashMapStateBackend(), 1L, 128)
                .withOperator(OperatorIdentifier.forUid("failing-operator"), transformation)
                .write(getTempDirPath(new AbstractID().toHexString()));

        assertThatThrownBy(() -> env.execute("Bootstrap"))
                .hasRootCauseInstanceOf(failure.getClass())
                .hasRootCauseMessage(failure.getMessage());
    }

    /** A bootstrap function that fails while the nested bootstrap task opens it. */
    private static class FailingBootstrapFunction
            extends KeyedStateBootstrapFunction<Integer, Integer> {

        private final Throwable failure;

        private FailingBootstrapFunction(Throwable failure) {
            this.failure = failure;
        }

        @Override
        public void open(OpenContext openContext) {
            ExceptionUtils.rethrow(failure);
        }

        @Override
        public void processElement(Integer value, Context ctx) {}
    }
}
