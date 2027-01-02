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

package org.apache.flink.streaming.util.python;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.Mail;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the Java bridge used by the PyFlink process function test harness. */
class PythonOperatorTestHarnessBridgeTest {

    @TempDir Path tempDir;

    @Test
    void processesPythonInputWithTheDeclaredJavaTypeAndTimestamp() throws Exception {
        Path input = tempDir.resolve("elements");
        // PickleSerializer frames each pickle with a big-endian four-byte length.
        // This is the protocol 3 pickle of the Python integer 7.
        Files.write(input, new byte[] {0, 0, 0, 5, (byte) 0x80, 3, 'K', 7, '.'});

        ProcessFunction<Long, Long> function =
                new ProcessFunction<Long, Long>() {
                    @Override
                    public void processElement(Long value, Context ctx, Collector<Long> out) {
                        out.collect(value + 1);
                    }
                };
        try (OneInputStreamOperatorTestHarness<Long, Long> harness =
                PythonOperatorTestHarnessBridge.oneInput(
                        new ProcessOperator<>(function), LongSerializer.INSTANCE)) {
            harness.setup(LongSerializer.INSTANCE);
            harness.open();

            AtomicBoolean mailRan = new AtomicBoolean();
            harness.getTaskMailbox().put(new Mail(() -> mailRan.set(true), 0, "Test mail"));
            PythonOperatorTestHarnessBridge.processElements(
                    harness, input.toString(), Types.LONG, new long[] {1L << 40});

            assertThat(harness.extractOutputStreamRecords())
                    .containsExactly(new StreamRecord<>(8L, 1L << 40));
            assertThat(mailRan).isTrue();
        }
    }
}
