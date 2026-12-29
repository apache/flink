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

import org.apache.flink.api.common.python.PythonBridgeUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.typeinfo.python.PickledByteArrayTypeInfo;
import org.apache.flink.streaming.api.utils.PythonTypeUtils;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.Mail;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import java.util.List;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Py4J entry points for driving Flink's one-input operator test harness from Python. */
public final class PythonOperatorTestHarnessBridge {

    private PythonOperatorTestHarnessBridge() {}

    public static <IN, OUT> OneInputStreamOperatorTestHarness<IN, OUT> oneInput(
            OneInputStreamOperator<IN, OUT> operator, TypeSerializer<IN> serializer)
            throws Exception {
        return new OneInputStreamOperatorTestHarness<>(operator, serializer);
    }

    /**
     * Reads input as a collection source would, keeping converted values on the JVM so Py4J cannot
     * change their types when submitting records to the operator.
     */
    public static <IN> void processElements(
            OneInputStreamOperatorTestHarness<IN, ?> harness,
            String path,
            TypeInformation<IN> inputType,
            long[] timestamps)
            throws Exception {
        List<?> inputs =
                inputType instanceof PickledByteArrayTypeInfo
                        ? PythonBridgeUtils.readPickledBytes(path)
                        : PythonBridgeUtils.readPythonObjects(path);
        checkArgument(inputs.size() == timestamps.length, "Each input requires a timestamp.");
        Function<Object, Object> convert =
                PythonTypeUtils.converter(inputType, harness.getExecutionConfig());
        Class<IN> inputClass = inputType.getTypeClass();
        for (int i = 0; i < timestamps.length; i++) {
            harness.processElement(inputClass.cast(convert.apply(inputs.get(i))), timestamps[i]);
            drainMailbox(harness);
        }
    }

    public static Object getPickledRecordValue(StreamRecord<?> record, TypeInformation<?> type)
            throws Exception {
        return PythonBridgeUtils.getPickledBytesFromJavaObject(record.getValue(), type);
    }

    /** Runs work that the stream task would execute in its mailbox loop. */
    public static void drainMailbox(AbstractStreamOperatorTestHarness<?> harness) throws Exception {
        for (Mail mail : harness.getTaskMailbox().drain()) {
            mail.run();
        }
    }
}
