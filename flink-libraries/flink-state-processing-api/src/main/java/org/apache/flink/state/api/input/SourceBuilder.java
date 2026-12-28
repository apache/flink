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

package org.apache.flink.state.api.input;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.lib.InputFormatSource;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.state.api.runtime.StateBackendManagedMemory;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import javax.annotation.Nullable;

/** A utility for constructing {@link InputFormat} based sources that are marked as BOUNDED. */
@Internal
public final class SourceBuilder {

    public static final String SOURCE_NAME = "Custom Source";

    private SourceBuilder() {}

    /**
     * Creates a new source that is bounded.
     *
     * @param env The stream execution environment.
     * @param inputFormat The input source to consume.
     * @param typeInfo The type of the output.
     * @param <OUT> The output type.
     * @return A source that is bounded.
     */
    public static <OUT> DataStreamSource<OUT> fromFormat(
            StreamExecutionEnvironment env,
            InputFormat<OUT, ?> inputFormat,
            TypeInformation<OUT> typeInfo) {
        InputFormatSource<OUT> source = new InputFormatSource<>(Boundedness.BOUNDED, inputFormat);

        env.clean(source);

        return new DataStreamSource<>(
                env, source, WatermarkStrategy.noWatermarks(), typeInfo, SOURCE_NAME);
    }

    /**
     * Creates a new bounded source that reads keyed state, and declares its need for managed memory
     * if the state backend uses it, so that the managed memory of the slot is split between the
     * source and the other operators instead of the source requesting all of it. For a reader the
     * configuration of the job and of its state backend are both the one of the environment.
     *
     * @param env The stream execution environment.
     * @param inputFormat The input source to consume.
     * @param typeInfo The type of the output.
     * @param stateBackend The state backend the source reads with, or null to use the one of the
     *     configuration of the environment.
     * @param <OUT> The output type.
     * @return A source that is bounded.
     */
    public static <OUT> DataStreamSource<OUT> fromKeyedStateFormat(
            StreamExecutionEnvironment env,
            InputFormat<OUT, ?> inputFormat,
            TypeInformation<OUT> typeInfo,
            @Nullable StateBackend stateBackend) {
        final DataStreamSource<OUT> source = fromFormat(env, inputFormat, typeInfo);
        StateBackendManagedMemory.declare(
                source.getTransformation(),
                env.getConfiguration(),
                env.getConfiguration(),
                stateBackend);
        return source;
    }
}
