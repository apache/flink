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

package org.apache.flink.table.runtime.functions.scalar;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;

import javax.annotation.Nullable;

import java.time.DateTimeException;

import static org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision;
import static org.apache.flink.table.utils.DateTimeUtils.parseTimestampData;

/**
 * Implementation of {@link BuiltInFunctionDefinitions#TO_TIMESTAMP}.
 *
 * <p>Parses with the precision of the declared output type, which is fixed at planning time. A
 * format that is only known per row can't change it. Returns NULL if an argument is NULL or the
 * string can't be parsed.
 */
@Internal
public class ToTimestampFunction extends BuiltInScalarFunction {

    private final int precision;

    public ToTimestampFunction(final SpecializedContext context) {
        super(BuiltInFunctionDefinitions.TO_TIMESTAMP, context);
        this.precision = getPrecision(getOutputDataType().getLogicalType());
    }

    public @Nullable TimestampData eval(final @Nullable StringData timestamp) {
        if (timestamp == null) {
            return null;
        }
        try {
            return parseTimestampData(timestamp.toString(), precision);
        } catch (DateTimeException e) {
            return null;
        }
    }

    public @Nullable TimestampData eval(
            final @Nullable StringData timestamp, final @Nullable StringData format) {
        if (timestamp == null || format == null) {
            return null;
        }
        try {
            return parseTimestampData(timestamp.toString(), format.toString(), precision);
        } catch (DateTimeException e) {
            return null;
        }
    }
}
