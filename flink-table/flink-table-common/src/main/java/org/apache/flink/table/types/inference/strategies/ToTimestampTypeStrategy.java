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

package org.apache.flink.table.types.inference.strategies;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.TypeStrategy;

import java.util.Optional;

/**
 * Type strategy of {@link BuiltInFunctionDefinitions#TO_TIMESTAMP}.
 *
 * <p>Returns {@code TIMESTAMP(3)} for one argument. With a literal format, the precision is the
 * longest run of 'S' outside quoted sections, clamped to [3, 9]. Any other format gives {@code
 * TIMESTAMP(3)}. The result is always nullable, because a string that can't be parsed gives NULL.
 */
@Internal
public class ToTimestampTypeStrategy implements TypeStrategy {

    private static final int DEFAULT_PRECISION = 3;

    private static final int FORMAT_ARG = 1;

    @Override
    public Optional<DataType> inferType(final CallContext callContext) {
        final int precision =
                callContext.getArgumentDataTypes().size() > FORMAT_ARG
                        ? StrategyUtils.inferPrecisionFromFormatLiteral(
                                callContext, FORMAT_ARG, DEFAULT_PRECISION)
                        : DEFAULT_PRECISION;
        return Optional.of(DataTypes.TIMESTAMP(precision).nullable());
    }
}
