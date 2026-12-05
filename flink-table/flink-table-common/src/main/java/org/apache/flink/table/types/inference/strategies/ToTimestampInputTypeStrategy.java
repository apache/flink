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
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.ArgumentTypeStrategy;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.ConstantArgumentCount;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.Signature.Argument;
import org.apache.flink.table.types.logical.LogicalTypeFamily;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.apache.flink.table.types.inference.InputTypeStrategies.logical;

/**
 * Input type strategy for {@link BuiltInFunctionDefinitions#TO_TIMESTAMP}.
 *
 * <p>Takes a string and an optional format pattern. A literal pattern is validated at planning
 * time, so a malformed pattern fails before the first record. A pattern that is not a literal is
 * left to runtime.
 */
@Internal
public class ToTimestampInputTypeStrategy implements InputTypeStrategy {

    private static final int PATTERN_ARG = 1;

    private static final ArgumentTypeStrategy CHARACTER_STRING_FAMILY_ARG =
            logical(LogicalTypeFamily.CHARACTER_STRING);

    @Override
    public ArgumentCount getArgumentCount() {
        return ConstantArgumentCount.between(1, 2);
    }

    @Override
    public Optional<List<DataType>> inferInputTypes(
            final CallContext callContext, final boolean throwOnFailure) {
        final int argumentCount = callContext.getArgumentDataTypes().size();
        final List<DataType> result = new ArrayList<>(argumentCount);
        for (int pos = 0; pos < argumentCount; pos++) {
            final Optional<DataType> argument =
                    CHARACTER_STRING_FAMILY_ARG.inferArgumentType(callContext, pos, throwOnFailure);
            if (argument.isEmpty()) {
                return Optional.empty();
            }
            result.add(argument.get());
        }
        if (argumentCount > PATTERN_ARG
                && !StrategyUtils.validateLiteralDateTimePattern(
                        callContext, PATTERN_ARG, "TIMESTAMP", throwOnFailure)) {
            return Optional.empty();
        }
        return Optional.of(result);
    }

    @Override
    public List<Signature> getExpectedSignatures(final FunctionDefinition definition) {
        return List.of(
                Signature.of(Argument.ofGroup(LogicalTypeFamily.CHARACTER_STRING)),
                Signature.of(
                        Argument.ofGroup(LogicalTypeFamily.CHARACTER_STRING),
                        Argument.ofGroup("pattern", LogicalTypeFamily.CHARACTER_STRING)));
    }
}
