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
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.utils.SimplePath;

import java.util.List;
import java.util.Optional;

/**
 * Input strategy for a VARIANT function with a path argument, such as {@code VARIANT_GET(variant,
 * path)}. It accepts the given signatures and checks the path.
 *
 * <p>A literal path must be a {@link SimplePath}, so a malformed one fails at planning time. A path
 * that is not a literal is parsed when the function runs.
 */
@Internal
public final class VariantPathInputTypeStrategy implements InputTypeStrategy {

    private final InputTypeStrategy signatures;

    private final int pathPos;

    /**
     * @param signatures the accepted signatures, each with a path at {@code pathPos}
     * @param pathPos the position of the path in the call
     */
    public VariantPathInputTypeStrategy(final InputTypeStrategy signatures, final int pathPos) {
        this.signatures = signatures;
        this.pathPos = pathPos;
    }

    @Override
    public ArgumentCount getArgumentCount() {
        return signatures.getArgumentCount();
    }

    @Override
    public Optional<List<DataType>> inferInputTypes(
            final CallContext callContext, final boolean throwOnFailure) {
        final Optional<List<DataType>> inferredDataTypes =
                signatures.inferInputTypes(callContext, throwOnFailure);
        if (inferredDataTypes.isEmpty() || !callContext.isArgumentLiteral(pathPos)) {
            return inferredDataTypes;
        }
        final Optional<String> path = callContext.getArgumentValue(pathPos, String.class);
        if (path.isPresent()) {
            try {
                SimplePath.parse(path.get());
            } catch (ValidationException e) {
                return callContext.fail(throwOnFailure, e.getMessage());
            }
        }
        return inferredDataTypes;
    }

    @Override
    public List<Signature> getExpectedSignatures(final FunctionDefinition definition) {
        return signatures.getExpectedSignatures(definition);
    }
}
