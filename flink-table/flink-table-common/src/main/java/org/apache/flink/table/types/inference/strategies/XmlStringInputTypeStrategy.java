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
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.utils.XmlNames;

import java.util.List;
import java.util.Optional;

import static org.apache.flink.table.types.inference.InputTypeStrategies.LITERAL;
import static org.apache.flink.table.types.inference.InputTypeStrategies.and;
import static org.apache.flink.table.types.inference.InputTypeStrategies.logical;
import static org.apache.flink.table.types.inference.InputTypeStrategies.or;
import static org.apache.flink.table.types.inference.InputTypeStrategies.sequence;

/**
 * Input strategy for {@code XML_STRING(variant_expr [, root_name])}.
 *
 * <p>The {@code root_name} must be a string literal that is a valid XML element name, so an invalid
 * name fails at planning time.
 */
@Internal
public final class XmlStringInputTypeStrategy implements InputTypeStrategy {

    private static final int ARG_ROOT_NAME = 1;

    private static final InputTypeStrategy SIGNATURES =
            or(
                    sequence(List.of("variant_expr"), List.of(logical(LogicalTypeRoot.VARIANT))),
                    sequence(
                            List.of("variant_expr", "root_name"),
                            List.of(
                                    logical(LogicalTypeRoot.VARIANT),
                                    and(logical(LogicalTypeFamily.CHARACTER_STRING), LITERAL))));

    @Override
    public ArgumentCount getArgumentCount() {
        return SIGNATURES.getArgumentCount();
    }

    @Override
    public Optional<List<DataType>> inferInputTypes(
            final CallContext callContext, final boolean throwOnFailure) {
        final Optional<List<DataType>> inferredDataTypes =
                SIGNATURES.inferInputTypes(callContext, throwOnFailure);
        if (inferredDataTypes.isEmpty()
                || callContext.getArgumentDataTypes().size() <= ARG_ROOT_NAME) {
            return inferredDataTypes;
        }

        final Optional<String> rootName = callContext.getArgumentValue(ARG_ROOT_NAME, String.class);
        if (rootName.isPresent() && !XmlNames.isName(rootName.get())) {
            return callContext.fail(
                    throwOnFailure, "'%s' is not a valid XML element name.", rootName.get());
        }
        return inferredDataTypes;
    }

    @Override
    public List<Signature> getExpectedSignatures(final FunctionDefinition definition) {
        return SIGNATURES.getExpectedSignatures(definition);
    }
}
