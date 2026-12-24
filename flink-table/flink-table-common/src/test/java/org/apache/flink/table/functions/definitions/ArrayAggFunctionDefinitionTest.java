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

package org.apache.flink.table.functions.definitions;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.inference.TypeStrategiesTestBase;
import org.apache.flink.table.types.inference.TypeStrategy;
import org.apache.flink.table.types.utils.DataTypeFactoryMock;

import java.util.stream.Stream;

/** Tests for the {@code ARRAY_AGG} built-in function definition. */
class ArrayAggFunctionDefinitionTest extends TypeStrategiesTestBase {

    private static final TypeStrategy ARRAY_AGG_OUTPUT_STRATEGY =
            BuiltInFunctionDefinitions.ARRAY_AGG
                    .getTypeInference(new DataTypeFactoryMock())
                    .getOutputTypeStrategy();

    @Override
    protected Stream<TestSpec> testData() {
        return Stream.of(
                TestSpec.forStrategy(
                                "Nullable result for a NOT NULL argument",
                                ARRAY_AGG_OUTPUT_STRATEGY)
                        .inputTypes(DataTypes.INT().notNull())
                        .expectDataType(DataTypes.ARRAY(DataTypes.INT().notNull()).nullable()),
                TestSpec.forStrategy(
                                "Nullable result for a nullable argument",
                                ARRAY_AGG_OUTPUT_STRATEGY)
                        .inputTypes(DataTypes.INT())
                        .expectDataType(DataTypes.ARRAY(DataTypes.INT()).nullable()));
    }
}
