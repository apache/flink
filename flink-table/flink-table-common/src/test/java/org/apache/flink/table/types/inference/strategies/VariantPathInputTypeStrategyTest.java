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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.inference.InputTypeStrategiesTestBase;

import java.util.stream.Stream;

import static org.apache.flink.table.types.inference.strategies.SpecificInputTypeStrategies.VARIANT_EXISTS;

/** Tests for {@link VariantPathInputTypeStrategy}. */
class VariantPathInputTypeStrategyTest extends InputTypeStrategiesTestBase {

    @Override
    protected Stream<TestSpec> testData() {
        return Stream.of(
                TestSpec.forStrategy("Signature", VARIANT_EXISTS)
                        .expectSignature("f(variant_expr <VARIANT>, path <CHARACTER_STRING>)"),
                TestSpec.forStrategy("Path that is not a literal", VARIANT_EXISTS)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING()),
                TestSpec.forStrategy("Literal path", VARIANT_EXISTS)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.CHAR(7))
                        .calledWithLiteralAt(1, "$.a[0]")
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.CHAR(7)),
                TestSpec.forStrategy("NULL literal path", VARIANT_EXISTS)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .calledWithLiteralAt(1, null)
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING()),
                TestSpec.forStrategy("Malformed literal path", VARIANT_EXISTS)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "$.a[")
                        .expectErrorMessage(
                                "Invalid path '$.a[': expected an index or a quoted name after "
                                        + "'$.a['."));
    }
}
