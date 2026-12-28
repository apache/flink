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

import static org.apache.flink.table.types.inference.strategies.SpecificInputTypeStrategies.XML_STRING;

/** Tests for {@link XmlStringInputTypeStrategy}. */
class XmlStringInputTypeStrategyTest extends InputTypeStrategiesTestBase {

    private static final String SIGNATURES =
            "f(variant_expr <VARIANT>)\n"
                    + "f(variant_expr <VARIANT>, root_name [<CHARACTER_STRING> & "
                    + "<LITERAL NOT NULL>])";

    private static final String INVALID_ARGUMENTS =
            "Invalid input arguments. Expected signatures are:\n" + SIGNATURES;

    @Override
    protected Stream<TestSpec> testData() {
        return Stream.of(
                TestSpec.forStrategy("Signatures", XML_STRING).expectSignature(SIGNATURES),
                TestSpec.forStrategy("Document", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT())
                        .expectArgumentTypes(DataTypes.VARIANT()),
                TestSpec.forStrategy("Literal root name", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "order")
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING()),
                TestSpec.forStrategy("Literal root name of type CHAR", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.CHAR(5))
                        .calledWithLiteralAt(1, "order")
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.CHAR(5)),
                TestSpec.forStrategy("Literal root name of type VARCHAR", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.VARCHAR(10))
                        .calledWithLiteralAt(1, "order")
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.VARCHAR(10)),
                TestSpec.forStrategy("Literal root name with a prefix", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "ns:order")
                        .expectArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING()),
                TestSpec.forStrategy("Root name that isn't a literal", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .expectErrorMessage(INVALID_ARGUMENTS),
                TestSpec.forStrategy("Root name that isn't an XML name", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "1a")
                        .expectErrorMessage("'1a' is not a valid XML element name."),
                TestSpec.forStrategy("Root name that isn't a string", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.VARIANT(), DataTypes.INT())
                        .calledWithLiteralAt(1, 1)
                        .expectErrorMessage(INVALID_ARGUMENTS),
                TestSpec.forStrategy("Value that isn't a variant", XML_STRING)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "order")
                        .expectErrorMessage(INVALID_ARGUMENTS));
    }
}
