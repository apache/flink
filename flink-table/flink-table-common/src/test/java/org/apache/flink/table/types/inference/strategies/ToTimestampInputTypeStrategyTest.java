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

import static org.apache.flink.table.types.inference.strategies.SpecificInputTypeStrategies.TO_TIMESTAMP;

/** Tests for {@link ToTimestampInputTypeStrategy}. */
class ToTimestampInputTypeStrategyTest extends InputTypeStrategiesTestBase {

    @Override
    protected Stream<TestSpec> testData() {
        return Stream.of(
                TestSpec.forStrategy("String only", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING())
                        .expectArgumentTypes(DataTypes.STRING()),
                TestSpec.forStrategy("CHAR and VARCHAR with lengths", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.CHAR(33), DataTypes.VARCHAR(20))
                        .expectArgumentTypes(DataTypes.CHAR(33), DataTypes.VARCHAR(20)),
                TestSpec.forStrategy("Non-literal pattern is left to runtime", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.STRING())
                        .expectArgumentTypes(DataTypes.STRING(), DataTypes.STRING()),
                TestSpec.forStrategy("Valid literal pattern", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "yyyy-MM-dd HH:mm:ss.SSSSS")
                        .expectArgumentTypes(DataTypes.STRING(), DataTypes.STRING()),
                TestSpec.forStrategy("NULL literal pattern", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.STRING())
                        .calledWithLiteralAt(1, null)
                        .expectErrorMessage("Pattern can not be a null literal"),
                TestSpec.forStrategy("Invalid literal pattern", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.STRING())
                        .calledWithLiteralAt(1, "un-parsable format")
                        .expectErrorMessage(
                                "Invalid pattern for parsing TIMESTAMP: Unknown pattern letter: r"),
                TestSpec.forStrategy("Non-string timestamp", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.INT())
                        .expectErrorMessage(
                                "Unsupported argument type. Expected type of family 'CHARACTER_STRING' but actual type was 'INT'."),
                TestSpec.forStrategy("Non-string pattern", TO_TIMESTAMP)
                        .calledWithArgumentTypes(DataTypes.STRING(), DataTypes.INT())
                        .expectErrorMessage(
                                "Unsupported argument type. Expected type of family 'CHARACTER_STRING' but actual type was 'INT'."),
                TestSpec.forStrategy("No arguments", TO_TIMESTAMP)
                        .calledWithArgumentTypes()
                        .expectErrorMessage(
                                "Invalid number of arguments. At least 1 arguments expected but 0 passed."),
                TestSpec.forStrategy("Three arguments", TO_TIMESTAMP)
                        .calledWithArgumentTypes(
                                DataTypes.STRING(), DataTypes.STRING(), DataTypes.STRING())
                        .expectErrorMessage(
                                "Invalid number of arguments. At most 2 arguments expected but 3 passed."));
    }
}
