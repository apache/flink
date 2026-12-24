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

package org.apache.flink.table.planner.plan.stream.sql;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.utils.JavaStreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for constant {@code DECIMAL} arguments that do not fit the declared type. */
class DecimalLiteralArgumentTest extends TableTestBase {

    private final JavaStreamTableTestUtil util = javaStreamTestUtil();

    @Test
    void testScalarFunctionOverflow() {
        util.addTemporarySystemFunction("f", DecimalArgFunction.class);

        assertThatThrownBy(() -> util.verifyExecPlan("SELECT f(123.456)"))
                .isInstanceOf(ValidationException.class)
                .hasRootCauseMessage(
                        "Invalid argument value at position 0. The value '123.456' does not fit the expected data type DECIMAL(2, 2).");
    }

    /** Testing function. */
    public static class DecimalArgFunction extends ScalarFunction {
        public String eval(@DataTypeHint("DECIMAL(2, 2)") BigDecimal d) {
            return String.valueOf(d);
        }
    }
}
