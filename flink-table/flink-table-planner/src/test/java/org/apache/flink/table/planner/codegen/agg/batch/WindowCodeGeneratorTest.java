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

package org.apache.flink.table.planner.codegen.agg.batch;

import org.apache.flink.table.expressions.ApiExpressionUtils;
import org.apache.flink.table.expressions.ValueLiteralExpression;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link WindowCodeGenerator}. */
class WindowCodeGeneratorTest {

    private static final long FIFTEEN_MINUTES_IN_MILLIS = Duration.ofMinutes(15).toMillis();

    @Test
    void testWindowIntervalOfFreshlyPlannedQuery() {
        // a freshly planned query holds the interval as a Long of milliseconds
        final ValueLiteralExpression literal =
                ApiExpressionUtils.intervalOfMillis(FIFTEEN_MINUTES_IN_MILLIS);

        assertThat(WindowCodeGenerator.asLong(literal)).isEqualTo(FIFTEEN_MINUTES_IN_MILLIS);
    }

    @Test
    void testWindowIntervalOfLoadedCompiledPlan() {
        // a plan loaded from its serialized form holds the interval as a Duration
        final ValueLiteralExpression literal = new ValueLiteralExpression(Duration.ofMinutes(15));

        assertThat(WindowCodeGenerator.asLong(literal)).isEqualTo(FIFTEEN_MINUTES_IN_MILLIS);
    }
}
