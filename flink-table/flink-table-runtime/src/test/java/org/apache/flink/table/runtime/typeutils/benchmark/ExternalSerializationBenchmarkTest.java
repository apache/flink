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

package org.apache.flink.table.runtime.typeutils.benchmark;

import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;

import static org.apache.flink.table.runtime.typeutils.benchmark.ExternalSerializationBenchmark.DISTINCT_ROWS;
import static org.apache.flink.table.runtime.typeutils.benchmark.ExternalSerializationBenchmark.NAMED_ROW_EVERY;
import static org.apache.flink.table.runtime.typeutils.benchmark.ExternalSerializationBenchmark.ROWS_PER_INVOCATION;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests that {@link ExternalSerializationBenchmark} measures what it claims to measure. */
class ExternalSerializationBenchmarkTest {

    private ExternalSerializationBenchmark benchmark;

    @BeforeEach
    void setUp() {
        benchmark = new ExternalSerializationBenchmark();
        benchmark.setUp();
    }

    @Test
    void rowsRoundTrip() throws IOException {
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] rows = benchmark.serializeAndDeserializeRows();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                assertThat(rows[i]).isEqualTo(benchmark.pojos()[start + i].toRow(false));
            }
        }
    }

    @Test
    void pojosRoundTrip() throws IOException {
        for (int invocation = 0; invocation < DISTINCT_ROWS / ROWS_PER_INVOCATION; invocation++) {
            final int start = invocation * ROWS_PER_INVOCATION;
            final Object[] pojos = benchmark.serializeAndDeserializePojos();
            for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
                assertThat(pojos[i])
                        .isNotSameAs(benchmark.pojos()[start + i])
                        .isEqualTo(benchmark.pojos()[start + i]);
            }
        }
    }

    @Test
    void rowsMixPositionAndNameBasedAccess() {
        final long named =
                Arrays.stream(benchmark.rows())
                        .map(row -> row.getFieldNames(false))
                        .filter(names -> names != null)
                        .count();
        assertThat(named).isEqualTo(DISTINCT_ROWS / NAMED_ROW_EVERY);
    }

    @Test
    void serializersConvertThroughInternalRows() {
        final Row row = benchmark.rows()[1];
        assertThat(benchmark.rowSerializer().copy(row)).isEqualTo(row).isNotSameAs(row);
        assertThat(benchmark.pojoSerializer().copy(benchmark.pojos()[1]))
                .isEqualTo(benchmark.pojos()[1]);
    }
}
