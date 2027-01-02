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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end tests for the downstream visibility of outer interval join results. */
class IntervalJoinEmissionOrderingITCase extends StreamingTestBase {

    @Test
    void testJoinWithoutDownstreamOperatorReturnsAllRows() {
        createOrdersAndPayments();

        List<Row> rows =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql("SELECT id, paid FROM j").collect());

        assertThat(rows).hasSize(10);
    }

    @Test
    void testUnmatchedRowsRemainVisibleToFollowingOverAggregate() {
        assertUnmatchedRowsRemainVisibleToFollowingOverAggregate();
    }

    @Test
    void testUnmatchedRowsRemainVisibleToFollowingOverAggregateWithRocksDB() {
        useRocksDB();
        assertUnmatchedRowsRemainVisibleToFollowingOverAggregate();
    }

    private void assertUnmatchedRowsRemainVisibleToFollowingOverAggregate() {
        createOrdersAndPayments();

        List<Row> rows =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql(
                                        "SELECT id, paid, COUNT(*) OVER ("
                                                + "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
                                                + ") AS n FROM j")
                                .collect());

        assertThat(rows).hasSize(10);
        for (int i = 0; i < rows.size(); i++) {
            assertThat((long) rows.get(i).getFieldAs(2)).isEqualTo((long) i + 1);
        }
    }

    @Test
    void testOutOfOrderUnmatchedRowsRemainVisibleToFollowingWindowAggregate() {
        assertOutOfOrderUnmatchedRowsRemainVisibleToFollowingWindowAggregate();
    }

    @Test
    void testOutOfOrderUnmatchedRowsRemainVisibleToFollowingWindowAggregateWithRocksDB() {
        useRocksDB();
        assertOutOfOrderUnmatchedRowsRemainVisibleToFollowingWindowAggregate();
    }

    private void assertOutOfOrderUnmatchedRowsRemainVisibleToFollowingWindowAggregate() {
        tEnv().executeSql(
                        "CREATE TABLE impressions ("
                                + "n INT,"
                                + "usr AS CASE WHEN n <= 2 THEN 'a' ELSE 'b' END,"
                                + "ts AS TIMESTAMPADD(SECOND, CASE n WHEN 1 THEN 5 WHEN 2 THEN 3 ELSE n + 3 END,"
                                + "TIMESTAMP '2026-01-01 10:00:00.000'),"
                                + "WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH ("
                                + commonDatagenOptions(20, 4, "n")
                                + ")");
        tEnv().executeSql(
                        "CREATE TABLE clicks ("
                                + "n INT,"
                                + "usr AS 'c',"
                                + "ts AS TIMESTAMPADD(SECOND, n + 3, TIMESTAMP '2026-01-01 10:00:00.000'),"
                                + "WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH ("
                                + commonDatagenOptions(20, 4, "n")
                                + ")");
        tEnv().executeSql(
                        "CREATE TEMPORARY VIEW j2 AS "
                                + "SELECT i.n, i.ts, c.n AS click FROM impressions i LEFT JOIN clicks c "
                                + "ON i.usr = c.usr AND c.ts BETWEEN i.ts AND i.ts + INTERVAL '1' SECOND");

        List<Row> rows =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql(
                                        "SELECT window_start, COUNT(*) AS cnt "
                                                + "FROM TABLE(TUMBLE(TABLE j2, DESCRIPTOR(ts), INTERVAL '2' SECOND)) "
                                                + "GROUP BY window_start, window_end")
                                .collect());

        assertThat(rows).hasSize(11);
        assertThat(rows.stream().mapToLong(row -> (long) row.getFieldAs(1)).sum()).isEqualTo(20);
        assertThat(rows)
                .anySatisfy(
                        row -> {
                            assertThat((LocalDateTime) row.getFieldAs(0))
                                    .isEqualTo(LocalDateTime.parse("2026-01-01T10:00:02"));
                            assertThat((long) row.getFieldAs(1)).isEqualTo(1L);
                        });
    }

    private void useRocksDB() {
        tEnv().getConfig().set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    }

    private void createOrdersAndPayments() {
        tEnv().executeSql(
                        "CREATE TABLE orders ("
                                + "id INT,"
                                + "ts AS TIMESTAMPADD(SECOND, id, TIMESTAMP '2026-01-01 10:00:00.000'),"
                                + "WATERMARK FOR ts AS ts) WITH ("
                                + commonDatagenOptions(10, 5, "id")
                                + ")");
        tEnv().executeSql(
                        "CREATE TABLE payments ("
                                + "n INT,"
                                + "id AS CASE WHEN n IN (3, 6) THEN n ELSE 100 + n END,"
                                + "ts AS TIMESTAMPADD(SECOND, n, TIMESTAMP '2026-01-01 10:00:00.000'),"
                                + "WATERMARK FOR ts AS ts) WITH ("
                                + commonDatagenOptions(10, 5, "n")
                                + ")");
        tEnv().executeSql(
                        "CREATE TEMPORARY VIEW j AS "
                                + "SELECT o.id, o.ts, p.id AS paid FROM orders o LEFT JOIN payments p "
                                + "ON o.id = p.id AND p.ts BETWEEN o.ts AND o.ts + INTERVAL '2' SECOND");
    }

    private static String commonDatagenOptions(int rows, int rowsPerSecond, String sequenceField) {
        return "'connector' = 'datagen',"
                + "'number-of-rows' = '"
                + rows
                + "',"
                + "'rows-per-second' = '"
                + rowsPerSecond
                + "',"
                + "'fields."
                + sequenceField
                + ".kind' = 'sequence',"
                + "'fields."
                + sequenceField
                + ".start' = '1',"
                + "'fields."
                + sequenceField
                + ".end' = '"
                + rows
                + "'";
    }
}
