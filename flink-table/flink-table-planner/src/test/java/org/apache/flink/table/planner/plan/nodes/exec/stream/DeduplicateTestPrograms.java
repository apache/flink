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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;

/** {@link TableTestProgram} definitions for testing the built-in DEDUPLICATE PTF. */
public class DeduplicateTestPrograms {

    private static final String[] USER_EVENTS_SCHEMA = {"user_id STRING", "event STRING"};

    private static final String[] USER_EVENTS_UPSERT_SCHEMA = {
        "user_id STRING PRIMARY KEY NOT ENFORCED", "event STRING"
    };

    private static final String[] CUSTOMER_UPSERT_SCHEMA = {
        "customer_id STRING PRIMARY KEY NOT ENFORCED", "city STRING", "lsn BIGINT"
    };

    private static final String[] PAGE_VIEWS_UPSERT_SCHEMA = {
        "user_id STRING PRIMARY KEY NOT ENFORCED", "page STRING", "hits INT"
    };

    private static final String[] LABEL_UPSERT_SCHEMA = {
        "id STRING PRIMARY KEY NOT ENFORCED", "label STRING"
    };

    private static final String[] PRICES_UPSERT_SCHEMA = {
        "ticker STRING PRIMARY KEY NOT ENFORCED", "price INT", "ts TIMESTAMP_LTZ(3)"
    };

    public static final TableTestProgram ARRIVAL_ORDER =
            TableTestProgram.of(
                            "deduplicate-arrival-order",
                            "'last' replaces the kept record with every new one, 'first' drops "
                                    + "every record after the first, an identical record emits "
                                    + "nothing, and a consumer that needs the previous record "
                                    + "receives -U before +U")
                    .setupTableSource(
                            SourceTestStep.newBuilder("user_events")
                                    .addSchema(USER_EVENTS_SCHEMA)
                                    .producedValues(
                                            Row.of("u1", "login"),
                                            Row.of("u2", "login"),
                                            Row.of("u1", "click"))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("profile_updates")
                                    .addSchema("user_id STRING", "city STRING", "phone STRING")
                                    .producedValues(
                                            Row.of("u1", "Berlin", "111"),
                                            Row.of("u1", "Berlin", "111"),
                                            Row.of("u1", "Munich", null))
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "sink_last",
                                    USER_EVENTS_UPSERT_SCHEMA,
                                    "+I[u1, login]",
                                    "+I[u2, login]",
                                    "+U[u1, click]"))
                    .setupTableSink(
                            upsertSink(
                                    "sink_first",
                                    USER_EVENTS_UPSERT_SCHEMA,
                                    "+I[u1, login]",
                                    "+I[u2, login]"))
                    .setupTableSink(
                            SinkTestStep.newBuilder("retract_sink")
                                    .addSchema(USER_EVENTS_SCHEMA)
                                    .consumedValues(
                                            "+I[u1, login]",
                                            "+I[u2, login]",
                                            "-U[u1, login]",
                                            "+U[u1, click]")
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "latest_profiles",
                                    new String[] {
                                        "user_id STRING PRIMARY KEY NOT ENFORCED",
                                        "city STRING",
                                        "phone STRING"
                                    },
                                    "+I[u1, Berlin, 111]",
                                    "+U[u1, Munich, null]"))
                    .runSql(
                            "INSERT INTO sink_last SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE user_events PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO sink_first SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE user_events PARTITION BY user_id)")
                    .runSql(
                            "INSERT INTO retract_sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE user_events PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO latest_profiles SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE profile_updates PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .build();

    public static final TableTestProgram INSERT_ONLY_OUTPUT =
            TableTestProgram.of(
                            "deduplicate-insert-only-output",
                            "over insert-only input, keeping the first arrival emits only inserts, "
                                    + "so the result can be written to an append-only sink, also "
                                    + "when dropping redelivered copies")
                    .setupTableSource(
                            SourceTestStep.newBuilder("user_events")
                                    .addSchema(USER_EVENTS_SCHEMA)
                                    .producedValues(
                                            Row.of("u1", "login"),
                                            Row.of("u2", "login"),
                                            Row.of("u1", "click"))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("payments")
                                    .addSchema(
                                            "payment_id STRING",
                                            "amount INT",
                                            "ingested_at TIMESTAMP(3)")
                                    .producedValues(
                                            Row.of(
                                                    "p1",
                                                    50,
                                                    LocalDateTime.of(1970, 1, 1, 10, 0, 1)),
                                            Row.of(
                                                    "p2",
                                                    20,
                                                    LocalDateTime.of(1970, 1, 1, 10, 0, 2)),
                                            Row.of(
                                                    "p1",
                                                    50,
                                                    LocalDateTime.of(1970, 1, 1, 10, 0, 7)))
                                    .build())
                    .setupTableSink(
                            appendOnlySink(
                                    "first_arrivals",
                                    USER_EVENTS_SCHEMA,
                                    "+I[u1, login]",
                                    "+I[u2, login]"))
                    .setupTableSink(
                            appendOnlySink(
                                    "unique_payments",
                                    new String[] {
                                        "payment_id STRING",
                                        "amount INT",
                                        "ingested_at TIMESTAMP(3)"
                                    },
                                    "+I[p1, 50, 1970-01-01T10:00:01]",
                                    "+I[p2, 20, 1970-01-01T10:00:02]"))
                    .runSql(
                            "INSERT INTO first_arrivals SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE user_events PARTITION BY user_id)")
                    .runSql(
                            "INSERT INTO unique_payments SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE payments PARTITION BY payment_id, "
                                    + "state_ttl => INTERVAL '1' HOUR)")
                    .build();

    public static final TableTestProgram ON_TIME =
            TableTestProgram.of(
                            "deduplicate-on-time",
                            "with on_time, the first arrival keeps its rowtime, so an event-time "
                                    + "window aggregation can consume the deduplicated stream")
                    .setupTableSource(
                            SourceTestStep.newBuilder("clicks")
                                    .addSchema(
                                            "event_id STRING",
                                            "ts TIMESTAMP_LTZ(3)",
                                            "WATERMARK FOR ts AS ts")
                                    .producedValues(
                                            Row.of("e1", at("10:01")),
                                            Row.of("e2", at("10:02")),
                                            Row.of("e1", at("10:03")),
                                            Row.of("e3", at("10:12")))
                                    .build())
                    .setupTableSink(
                            appendOnlySink(
                                    "unique_clicks_per_window",
                                    new String[] {"window_start TIMESTAMP(3)", "events BIGINT"},
                                    "+I[1970-01-01T10:00, 2]",
                                    "+I[1970-01-01T10:10, 1]"))
                    .runSql(
                            "INSERT INTO unique_clicks_per_window "
                                    + "WITH unique_clicks AS (SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE clicks PARTITION BY event_id, "
                                    + "on_time => DESCRIPTOR(ts))) "
                                    + "SELECT window_start, COUNT(*) FROM TUMBLE("
                                    + "TABLE unique_clicks, DESCRIPTOR(rowtime), "
                                    + "INTERVAL '10' MINUTES) "
                                    + "GROUP BY window_start, window_end")
                    .build();

    public static final TableTestProgram COMPOSITE_AND_NULL_KEY =
            TableTestProgram.of(
                            "deduplicate-composite-and-null-key",
                            "a PARTITION BY of non-adjacent columns is the leading output columns "
                                    + "in its own order, and a NULL key column forms its own key")
                    .setupTableSource(
                            SourceTestStep.newBuilder("sessions")
                                    .addSchema("user_id STRING", "page STRING", "device STRING")
                                    .producedValues(
                                            Row.of("u1", "a", "web"),
                                            Row.of("u1", "b", "mobile"),
                                            Row.of("u1", "c", "web"),
                                            Row.of(null, "d", "web"),
                                            Row.of(null, "e", "web"))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema("device STRING", "user_id STRING", "page STRING")
                                    .consumedValues(
                                            "+I[web, u1, a]",
                                            "+I[mobile, u1, b]",
                                            "-U[web, u1, a]",
                                            "+U[web, u1, c]",
                                            "+I[web, null, d]",
                                            "-U[web, null, d]",
                                            "+U[web, null, e]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE sessions PARTITION BY (device, user_id), "
                                    + "keep => 'last')")
                    .build();

    public static final TableTestProgram UPDATING_INPUT =
            TableTestProgram.of(
                            "deduplicate-updating-input",
                            "with one live row per key, every change is forwarded whatever "
                                    + "keep and sequence_by say, a key-only -D is emitted with the "
                                    + "full row, a -D without state emits nothing, +U without "
                                    + "state is a first record, and a consumer without a key "
                                    + "gets -U")
                    .setupTableSource(
                            SourceTestStep.newBuilder("customers_cdc")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING",
                                            "lsn BIGINT")
                                    .addMode(ChangelogMode.upsert())
                                    .producedValues(
                                            Row.ofKind(RowKind.INSERT, "c1", "Berlin", 100L),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c1", "Munich", 120L),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c1", "Hamburg", 110L),
                                            Row.ofKind(RowKind.DELETE, "c1", null, null),
                                            Row.ofKind(RowKind.DELETE, "c1", null, null),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c1", "Bremen", 115L))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING",
                                            "lsn BIGINT")
                                    .consumedValues(
                                            "+I[c1, Berlin, 100]",
                                            "+U[c1, Munich, 120]",
                                            "+U[c1, Hamburg, 110]",
                                            "-D[c1, Hamburg, 110]",
                                            "+I[c1, Bremen, 115]")
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_first")
                                    .addSchema("customer_id STRING", "city STRING", "lsn BIGINT")
                                    .consumedValues(
                                            "+I[c1, Berlin, 100]",
                                            "-U[c1, Berlin, 100]",
                                            "+U[c1, Munich, 120]",
                                            "-U[c1, Munich, 120]",
                                            "+U[c1, Hamburg, 110]",
                                            "-D[c1, Hamburg, 110]",
                                            "+I[c1, Bremen, 115]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customers_cdc PARTITION BY customer_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(lsn))")
                    .runSql(
                            "INSERT INTO sink_first SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customers_cdc PARTITION BY customer_id, "
                                    + "keep => 'first')")
                    .build();

    public static final TableTestProgram RETRACT_INPUT =
            TableTestProgram.of(
                            "deduplicate-retract-input",
                            "on retract input partitioned by its upsert key, the planner drops "
                                    + "the -U before the PTF, so every change is forwarded as is")
                    .setupTableSource(
                            SourceTestStep.newBuilder("customers_cdc")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING")
                                    .addMode(ChangelogMode.all())
                                    .producedValues(
                                            Row.ofKind(RowKind.INSERT, "c1", "Berlin"),
                                            Row.ofKind(RowKind.UPDATE_BEFORE, "c1", "Berlin"),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c1", "Munich"),
                                            Row.ofKind(RowKind.DELETE, "c1", "Munich"))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING")
                                    .consumedValues(
                                            "+I[c1, Berlin]", "+U[c1, Munich]", "-D[c1, Munich]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customers_cdc PARTITION BY customer_id, "
                                    + "keep => 'last')")
                    .build();

    public static final TableTestProgram LIVE_ROWS =
            TableTestProgram.of(
                            "deduplicate-live-rows",
                            "with several live rows per key, a retraction of the kept row falls "
                                    + "back to the next live row, and of the last row emits -D; "
                                    + "with 'first', a row keeps the arrival of its earliest copy; "
                                    + "a retraction of one copy or of an unknown row emits nothing; "
                                    + "a -U of an aggregate input is retracted as -D; with "
                                    + "sequence_by, the fallback goes to the best remaining row; "
                                    + "with an upsert key that contains PARTITION BY, a retraction "
                                    + "is matched by that key")
                    .setupTableSource(
                            SourceTestStep.newBuilder("accounts")
                                    .addSchema(
                                            "customer_id STRING",
                                            "account_id STRING PRIMARY KEY NOT ENFORCED",
                                            "balance INT")
                                    .addMode(ChangelogMode.all())
                                    .producedValues(
                                            Row.ofKind(RowKind.DELETE, "c3", "a9", 90),
                                            Row.ofKind(RowKind.INSERT, "c1", "a1", 10),
                                            Row.ofKind(RowKind.INSERT, "c1", "a2", 20),
                                            Row.ofKind(RowKind.INSERT, "c2", "a3", 30),
                                            Row.ofKind(RowKind.DELETE, "c1", "a2", 20),
                                            Row.ofKind(RowKind.UPDATE_BEFORE, "c1", "a1", 10),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c1", "a1", 15),
                                            Row.ofKind(RowKind.DELETE, "c2", "a3", 30))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("visits")
                                    .addSchema("user_id STRING", "page STRING")
                                    .addMode(ChangelogMode.all())
                                    .producedValues(
                                            Row.ofKind(RowKind.INSERT, "u1", "B"),
                                            Row.ofKind(RowKind.INSERT, "u1", "A"),
                                            Row.ofKind(RowKind.INSERT, "u1", "C"),
                                            Row.ofKind(RowKind.INSERT, "u1", "A"),
                                            Row.ofKind(RowKind.DELETE, "u1", "B"),
                                            Row.ofKind(RowKind.DELETE, "u1", "A"))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "account_id STRING",
                                            "balance INT")
                                    .consumedValues(
                                            "+I[c1, a1, 10]",
                                            "+U[c1, a2, 20]",
                                            "+I[c2, a3, 30]",
                                            "+U[c1, a1, 10]",
                                            "-D[c1, a1, 10]",
                                            "+I[c1, a1, 15]",
                                            "-D[c2, a3, 30]")
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "first_visits",
                                    USER_EVENTS_UPSERT_SCHEMA,
                                    "+I[u1, B]",
                                    "+U[u1, A]"))
                    .setupTableSource(
                            SourceTestStep.newBuilder("clicks")
                                    .addSchema("user_id STRING", "page STRING")
                                    .producedValues(Row.of("u1", "A"), Row.of("u1", "A"))
                                    .build())
                    .setupSql(
                            "CREATE VIEW page_counts AS SELECT user_id, page, COUNT(*) AS cnt "
                                    + "FROM clicks GROUP BY user_id, page")
                    .setupTableSink(
                            upsertSink(
                                    "last_page_counts",
                                    new String[] {
                                        "user_id STRING PRIMARY KEY NOT ENFORCED",
                                        "page STRING",
                                        "cnt BIGINT"
                                    },
                                    "+I[u1, A, 1]",
                                    "-D[u1, A, 1]",
                                    "+I[u1, A, 2]"))
                    .setupTableSource(
                            SourceTestStep.newBuilder("opened_accounts")
                                    .addSchema(
                                            "customer_id STRING",
                                            "account_id STRING PRIMARY KEY NOT ENFORCED",
                                            "opened_at TIME")
                                    .addMode(ChangelogMode.all())
                                    .producedValues(
                                            Row.ofKind(
                                                    RowKind.INSERT,
                                                    "c1",
                                                    "a1",
                                                    LocalTime.of(10, 0)),
                                            Row.ofKind(
                                                    RowKind.INSERT,
                                                    "c1",
                                                    "a2",
                                                    LocalTime.of(11, 0)),
                                            Row.ofKind(
                                                    RowKind.INSERT, "c1", "a3", LocalTime.of(9, 0)),
                                            Row.ofKind(
                                                    RowKind.DELETE,
                                                    "c1",
                                                    "a2",
                                                    LocalTime.of(11, 0)))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("latest_opened_accounts")
                                    .addSchema(
                                            "customer_id STRING",
                                            "account_id STRING",
                                            "opened_at TIME")
                                    .consumedValues(
                                            "+I[c1, a1, 10:00]",
                                            "-U[c1, a1, 10:00]",
                                            "+U[c1, a2, 11:00]",
                                            "-U[c1, a2, 11:00]",
                                            "+U[c1, a1, 10:00]")
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("customers_cdc")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING")
                                    .addMode(ChangelogMode.upsert())
                                    .producedValues(
                                            Row.ofKind(RowKind.INSERT, "c1", "Berlin"),
                                            Row.ofKind(RowKind.INSERT, "c2", "Berlin"),
                                            Row.ofKind(RowKind.UPDATE_AFTER, "c2", "Munich"),
                                            Row.ofKind(RowKind.DELETE, "c1", null))
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "last_customer_per_city",
                                    new String[] {
                                        "city STRING PRIMARY KEY NOT ENFORCED", "customer_id STRING"
                                    },
                                    "+I[Berlin, c1]",
                                    "+U[Berlin, c2]",
                                    "+U[Berlin, c1]",
                                    "+I[Munich, c2]",
                                    "-D[Berlin, c1]"))
                    .setupTableSource(
                            SourceTestStep.newBuilder("page_views")
                                    .addSchema(
                                            "user_id STRING",
                                            "page STRING",
                                            "hits INT",
                                            "PRIMARY KEY (user_id, page) NOT ENFORCED")
                                    .addMode(ChangelogMode.all())
                                    .producedValues(
                                            Row.ofKind(RowKind.INSERT, "u1", "A", 4),
                                            Row.ofKind(RowKind.INSERT, "u1", "B", 5),
                                            Row.ofKind(RowKind.INSERT, "u1", "C", 2),
                                            Row.ofKind(RowKind.DELETE, "u1", "C", 999),
                                            Row.ofKind(RowKind.DELETE, "u1", "B", 999))
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "last_page_views",
                                    PAGE_VIEWS_UPSERT_SCHEMA,
                                    "+I[u1, A, 4]",
                                    "+U[u1, B, 5]",
                                    "+U[u1, C, 2]",
                                    "+U[u1, B, 5]",
                                    "+U[u1, A, 4]"))
                    .setupTableSink(
                            upsertSink(
                                    "most_page_views",
                                    PAGE_VIEWS_UPSERT_SCHEMA,
                                    "+I[u1, A, 4]",
                                    "+U[u1, B, 5]",
                                    "+U[u1, A, 4]"))
                    .runSql(
                            "INSERT INTO last_page_views SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE page_views PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO most_page_views SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE page_views PARTITION BY user_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(hits))")
                    .runSql(
                            "INSERT INTO last_customer_per_city SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customers_cdc PARTITION BY city, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO latest_opened_accounts SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE opened_accounts PARTITION BY customer_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(opened_at))")
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE accounts PARTITION BY customer_id, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO last_page_counts SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE page_counts PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .runSql(
                            "INSERT INTO first_visits SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE visits PARTITION BY user_id, "
                                    + "keep => 'first')")
                    .build();

    public static final TableTestProgram SEQUENCE_BY =
            TableTestProgram.of(
                            "deduplicate-sequence-by",
                            "with sequence_by, 'last' keeps the highest and 'first' the lowest "
                                    + "value, a tie goes to the later arrival for 'last' and to "
                                    + "the earlier one for 'first', later columns break ties, a "
                                    + "NULL orders below every other value, NaN ties with every "
                                    + "value, and a watermarked column orders without watermark "
                                    + "semantics and is emitted as a regular timestamp")
                    .setupTableSource(
                            SourceTestStep.newBuilder("customer_changes")
                                    .addSchema("customer_id STRING", "city STRING", "lsn BIGINT")
                                    .producedValues(
                                            Row.of("c1", "Berlin", 100L),
                                            Row.of("c1", "Munich", 120L),
                                            Row.of("c1", "Hamburg", 110L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("prices")
                                    .addSchema(
                                            "ticker STRING",
                                            "price INT",
                                            "ts TIMESTAMP_LTZ(3)",
                                            "WATERMARK FOR ts AS ts - INTERVAL '1' HOUR")
                                    .producedValues(
                                            Row.of("AAPL", 10, at("10:02")),
                                            Row.of("MSFT", 20, at("10:01")),
                                            Row.of("AAPL", 12, at("10:08")),
                                            Row.of("AAPL", 11, at("10:05")),
                                            Row.of("AAPL", 9, at("10:00")),
                                            Row.of("AAPL", 14, at("10:08")),
                                            Row.of("AAPL", 8, at("10:00")))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("measurements")
                                    .addSchema("id STRING", "v DOUBLE", "label STRING")
                                    .producedValues(
                                            Row.of("m1", 1.0, "r1"),
                                            Row.of("m1", Double.NaN, "r2"),
                                            Row.of("m1", 0.5, "r3"))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("versions")
                                    .addSchema(
                                            "id STRING",
                                            "s STRING",
                                            "b BOOLEAN",
                                            "t TIMESTAMP(3)",
                                            "y BYTES",
                                            "label STRING")
                                    .producedValues(
                                            versionRow("a", false, 1, 1, "r1"),
                                            versionRow("b", false, 1, 1, "r2"),
                                            versionRow("a", true, 1, 1, "r3"),
                                            versionRow("b", true, 1, 1, "r4"),
                                            versionRow("b", true, 0, 9, "r5"),
                                            versionRow("b", true, 2, 1, "r6"),
                                            versionRow("b", true, 2, 0, "r7"),
                                            versionRow("b", true, 2, 2, "r8"),
                                            versionRow(null, true, 9, 9, "r9"),
                                            versionRow(null, true, 9, 9, "r10"),
                                            versionRow("b", true, 2, 2, "r11"),
                                            versionRow("b", true, 2, null, "r12"))
                                    .build())
                    .setupTableSink(
                            upsertSink(
                                    "customers_last",
                                    CUSTOMER_UPSERT_SCHEMA,
                                    "+I[c1, Berlin, 100]",
                                    "+U[c1, Munich, 120]"))
                    .setupTableSink(
                            upsertSink(
                                    "prices_last",
                                    PRICES_UPSERT_SCHEMA,
                                    "+I[AAPL, 10, 1970-01-01T10:02:00Z]",
                                    "+I[MSFT, 20, 1970-01-01T10:01:00Z]",
                                    "+U[AAPL, 12, 1970-01-01T10:08:00Z]",
                                    "+U[AAPL, 14, 1970-01-01T10:08:00Z]"))
                    .setupTableSink(
                            upsertSink(
                                    "prices_first",
                                    PRICES_UPSERT_SCHEMA,
                                    "+I[AAPL, 10, 1970-01-01T10:02:00Z]",
                                    "+I[MSFT, 20, 1970-01-01T10:01:00Z]",
                                    "+U[AAPL, 9, 1970-01-01T10:00:00Z]"))
                    .setupTableSink(
                            upsertSink(
                                    "measurements_last",
                                    LABEL_UPSERT_SCHEMA,
                                    "+I[m1, r1]",
                                    "+U[m1, r2]",
                                    "+U[m1, r3]"))
                    .setupTableSink(
                            upsertSink(
                                    "versions_last",
                                    LABEL_UPSERT_SCHEMA,
                                    "+I[c1, r1]",
                                    "+U[c1, r2]",
                                    "+U[c1, r4]",
                                    "+U[c1, r6]",
                                    "+U[c1, r8]",
                                    "+U[c1, r11]"))
                    .setupTableSink(
                            upsertSink(
                                    "versions_first",
                                    LABEL_UPSERT_SCHEMA,
                                    "+I[c1, r1]",
                                    "+U[c1, r9]"))
                    .runSql(
                            "INSERT INTO customers_last SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customer_changes PARTITION BY customer_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(lsn), "
                                    + "state_ttl => INTERVAL '1' DAY, "
                                    + "uid => 'customer-changes-dedup')")
                    .runSql(
                            "INSERT INTO prices_last SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE prices PARTITION BY ticker, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(ts))")
                    .runSql(
                            "INSERT INTO prices_first SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE prices PARTITION BY ticker, "
                                    + "keep => 'first', "
                                    + "sequence_by => DESCRIPTOR(ts))")
                    .runSql(
                            "INSERT INTO measurements_last SELECT id, label FROM DEDUPLICATE("
                                    + "input => TABLE measurements PARTITION BY id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(v))")
                    .runSql(
                            "INSERT INTO versions_last SELECT id, label FROM DEDUPLICATE("
                                    + "input => TABLE versions PARTITION BY id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(s, b, t, y))")
                    .runSql(
                            "INSERT INTO versions_first SELECT id, label FROM DEDUPLICATE("
                                    + "input => TABLE versions PARTITION BY id, "
                                    + "keep => 'first', "
                                    + "sequence_by => DESCRIPTOR(s, b, t, y))")
                    .build();

    private static SinkTestStep upsertSink(
            final String name, final String[] schema, final String... expected) {
        return SinkTestStep.newBuilder(name)
                .addSchema(schema)
                .addOption("sink-changelog-mode-enforced", "I,UA,D")
                .consumedValues(expected)
                .build();
    }

    private static SinkTestStep appendOnlySink(
            final String name, final String[] schema, final String... expected) {
        return SinkTestStep.newBuilder(name)
                .addSchema(schema)
                .addOption("sink-changelog-mode-enforced", "I")
                .consumedValues(expected)
                .build();
    }

    private static Row versionRow(
            @Nullable final String s,
            final boolean b,
            final int minute,
            @Nullable final Integer y,
            final String label) {
        return Row.of(
                "c1",
                s,
                b,
                LocalDateTime.ofEpochSecond(minute * 60L, 0, ZoneOffset.UTC),
                y == null ? null : new byte[] {y.byteValue()},
                label);
    }

    private static Instant at(final String time) {
        return Instant.parse("1970-01-01T" + time + ":00Z");
    }
}
