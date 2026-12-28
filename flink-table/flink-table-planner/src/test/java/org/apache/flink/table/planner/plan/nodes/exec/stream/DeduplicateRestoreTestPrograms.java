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

/** {@link TableTestProgram} definitions for restore tests of the DEDUPLICATE PTF. */
public class DeduplicateRestoreTestPrograms {

    public static final TableTestProgram FIRST_ARRIVAL_RESTORE =
            TableTestProgram.of(
                            "deduplicate-first-arrival-restore",
                            "with the default keep => 'first', a key emitted before the restore "
                                    + "stays dropped after it, and a key first seen after it is "
                                    + "inserted")
                    .setupTableSource(
                            SourceTestStep.newBuilder("payments")
                                    .addSchema("payment_id STRING", "amount INT")
                                    .producedBeforeRestore(
                                            Row.of("p1", 50),
                                            Row.of("p2", 20),
                                            Row.of("p1", 60),
                                            Row.of("p3", 30))
                                    .producedAfterRestore(
                                            Row.of("p1", 70),
                                            Row.of("p2", 20),
                                            Row.of("p4", 40),
                                            Row.of("p3", 35))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "payment_id STRING PRIMARY KEY NOT ENFORCED",
                                            "amount INT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore("+I[p1, 50]", "+I[p2, 20]", "+I[p3, 30]")
                                    .consumedAfterRestore("+I[p4, 40]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE payments PARTITION BY payment_id)")
                    .build();

    public static final TableTestProgram SEQUENCE_BY_RESTORE =
            TableTestProgram.of(
                            "deduplicate-sequence-by-restore",
                            "the sequence_by value of the kept record survives a restore, so "
                                    + "with 'first' a greater or equal value arriving after the "
                                    + "restore is dropped")
                    .setupTableSource(
                            SourceTestStep.newBuilder("customer_changes")
                                    .addSchema("customer_id STRING", "city STRING", "lsn BIGINT")
                                    .producedBeforeRestore(
                                            Row.of("c1", "Berlin", 100L),
                                            Row.of("c2", "Paris", 105L),
                                            Row.of("c1", "Hamburg", 90L),
                                            Row.of("c3", "Rome", 50L))
                                    .producedAfterRestore(
                                            Row.of("c1", "Munich", 95L),
                                            Row.of("c2", "Lyon", 100L),
                                            Row.of("c3", "Milan", 50L),
                                            Row.of("c4", "Oslo", 1L))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "city STRING",
                                            "lsn BIGINT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore(
                                            "+I[c1, Berlin, 100]",
                                            "+I[c2, Paris, 105]",
                                            "+U[c1, Hamburg, 90]",
                                            "+I[c3, Rome, 50]")
                                    .consumedAfterRestore("+U[c2, Lyon, 100]", "+I[c4, Oslo, 1]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE customer_changes PARTITION BY customer_id, "
                                    + "keep => 'first', "
                                    + "sequence_by => DESCRIPTOR(lsn))")
                    .build();

    public static final TableTestProgram RETRACT_INPUT_RESTORE =
            TableTestProgram.of(
                            "deduplicate-retract-input-restore",
                            "the live rows and arrival positions of a key survive a restore, so "
                                    + "a row arriving after it replaces the current row, and "
                                    + "retractions fall back to the rows from before it")
                    .setupTableSource(
                            SourceTestStep.newBuilder("accounts")
                                    .addSchema(
                                            "customer_id STRING",
                                            "account_id STRING PRIMARY KEY NOT ENFORCED",
                                            "balance INT")
                                    .addMode(ChangelogMode.all())
                                    .producedBeforeRestore(
                                            Row.ofKind(RowKind.INSERT, "c1", "a1", 10),
                                            Row.ofKind(RowKind.INSERT, "c1", "a2", 20),
                                            Row.ofKind(RowKind.INSERT, "c2", "b1", 5))
                                    .producedAfterRestore(
                                            Row.ofKind(RowKind.INSERT, "c1", "a3", 30),
                                            Row.ofKind(RowKind.DELETE, "c1", "a3", 30),
                                            Row.ofKind(RowKind.DELETE, "c1", "a2", 20),
                                            Row.ofKind(RowKind.INSERT, "c2", "b2", 6),
                                            Row.ofKind(RowKind.DELETE, "c2", "b1", 5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "account_id STRING",
                                            "balance INT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore(
                                            "+I[c1, a1, 10]", "+U[c1, a2, 20]", "+I[c2, b1, 5]")
                                    .consumedAfterRestore(
                                            "+U[c1, a3, 30]",
                                            "+U[c1, a2, 20]",
                                            "+U[c1, a1, 10]",
                                            "+U[c2, b2, 6]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE accounts PARTITION BY customer_id, "
                                    + "keep => 'last')")
                    .build();

    public static final TableTestProgram RETRACT_INPUT_UPSERT_KEY_RESTORE =
            TableTestProgram.of(
                            "deduplicate-retract-input-upsert-key-restore",
                            "with an upsert key that contains PARTITION BY, the live rows of a key "
                                    + "survive a restore under that key, so retractions after it "
                                    + "are matched by the key and fall back to the rows from "
                                    + "before it")
                    .setupTableSource(
                            SourceTestStep.newBuilder("page_hits")
                                    .addSchema(
                                            "user_id STRING",
                                            "page STRING",
                                            "hits INT",
                                            "PRIMARY KEY (user_id, page) NOT ENFORCED")
                                    .addMode(ChangelogMode.all())
                                    .producedBeforeRestore(
                                            Row.ofKind(RowKind.INSERT, "u1", "A", 1),
                                            Row.ofKind(RowKind.INSERT, "u1", "B", 2),
                                            Row.ofKind(RowKind.INSERT, "u2", "A", 7))
                                    .producedAfterRestore(
                                            Row.ofKind(RowKind.INSERT, "u1", "C", 3),
                                            Row.ofKind(RowKind.DELETE, "u1", "C", 3),
                                            Row.ofKind(RowKind.DELETE, "u1", "B", 99),
                                            Row.ofKind(RowKind.INSERT, "u2", "B", 8))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "user_id STRING PRIMARY KEY NOT ENFORCED",
                                            "page STRING",
                                            "hits INT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore(
                                            "+I[u1, A, 1]", "+U[u1, B, 2]", "+I[u2, A, 7]")
                                    .consumedAfterRestore(
                                            "+U[u1, C, 3]",
                                            "+U[u1, B, 2]",
                                            "+U[u1, A, 1]",
                                            "+U[u2, B, 8]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE page_hits PARTITION BY user_id, "
                                    + "keep => 'last')")
                    .build();

    public static final TableTestProgram RETRACT_INPUT_UPSERT_KEY_SEQUENCE_BY_RESTORE =
            TableTestProgram.of(
                            "deduplicate-retract-input-upsert-key-sequence-by-restore",
                            "with an upsert key that contains PARTITION BY and sequence_by, the "
                                    + "live rows of a key survive a restore under that key, so a "
                                    + "retraction after it falls back to the best remaining row "
                                    + "and a higher value replaces it")
                    .setupTableSource(
                            SourceTestStep.newBuilder("page_hits")
                                    .addSchema(
                                            "user_id STRING",
                                            "page STRING",
                                            "hits INT",
                                            "PRIMARY KEY (user_id, page) NOT ENFORCED")
                                    .addMode(ChangelogMode.all())
                                    .producedBeforeRestore(
                                            Row.ofKind(RowKind.INSERT, "u1", "A", 1),
                                            Row.ofKind(RowKind.INSERT, "u1", "B", 5),
                                            Row.ofKind(RowKind.INSERT, "u2", "A", 7))
                                    .producedAfterRestore(
                                            Row.ofKind(RowKind.DELETE, "u1", "B", 99),
                                            Row.ofKind(RowKind.INSERT, "u1", "C", 3),
                                            Row.ofKind(RowKind.INSERT, "u2", "B", 2),
                                            Row.ofKind(RowKind.DELETE, "u2", "A", 7))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "user_id STRING PRIMARY KEY NOT ENFORCED",
                                            "page STRING",
                                            "hits INT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore(
                                            "+I[u1, A, 1]", "+U[u1, B, 5]", "+I[u2, A, 7]")
                                    .consumedAfterRestore(
                                            "+U[u1, A, 1]", "+U[u1, C, 3]", "+U[u2, B, 2]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE page_hits PARTITION BY user_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(hits))")
                    .build();

    public static final TableTestProgram RETRACT_INPUT_SEQUENCE_BY_RESTORE =
            TableTestProgram.of(
                            "deduplicate-retract-input-sequence-by-restore",
                            "with sequence_by, the live rows of a key survive a restore, so a "
                                    + "lower value arriving after it is not kept, and retractions "
                                    + "fall back to the best remaining row")
                    .setupTableSource(
                            SourceTestStep.newBuilder("accounts")
                                    .addSchema(
                                            "customer_id STRING",
                                            "account_id STRING PRIMARY KEY NOT ENFORCED",
                                            "opened_at BIGINT")
                                    .addMode(ChangelogMode.all())
                                    .producedBeforeRestore(
                                            Row.ofKind(RowKind.INSERT, "c1", "a1", 10L),
                                            Row.ofKind(RowKind.INSERT, "c1", "a2", 30L),
                                            Row.ofKind(RowKind.INSERT, "c2", "b1", 5L))
                                    .producedAfterRestore(
                                            Row.ofKind(RowKind.INSERT, "c1", "a3", 20L),
                                            Row.ofKind(RowKind.DELETE, "c1", "a2", 30L),
                                            Row.ofKind(RowKind.DELETE, "c1", "a3", 20L),
                                            Row.ofKind(RowKind.INSERT, "c2", "b2", 6L))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema(
                                            "customer_id STRING PRIMARY KEY NOT ENFORCED",
                                            "account_id STRING",
                                            "opened_at BIGINT")
                                    .addOption("sink-changelog-mode-enforced", "I,UA,D")
                                    .consumedBeforeRestore(
                                            "+I[c1, a1, 10]", "+U[c1, a2, 30]", "+I[c2, b1, 5]")
                                    .consumedAfterRestore(
                                            "+U[c1, a3, 20]", "+U[c1, a1, 10]", "+U[c2, b2, 6]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink SELECT * FROM DEDUPLICATE("
                                    + "input => TABLE accounts PARTITION BY customer_id, "
                                    + "keep => 'last', "
                                    + "sequence_by => DESCRIPTOR(opened_at))")
                    .build();
}
