---
title: Table API
weight: 5
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

`Table#materializeInto` declares the query of a `Table` as the definition of a materialized table,
and `execute()` submits the declaration with the semantics of
[`CREATE OR ALTER MATERIALIZED TABLE ... AS <query>`]({{< ref "docs/sql/materialized-table/statements" >}}#or-alter).

# Setup

Continuous refresh jobs need a session cluster as the execution target of the `TableEnvironment`,
and redeploying or suspending a running materialized table needs a savepoint directory
(`execution.checkpointing.savepoint-dir`). See
[Using Table API]({{< ref "docs/sql/materialized-table/deployment" >}}#using-table-api) for the
supported targets. The catalog must supply the storage of the materialized table.

# Creating a Materialized Table

```java
MaterializedTable revenue = tEnv.from("orders")
        .groupBy($("region"))
        .select($("region"), $("amount").sum().as("revenue"))
        .materializeInto("revenue", Duration.ofMinutes(1))
        .execute();
```

The schema is derived from the stored SQL text of the query, and the path is resolved against the
current catalog and database. The freshness is optional and defaults to
[materialized-table.default-freshness.continuous]({{< ref "docs/dev/table/config" >}}#materialized-table-default-freshness-continuous).
The refresh mode is derived from the freshness, unless a [`MaterializedTableDescriptor`](#declaring-a-materialized-table) declares it (see [Refresh Mode]({{< ref "docs/sql/materialized-table/overview" >}}#refresh-mode)).
Full refresh mode needs a workflow scheduler and cannot be used from a plain `TableEnvironment`.

`execute()` uses the default `CreateMode.createOrAlter()`. It creates the materialized table,
redeploys it if it already exists (see [Redeploying](#redeploying)), or, if conversion is
enabled, converts a regular table at the path (see [Converting a Regular Table](#converting-a-regular-table)).
`execute(CreateMode.failIfExists())` instead fails if a table or view already exists at the path.
`execute()` returns once the catalog entry is written and, if a continuous refresh job is started,
once that job has been submitted.

# Declaring a Materialized Table

By using a `MaterializedTableDescriptor` the clauses of the materialized table that the query
doesn't define can be declared.

```java
MaterializedTable ordersCurated = tEnv.from("orders")
        .select($("order_id"), $("region"), $("order_time"), $("amount"))
        .materializeInto(
                "orders_curated",
                MaterializedTableDescriptor.newBuilder()
                        .schema(Schema.newBuilder()
                                .primaryKey("order_id")
                                .watermark("order_time", $("order_time").minus(lit(5).seconds()))
                                .build())
                        .distributedByHash(4, "order_id")
                        .partitionedBy("region")
                        .option("format", "json")
                        .freshness(Duration.ofSeconds(30))
                        .continuousRefresh()
                        .build())
        .execute();
```

A declared schema is merged onto the schema of the query, and every declared physical or persisted
metadata column must be produced by the query. As in every `Schema`, primary key columns must be
`NOT NULL`, the query must produce them as `NOT NULL`, and a schema that declares them again must
use `.notNull()`. See
[CREATE MATERIALIZED TABLE]({{< ref "docs/sql/materialized-table/statements" >}}#create-or-alter-materialized-table)
for the semantics of the clauses.

A start mode additionally passed to `execute(StartMode)` or `execute(CreateMode, StartMode)`
overrides it for that call. If neither sets one,
[materialized-table.default-start-mode]({{< ref "docs/dev/table/config" >}}#materialized-table-default-start-mode)
is recorded.

# Redeploying

`execute()` on an existing materialized table alters it, and a changed query follows the
schema-evolution rules of
[ALTER MATERIALIZED TABLE AS]({{< ref "docs/sql/materialized-table/statements" >}}#as-select_statement-1).
A running continuous refresh job is stopped with a savepoint and restarted without restoring it,
even if the declaration is unchanged, so streaming state is reset. A materialized table in full
refresh mode is altered without touching its refresh workflow.

An existing materialized table keeps its freshness, comment and partition keys, so declared ones are
ignored. Its options, distribution and start mode are replaced by the declared ones. This means
options that the descriptor doesn't declare are removed, the distribution is dropped if the
descriptor declares none, and the default start mode is recorded if none is set. To keep them,
restate them in the descriptor on every redeploy.

If the declared schema starts with a physical column, it replaces the watermark, computed columns,
virtual metadata columns and primary key of the materialized table. Otherwise, the materialized
table keeps its watermark, and computed and virtual metadata columns that the schema no longer
declares, and keeps its primary key unless the schema declares one. For example, the schema of
`orders_curated` above declares no columns, so redeploying it with a different watermark keeps the
old one.

If the changes are rejected, for example because the new query drops a column or the declared
refresh strategy differs from the refresh mode, `execute()` fails and leaves the materialized table
suspended with its previous definition. Resume it with `resume()` before you redeploy, because
redeploying a suspended materialized table keeps it suspended and clears its savepoint.

If the new refresh job starts but the catalog cannot record it, the job is cancelled and the old
job restarts from its savepoint. If that cancel fails, the materialized table is rolled back and
left suspended instead of restarting the old job.

# Converting a Regular Table

If conversion is enabled, `execute()` converts a regular table at the path into a materialized
table, as
[`CREATE OR ALTER MATERIALIZED TABLE`]({{< ref "docs/sql/materialized-table/statements" >}}#converting-a-table-to-a-materialized-table)
does. Enable
[table.materialized-table.conversion-from-table.enabled]({{< ref "docs/dev/table/config" >}}#table-materialized-table-conversion-from-table-enabled)
in `config.yaml` or in the `EnvironmentSettings` passed to `TableEnvironment.create`. With
`StreamTableEnvironment.create`, pass it in the `Configuration` given to
`StreamExecutionEnvironment.getExecutionEnvironment` instead. Setting it through `TableConfig` has
no effect.

# Looking up a Materialized Table

```java
MaterializedTable revenue = tEnv.fromMaterializedTable("revenue");
RefreshStatus status = revenue.getRefreshStatus();
```

`fromMaterializedTable(path)` returns a handle to an existing materialized table, for example one
created in SQL or by another program, and resolves the path like `from(path)`. The handle that
`execute()` returns behaves the same. Every getter reads the catalog at call time and sees changes
made elsewhere. The lookup fails with a `ValidationException` if no materialized table exists at
the path, or if a temporary table or view shadows it.

# Reading a Materialized Table

```java
MaterializedTable bronze = tEnv.fromMaterializedTable("bronze");

// The data of bronze, as a Table that can be used like any other table.
Table bronzeTable = bronze.toTable();

// Queries the data of bronze and prints the result.
bronzeTable.select($("region"), $("amount")).execute().print();

// Declares silver on the data of bronze, which chains the two materialized tables.
MaterializedTable silver = bronzeTable
        .groupBy($("ds"), $("region"))
        .select($("ds"), $("region"), $("amount").sum().as("revenue"))
        .materializeInto("silver")
        .execute();
```

`toTable()` returns the data of a materialized table, so `silver` is refreshed from what `bronze`
has materialized. Like the lookup, it fails if the materialized table no longer exists or is
shadowed.

# Deriving a Definition

```java
MaterializedTable silver = tEnv.fromMaterializedTable("silver");

// The current definition with one option changed. All other clauses are restated as they are.
MaterializedTableDescriptor descriptor = silver.toDescriptor()
        .toBuilder()
        .option("sink.parallelism", "4")
        .build();

// The current query with an additional filter.
Table query = silver.toQuery().where($("revenue").isGreater(0));

// Redeploys silver with the modified query and definition.
query.materializeInto("silver", descriptor).execute();
```

`toQuery()` and `toDescriptor()` return the current query and definition of a materialized table.
The descriptor declares every column, so a query that drops a physical or persisted metadata
column is rejected. Unlike `toTable()`, a table declared on `toQuery()` reads the sources of the
original query.

`toQuery()` plans the stored query text, so every object it references must still resolve under
its original name, including its catalog.

# Explaining a Materialized Table

```java
tEnv.from("orders")
        .groupBy($("region"))
        .select($("region"), $("amount").sum().as("revenue"))
        .materializeInto("revenue")
        .printExplain();

tEnv.fromMaterializedTable("revenue").printExplain();
```

`MaterializedPipeline#explain()` shows the plan that
[`EXPLAIN`]({{< ref "docs/sql/reference/utility/explain" >}}) `CREATE OR ALTER MATERIALIZED TABLE`
shows for the same declaration.

`MaterializedTable#explain()` shows the plan of an `INSERT INTO` the materialized table with its
current query. Like the getters, it reads the definition at call time.

# Altering a Materialized Table

```java
MaterializedTable revenue = tEnv.fromMaterializedTable("revenue");

revenue.alter()
        .query(tEnv.from("orders")
                .where($("amount").isGreater(0))
                .groupBy($("region"))
                .select($("region"), $("amount").sum().as("revenue")))
        .option("sink.rolling-policy.file-size", "256 mb")
        .resetOption("sink.rolling-policy.rollover-interval")
        .execute();
```

`alter()` collects changes, and `execute()` applies them in call order to the current definition
as one `CREATE OR ALTER MATERIALIZED TABLE`, with the effects described in
[Redeploying](#redeploying). Unlike a redeploy, it keeps the start mode, and the options and the
distribution it doesn't edit. An alter that changes nothing leaves the materialized table and its
refresh job untouched. In `explain()`, options that the alter resets still apply to the sink.

`addSchema`, `modifySchema`, `dropColumns`, `dropWatermark`, `dropPrimaryKey` and `dropConstraint`
change the schema like
[`ALTER MATERIALIZED TABLE ... ADD`]({{< ref "docs/sql/materialized-table/statements" >}}#add),
[`MODIFY`]({{< ref "docs/sql/materialized-table/statements" >}}#modify) and
[`DROP`]({{< ref "docs/sql/materialized-table/statements" >}}#drop):

```java
tEnv.fromMaterializedTable("orders_curated")
        .alter()
        .addSchema(Schema.newBuilder()
                .columnByExpression("order_hour", "HOUR(`order_time`)")
                .build())
        .modifySchema(Schema.newBuilder()
                .watermark("order_time", $("order_time").minus(lit(10).seconds()))
                .build())
        .execute();
```

Unlike `ALTER MATERIALIZED TABLE ... ADD`, `addSchema` also accepts physical and persisted metadata
columns, which the new query must produce. All of these methods combine with `query` in one alter.
They apply to the stored schema, so to redefine a column that only the new query produces, declare
it with `addSchema`, and to drop it, leave it out of the query. The edited schema is applied like a
declared schema that starts with a physical column (see [Redeploying](#redeploying)), except that
columns the new query appends stay nullable unless `addSchema` declares them. So declare an
appended primary key column with `.notNull()`.

`distributedBy`, `distributedByHash`, `distributedByRange` and `distributedInto` set the
distribution, like
[`ADD DISTRIBUTION`]({{< ref "docs/sql/materialized-table/statements" >}}#add) if the
materialized table has none and [`MODIFY DISTRIBUTION`]({{< ref "docs/sql/materialized-table/statements" >}}#alter-materialized-table)
otherwise. `dropDistribution` drops it like
[`DROP DISTRIBUTION`]({{< ref "docs/sql/materialized-table/statements" >}}#drop) and fails if there
is no distribution to drop.

# Suspending and Resuming a Materialized Table

```java
MaterializedTable revenue = tEnv.fromMaterializedTable("revenue");

revenue.suspend();
revenue.resume(Map.of("sink.parallelism", "2"));
```

`suspend()` has the semantics of
[`ALTER MATERIALIZED TABLE ... SUSPEND`]({{< ref "docs/sql/materialized-table/statements" >}}#suspend):
a running continuous refresh job is stopped with a savepoint, which needs a savepoint directory
(see [Setup](#setup)), and the materialized table is recorded as suspended.

`resume()` and `resume(options)` have the semantics of
[`ALTER MATERIALIZED TABLE ... RESUME`]({{< ref "docs/sql/materialized-table/statements" >}}#resume).
They start a refresh job that restores the savepoint taken when the refresh job was stopped, by
`suspend()` or by a rejected redeploy. The refresh job starts without state if the materialized
table was altered or redeployed while suspended, or if its refresh job stopped in another way and
the cluster still knows that job. The options apply to this refresh job only and are not stored in
the catalog. `resume()` returns once the refresh job has been submitted, not when it is running.

# Dropping a Materialized Table

```java
boolean dropped = tEnv.dropMaterializedTable("revenue");
```

`dropMaterializedTable(path, ignoreIfNotExists)` has the semantics of
[`DROP MATERIALIZED TABLE`]({{< ref "docs/sql/materialized-table/statements" >}}#drop-materialized-table):
a running continuous refresh job is cancelled before the materialized table is removed from the
catalog. Like `dropTable`, with `ignoreIfNotExists = true`, the default of
`dropMaterializedTable(path)`, it returns `false` if no materialized table exists at the path, even
if a table or view exists there instead.

A handle drops its materialized table with `drop()` or `drop(ignoreIfNotExists)`, which behave like
`dropMaterializedTable` for the handle's identifier, so `drop()` is `drop(true)`.

```java
boolean dropped = tEnv.fromMaterializedTable("revenue").drop();
```

# Limitations

- The query of a refresh job is stored as SQL text, so it must be expressible in SQL. Inline
  functions (unless a custom `SqlFactory` serializes them), tables created from a `TableDescriptor`
  or a `DataStream`, and operations without a SQL form, such as session group windows, fail at
  `materializeInto`.
- As in SQL, referring to temporary tables, views, functions or models is not supported. They are
  not rejected, but a refresh job started from another session can't resolve them.
