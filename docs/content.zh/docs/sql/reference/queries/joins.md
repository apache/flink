---
title: "Join"
weight: 10
type: docs
aliases:
  - /zh/dev/table/streaming/joins.html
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

# Joins

{{< label Batch >}} {{< label Streaming >}}

Flink SQL支持对动态表进行复杂而灵活的连接操作。
为了处理不同的场景，需要多种查询语义，因此有几种不同类型的 Join。

默认情况下，joins 的顺序是没有优化的。表的 join 顺序是在 `FROM` 从句指定的。可以通过把更新频率最低的表放在第一个、频率最高的放在最后这种方式来微调 join 查询的性能。需要确保表的顺序不会产生笛卡尔积，因为不支持这样的操作并且会导致查询失败。

Regular Joins
-------------

Regular join 是最通用的 join 类型。在这种 join 下，join 两侧表的任何新记录或变更都是可见的，并会影响整个 join 的结果。
例如：如果左边有一条新纪录，在 `Product.id` 相等的情况下，它将和右边表的之前和之后的所有记录进行 join。

```sql
SELECT * FROM Orders
INNER JOIN Product
ON Orders.productId = Product.id
```

对于流式查询，regular join 的语法是最灵活的，允许任何类型的更新（插入、更新、删除）输入表。
然而，这种操作具有重要的操作意义：Flink 需要将 Join 输入的两边数据永远保持在状态中。
因此，计算查询结果所需的状态可能会无限增长，这取决于所有输入表的输入数据量。你可以提供一个合适的状态 time-to-live (TTL) 配置来防止状态过大。注意：这样做可能会影响查询的正确性。查看 [查询配置]({{< ref "docs/dev/table/config" >}}#table-exec-state-ttl) 了解详情。

### INNER Equi-JOIN

根据 join 限制条件返回一个简单的笛卡尔积。目前只支持 equi-joins，即：至少有一个等值条件。不支持任意的 cross join 和 theta join。(cross join 指的是类似 `SELECT * FROM table_a CROSS JOIN table_b`，theta join 指的是类似 `SELECT * FROM table_a, table_b`）

```sql
SELECT *
FROM Orders
INNER JOIN Product
ON Orders.product_id = Product.id
```

### OUTER Equi-JOIN

返回所有符合条件的笛卡尔积（即：所有通过 join 条件连接的行），加上所有外表没有匹配到的行。Flink 支持 LEFT、RIGHT 和 FULL outer joins。目前只支持 equi-joins，即：至少有一个等值条件。不支持任意的 cross join 和 theta join。

```sql
SELECT *
FROM Orders
LEFT JOIN Product
ON Orders.product_id = Product.id;

SELECT *
FROM Orders
RIGHT JOIN Product
ON Orders.product_id = Product.id;

SELECT *
FROM Orders
FULL OUTER JOIN Product
ON Orders.product_id = Product.id;
```

Interval Joins
--------------

返回一个符合 join 条件和时间限制的简单笛卡尔积。Interval join 需要至少一个 equi-join 条件和一个 join 两边都包含的时间限定 join 条件。范围判断可以定义成就像一个条件（<, <=, >=, >），也可以是一个 BETWEEN 条件，或者两边表的一个相同类型（即：处理时间 或 事件时间）的[时间属性]({{< ref "docs/concepts/sql-table-concepts/time_attributes" >}}) 的等式判断。

例如：如果订单是在被接收到4小时后发货，这个查询会把所有订单和它们相应的 shipments join 起来。

```sql
SELECT *
FROM Orders o, Shipments s
WHERE o.id = s.order_id
AND o.order_time BETWEEN s.ship_time - INTERVAL '4' HOUR AND s.ship_time
```

下面列举了一些有效的 interval join 时间条件：

- `ltime = rtime`
- `ltime >= rtime AND ltime < rtime + INTERVAL '10' MINUTE`
- `ltime BETWEEN rtime - INTERVAL '10' SECOND AND rtime + INTERVAL '5' SECOND`

对于流式查询，对比 regular join，interval join 只支持有时间属性的非更新表。
由于时间属性是递增的，Flink 从状态中移除旧值也不会影响结果的正确性。

### Outer Interval Join 的提前触发（Early Fire）

默认情况下，outer interval join 会等到未匹配行的时间窗口完全关闭后，才将该行以 null 补齐的形式输出。`EARLY_FIRE` 提示可以缩短这个等待：未匹配的 outer 行会在可配置的 `delay` 之后被推测性地以 null 补齐输出，如果之后在窗口内出现真正的匹配，则会进行更正。这会将仅追加（append-only）的结果变为更新（updating）结果，因此下游 sink 必须能够接受更新。

```sql
SELECT /*+ EARLY_FIRE('delay'='5s') */ o.id, s.ship_time
FROM Orders o
LEFT OUTER JOIN Shipments s
ON o.id = s.order_id
AND o.order_time BETWEEN s.ship_time - INTERVAL '1' HOUR AND s.ship_time
```

当某个订单还没有对应的发货记录时，在 `delay` 时间过去后，join 会输出一次 `+I[id, NULL]`，而不必等到该订单一小时的窗口关闭。如果之后在窗口内到达了一条匹配的发货记录，则该推测行会先被 `-U[id, NULL]` 撤回，再以 `+U[id, ship_time]` 更正。每个 outer 行至多触发一次；该提示不会周期性地输出。

该提示支持以下选项：

| 选项 | 是否必填 | 描述 |
| --- | --- | --- |
| `target` | 否 | 该提示所作用的算子类型。目前仅支持 `interval_join`，其他取值会报错。省略时，该提示作用于 interval join。 |
| `delay` | 是 | 一个至少为 1 毫秒的时间长度（例如 `'5s'`）。在 `rowtime` 模式下从行的时间属性开始计算；在 `proctime` 模式下从该行被处理时的墙上时钟时间开始计算。窗口内没有匹配时，在该延迟过去后输出推测性的 null 补齐行。 |
| `time-mode` | 否 | 取值为 `rowtime` 或 `proctime`，用于控制延迟是相对水位线（`rowtime`）还是相对墙上时钟（`proctime`）来计算。事件时间 join 默认为 `rowtime`，处理时间 join 默认为 `proctime`。在事件时间 join 上设置 `'time-mode'='proctime'` 会改为按墙上时钟触发提前触发，适用于水位线稀疏或停滞的场景；匹配和状态清理仍按事件时间进行，并且 join 会在每一侧输入上额外维护状态，用于记录待触发的提前触发。在处理时间 join 上设置 `'time-mode'='rowtime'` 会报错。 |

该提示仅对 outer join（`LEFT`、`RIGHT`、`FULL`）生效。在 inner join 以及窗口跨度为负的 join 上会被忽略，这些情况仍保持仅追加。在批模式下，该提示在所有 join 上都会被忽略。

与其他查询提示一样，`EARLY_FIRE` 只作用于其所在[查询块]({{< ref "docs/sql/reference/queries/hints" >}}#什么是查询块)中的 join，写在外层查询上的提示不会作用于子查询中的 join。提前触发的 join 输出的是更新结果，因此它的输出不能作为另一个 interval join 的输入（interval join 只接受仅追加的输入），这样的查询会在规划阶段失败。

**注意：** `EARLY_FIRE` 与 `table.exec.emit.early-fire.*` 配置无关，后者用于控制窗口聚合的提前触发，而非 interval join。

Temporal Joins
--------------

时态表（Temporal table）是一个随时间变化的表：在 Flink 中被称为[动态表]({{< ref "docs/concepts/sql-table-concepts/dynamic_tables" >}})。时态表中的行与一个或多个时间段相关联，所有 Flink 中的表都是时态的（Temporal）。
时态表包含一个或多个版本的表快照，它可以是一个变化的历史表，跟踪变化（例如，数据库变化日志，包含所有快照）或一个变化的维度表，也可以是一个将变更物化的维表（例如，存放最终快照的数据表）。

### 事件时间 Temporal Join

基于事件时间的 Temporal join 允许对[版本表]({{< ref "docs/concepts/sql-table-concepts/versioned_tables" >}})进行 join。
这意味着一个表可以使用变化的元数据来丰富，并在某个时间点检索其具体值。

Temporal Joins 使用任意表（左侧输入/探测端）的每一行与版本表中对应的行进行关联（右侧输入/构建端）。
Flink 使用 `SQL:2011标准` 中的 `FOR SYSTEM_TIME AS OF` 语法去执行操作。
Temporal join 的语法如下：

```sql
SELECT [column_list]
FROM table1 [AS <alias1>]
[LEFT] JOIN table2 FOR SYSTEM_TIME AS OF table1.{ proctime | rowtime } [AS <alias2>]
ON table1.column-name1 = table2.column-name1
```

有了事件时间属性（即：rowtime 属性），就能检索到过去某个时间点的值。
这允许在一个共同的时间点上连接这两个表。
版本表将存储自最后一个 watermark 以来的所有版本（按时间标识）。

例如，假设我们有一个订单表，每个订单都有不同货币的价格。
为了正确地将该表统一为单一货币（如美元）,每个订单都需要与下单时相应的汇率相关联。

```sql
-- Create a table of orders. This is a standard
-- append-only dynamic table.
CREATE TABLE orders (
    order_id    STRING,
    price       DECIMAL(32,2),
    currency    STRING,
    order_time  TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '15' SECOND
) WITH (/* ... */);

-- Define a versioned table of currency rates. 
-- This could be from a change-data-capture
-- such as Debezium, a compacted Kafka topic, or any other
-- way of defining a versioned table. 
CREATE TABLE currency_rates (
    currency STRING,
    conversion_rate DECIMAL(32, 2),
    update_time TIMESTAMP(3) METADATA FROM 'value.source.timestamp' VIRTUAL,
    WATERMARK FOR update_time AS update_time - INTERVAL '15' SECOND,
    PRIMARY KEY(currency) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'value.format' = 'debezium-json'
   /* ... */
);

SELECT 
     order_id,
     price,
     orders.currency,
     conversion_rate,
     order_time
FROM orders
LEFT JOIN currency_rates FOR SYSTEM_TIME AS OF orders.order_time
ON orders.currency = currency_rates.currency;

order_id  price  currency  conversion_rate  order_time
========  =====  ========  ===============  =========
o_001     11.11  EUR       1.14             12:00:00
o_002     12.51  EUR       1.10             12:06:00

```

**注意：** 事件时间 temporal join 是通过左和右两侧的 watermark 触发的；
这里的 `INTERVAL` 时间减法用于等待后续事件，以确保 join 满足预期。
请确保 join 两边设置了正确的 watermark 。

**Note:** Probe-side (left) records that arrive late (their event time is less than or equal to the current watermark) are dropped on arrival and counted by the `numLateRecordsDropped` operator metric. They are not joined or emitted, not even as null-padded results for `LEFT JOIN`, because the matching build-side version may already have been cleaned up.

**注意：** 事件时间 temporal join 需要包含主键相等的条件，即：`currency_rates` 表的主键 `currency_rates.currency` 包含在条件 `orders.currency = currency_rates.currency` 中。

与 [regular joins](#regular-joins) 相比，就算 build side（例子中的 currency_rates 表）发生变更了，之前的 temporal table 的结果也不会被影响。
与 [interval joins](#interval-joins) 对比，temporal join没有定义join的时间窗口。
Probe side （例子中的 orders 表）的记录总是在 time 属性指定的时间与 build side 的版本行进行连接。因此，build side 表的行可能已经过时了。
随着时间的推移，不再被需要的记录版本（对于给定的主键）将从状态中删除。

### 处理时间 Temporal Join

基于处理时间的 temporal join 使用处理时间属性将数据与外部版本表（例如 mysql、hbase）的最新版本相关联。

通过定义一个处理时间属性，这个 join 总是返回最新的值。可以将 build side 中被查找的表想象成一个存储所有记录简单的 `HashMap<K,V>`。
这种 join 的强大之处在于，当无法在 Flink 中将表具体化为动态表时，它允许 Flink 直接针对外部系统工作。

下面这个处理时间 temporal join 示例展示了一个追加表 `orders` 与 `LatestRates` 表进行 join。
`LatestRates` 是一个最新汇率的维表，比如 HBase 表，在 `10:15`，`10:30`，`10:52`这些时间，`LatestRates` 表的数据看起来是这样的：

```sql
10:15> SELECT * FROM LatestRates;

currency   rate
======== ======
US Dollar   102
Euro        114
Yen           1

10:30> SELECT * FROM LatestRates;

currency   rate
======== ======
US Dollar   102
Euro        114
Yen           1

10:52> SELECT * FROM LatestRates;

currency   rate
======== ======
US Dollar   102
Euro        116     <==== changed from 114 to 116
Yen           1
```

`LastestRates` 表的数据在 `10:15` 和 `10:30` 是相同的。
欧元（Euro）的汇率（rate）在 `10:52` 从 114 变更为 116。

`Orders` 表示支付金额的 `amount` 和`currency`的追加表。
例如：在 `10:15` ，有一个金额为 `2 Euro` 的 order。

```sql
SELECT * FROM Orders;

amount currency
====== =========
     2 Euro             <== arrived at time 10:15
     1 US Dollar        <== arrived at time 10:30
     2 Euro             <== arrived at time 10:52
```

给出下面这些表，我们希望所有 `Orders` 表的记录转换为一个统一的货币。

```text
amount currency     rate   amount*rate
====== ========= ======= ============
     2 Euro          114          228    <== arrived at time 10:15
     1 US Dollar     102          102    <== arrived at time 10:30
     2 Euro          116          232    <== arrived at time 10:52
```

目前，temporal join 还不支持与任意 view/table 的最新版本 join 时使用 `FOR SYSTEM_TIME AS OF` 语法。可以像下面这样使用 temporal table function 语法来实现（时态表函数）:

```sql
SELECT
  o_amount, r_rate
FROM
  Orders,
  LATERAL Rates(o_proctime)
WHERE
  r_currency = o_currency
```

**注意** Temporal join 不支持与 table/view 的最新版本进行 join 时使用 `FOR SYSTEM_TIME AS OF` 语法是出于语义考虑，因为左流的连接处理不会等待 temporal table 的完整快照，这可能会误导生产环境中的用户。处理时间 temporal join 使用 temporal table function 也存在相同的语义问题，但它已经存在了很长时间，因此我们从兼容性的角度支持它。

processing-time 的结果是不确定的。
processing-time temporal join 常常用在使用外部系统来丰富流的数据。（例如维表）

与 [regular joins](#regular-joins) 的差异，就算 build side（例子中的 currency_rates 表）发生变更了，之前的 temporal table 结果也不会被影响。
与 [interval joins](#interval-joins) 的差异，temporal join 没有定义数据连接的时间窗口。即：旧数据没存储在状态中。

### Temporal Table Function Join

使用 [temporal table function]({{< ref "docs/concepts/sql-table-concepts/temporal_table_function" >}}) 去 join 表的语法和 [Table Function](#table-function) 相同。

注意：目前只支持 inner join 和 left outer join。

假设`Rates`是一个 temporal table function，这个 join 在 SQL 中可以被表达为：

```sql
SELECT
  o_amount, r_rate
FROM
  Orders,
  LATERAL Rates(o_proctime)
WHERE
  r_currency = o_currency
```

上述 temporal table DDL 和 temporal table function 的主要区别在于：

- SQL 中可以定义 temporal table DDL，但不能定义 temporal table 函数;
- temporal table DDL 和 temporal table function 都支持 temporal join 版本表，但只有 temporal table function 可以 temporal join 任何表/视图的最新版本（即"处理时间 Temporal Join"）。

LATERAL SNAPSHOT Join
--------------

{{< label Streaming >}} {{< label Batch >}}

A `LATERAL SNAPSHOT` join is a *stream enrichment* join that augments an append-only table with the current state of an updating table.
As in the [temporal joins](#temporal-joins), the enriched (left) input is called the *probe side* and the enriching (right) input is called the *build side*.
Every probe-side row is joined with the build-side state that is current at the time the row is processed.

For example, the following query enriches an append-only stream of `orders` (the probe side) with the conversion rate from an updating `currency_rates` table (the build side) that is current when the order is processed:

```sql
-- probe side: append-only stream of orders
-- order_id | currency | amount | order_time
-- ---------+----------+--------+-----------
--        1 | EUR      |     10 |      10:15
--        2 | EUR      |     10 |      10:31
--        3 | USD      |     20 |      11:00

-- build side: updating currency rates (upsert on currency)
-- currency | rate | update_time
-- ---------+------+------------
-- EUR      | 1.1  |       10:00
-- USD      | 1.0  |       10:00
-- EUR      | 1.2  |       10:30

SELECT o.order_id, o.currency, o.amount, r.rate
FROM orders AS o
JOIN LATERAL SNAPSHOT(input => TABLE currency_rates, on_time => DESCRIPTOR(update_time)) AS r
ON o.currency = r.currency;

order_id  currency  amount  rate
========  ========  ======  ====
       1  EUR           10  1.1   -- rate as of 10:00
       2  EUR           10  1.2   -- rate as of 10:30
       3  USD           20  1.0   -- rate as of 10:00
```

*Important:* The `LATERAL SNAPSHOT` join is non-deterministic. The order with `order_id = 2` could also have been joined with the `10:00` version of `EUR`. The result depends on the order in which the operator processes its inputs, which cannot be controlled.

**When to use it**

The `LATERAL SNAPSHOT` join is designed for enrichment scenarios where the other temporal joins are a poor fit:

- **The build side does not receive continuous updates.** An event-time temporal join only emits a joined row once the combined watermark of both inputs has passed the event time of the probe-side row. A build side that does not continuously produce records, and therefore does not advance its watermark, stalls the join and lets probe-side state accumulate. A `LATERAL SNAPSHOT` join keeps making progress even when the build side is idle.
- **Low latency is required.** An event-time temporal join holds back probe-side rows until the watermark catches up, which adds latency. After the initial load phase, the `LATERAL SNAPSHOT` join immediately joins a probe-side row when it arrives.
- **The build side has no primary key.** Event-time and processing-time temporal joins require the build side to have a primary key that appears in the equi-join condition. A `LATERAL SNAPSHOT` join has no such requirement; neither the probe side nor the build side needs a primary key.

**How the join works**

A `LATERAL SNAPSHOT` join operates in two phases to avoid joining probe-side rows against an incomplete build side: it first loads the build side up to a well-defined point in time (the *load phase*) before it starts joining (the *join phase*).

During the *load phase*, the operator accumulates the build-side changes into state until the load-completion condition is met, without emitting any results yet. Probe-side rows that arrive during the load phase are buffered. The load phase completes when one of the following occurs:

- the build-side watermark reaches a configured `load_completed_time`. This time is either explicitly set by the user, or, if `load_completed_time` is not provided, automatically set to the wall-clock time when the query is compiled, or
- as a fallback, the `load_completed_idle_timeout` elapses in processing time without the build-side watermark advancing (which handles build sides that become idle during start-up).

When the load phase completes, the operator transitions to the *join phase*: all buffered probe-side rows are joined against the current build-side state and emitted. 
From then on, each probe-side row is joined and emitted immediately against the build-side state that is current at that moment. 
Build-side changes continue to be applied to the state and become visible to subsequent probe-side rows once the build-side watermark advances. The two changes of an update usually become visible together.

The load phase is what distinguishes a `LATERAL SNAPSHOT` join from the [processing-time temporal join](#processing-time-temporal-join), which has been disabled for Flink SQL. The processing-time temporal join starts joining immediately at query start, so early probe-side rows are joined against whatever build-side data happens to have been loaded so far, producing missing or stale results that depend on the order in which the inputs are read. By first loading the build side, a `LATERAL SNAPSHOT` join avoids this problem.

**Completing the load phase for static or nearly-static build sides**

The event-time gate (build-side watermark reaches `load_completed_time`) works well when the build side keeps producing records and advancing its watermark. 
Build sides that are *static* (loaded once, then silent) or *nearly static* (infrequent updates) are common for reference data such as currency rates, product catalogs, or feature tables.
Since watermarks only advance when new records with larger event times arrive, such inputs may take a long time to (or never) produce a watermark that reaches `load_completed_time`.
This leaves the join **stuck in the load phase indefinitely**: probe-side rows keep buffering, state keeps growing, and no results are ever emitted.

Picking a `load_completed_time` that both sits above the build side's real event times and is guaranteed to be reached by its watermark is difficult and requires insight into the data: set it too low and the join flips before the build side is fully loaded (probe rows are joined against an incomplete build side); set it too high and the join never flips.

If the build-side input is truly static and its source connector supports it, configure the connector to run in **bounded mode**. 
When the source finishes reading, it advances the watermark to its maximum value, which completes the load phase.

If the build side is not truly static or the connector does not support a bounded mode, set **`load_completed_idle_timeout`**. 
It is a processing-time (wall-clock) safety net that is independent of event-time progress: the operator flips from load to join once the build-side watermark has not advanced for the configured duration, so it triggers the flip during a genuine stall — exactly the situation a static or idle build side ends up in once it has been fully read.
Choose the timeout larger than any expected pause in the build side's changes during start-up — if it fires while the backlog is still being read, the join flips against an incomplete build side.
`load_completed_idle_timeout` is **not set by default**, so you must set it explicitly if your build side may become static or idle during start-up.

If a `LATERAL SNAPSHOT` join produces no output, first check whether it is stuck in the load phase using the metrics below, then set `load_completed_idle_timeout`.

**Syntax**

The build side is wrapped in the `SNAPSHOT` table function, which is called with `LATERAL`. The outer (probe-side) table must be an append-only table. 
Both `INNER JOIN` and `LEFT [OUTER] JOIN` are supported. An equality predicate is recommended but not required: the `ON` clause may contain equality and non-equi predicates in any combination. In streaming mode, a join with at least one equality predicate is partitioned on the join key and runs in parallel, whereas a join without one runs single-threaded; prefer an equality predicate for better performance. In batch mode, a join without an equality predicate uses a broadcast nested-loop join that keeps the probe side parallel.

```sql
SELECT [column_list]
FROM probe_table
[LEFT] JOIN LATERAL SNAPSHOT(
    input                        => TABLE build_table,
    [ on_time                    => DESCRIPTOR(<rowtime_column>), ]
    [ load_completed_time        => <timestamp_ltz>, ]
    [ load_completed_idle_timeout => <interval>, ]
    [ state_ttl                  => <interval> ]) AS s
ON probe_table.col = s.col
```

The `SNAPSHOT` function accepts the following arguments:

| Argument | Type | Required | Description                                                                                                                                                                                                                                                                                                                                                 |
| --- | --- | --- |-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `input` | TABLE | yes | The build-side table. It may use any changelog mode (inserts, updates, and deletes).                                                                                      |
| `on_time` | DESCRIPTOR | no | Declares a build-side rowtime column. Its watermark completes the load phase (see `load_completed_time`) and triggers the application of build-side changes. The referenced column must exist in `input` and be a `TIMESTAMP` or `TIMESTAMP_LTZ` column (up to precision 3) that is declared as a [watermarked rowtime attribute]({{< ref "docs/concepts/sql-table-concepts/time_attributes" >}}#event-time). The argument is **required for streaming queries**. |
| `load_completed_time` | TIMESTAMP_LTZ(3) | no | The build-side event time that completes the load phase. If omitted, the load phase completes once the build-side watermark reaches the wall-clock time at which the query was compiled.                                                                                                                                                                                             |
| `load_completed_idle_timeout` | INTERVAL | no | A processing-time fallback to complete the load phase. The transition to the join phase happens when the build-side watermark does not advance for more than the configured interval.                                                                                                                                                                           |
| `state_ttl` | INTERVAL | no | Retention time for build-side state. Join keys that are not accessed within this duration become eligible for eviction. Only applied during the join phase. Defaults to the pipeline's [state TTL]({{< ref "docs/dev/table/config" >}}#table-exec-state-ttl).                                                                                               |

`on_time`, `load_completed_time`, `load_completed_idle_timeout`, and `state_ttl` only affect streaming execution and are ignored in batch mode (see **Batch mode** below).

**Result and state characteristics**

The result is append-only and preserves the probe-side time attributes. A build-side rowtime attribute that is projected into the output is materialized as a regular `TIMESTAMP` and is no longer a time attribute. Probe-side watermarks are forwarded downstream during the join phase; build-side watermarks are consumed internally and are not propagated.

Because rows are joined against the build-side state that is current at processing time, the result is **not deterministic**. A given probe-side row may be joined with different build-side versions across different runs, depending on the relative timing of the two inputs. Probe and build-side inputs can be configured with watermark alignment to keep the two inputs roughly aligned on event time, so that a probe-side row tends to be joined with build-side changes of a similar event time. This is a best-effort alignment and does not make the result deterministic.

The build-side state grows with the number of distinct build-side keys, and during the load phase the buffered probe-side rows add to the state footprint until the operator transitions to the join phase. Use `state_ttl` to bound the build-side state for keys that are no longer updated or joined. Without an equality predicate the join has no join key, so all build-side rows share a single state entry; `state_ttl` can then only evict the whole build side at once, once it has been idle (no probe- or build-side activity) for longer than the TTL, rather than per key. You can reduce the amount of data that is buffered and processed during the load phase by configuring scan start offsets on the build and probe-side inputs, for example with a `scan.startup.*` [dynamic table option hint]({{< ref "docs/sql/reference/queries/hints" >}}#dynamic-table-options).

**Monitoring**

The operator exposes metrics that help you understand which phase the join is in and whether it is making progress. They are reported under the operator's [metric group]({{< ref "docs/ops/metrics" >}}) alongside the standard operator metrics.

| Metric | Type | Description |
| --- | --- | --- |
| `currentPhase` | Gauge | The current phase: `0` = load phase, `1` = join phase. A value stuck at `0` means the load phase has not completed. |
| `currentBuildSideWatermark` | Gauge | The highest build-side watermark observed (epoch milliseconds). In the load phase the flip happens once this reaches `load_completed_time`. A value that stops advancing below `load_completed_time` is the signature of a static or idle build side that might not complete the load phase on its own. |
| `currentProbeSideWatermark` | Gauge | The latest probe-side watermark observed (epoch milliseconds). Probe-side watermarks are held back during the load phase and forwarded during the join phase. |
| `numProbeSideRecordsBuffered` | Gauge | The number of probe-side rows currently buffered. This grows during the load phase and drops to zero shortly after the flip to the join phase. |
| `numStateTtlEvictions` | Counter | The number of build-side keys evicted from state by `state_ttl`. Only advances during the join phase. |
| `maxJoinFanOut` | Gauge | The largest number of joined rows emitted for a single probe-side row. |
| `avgJoinFanOut` | Gauge | The average number of joined rows emitted per probe-side row. |
| `numUnmatchedProbeRecords` | Counter | The number of probe-side rows that found no build-side match. For an `INNER JOIN` these produce no output; for a `LEFT JOIN` they are emitted null-padded. |
| `numUnmatchedBuildRetractions` | Counter | The number of build-side retractions (`-U`/`-D`) for a row that was not present in state. Retractions of rows with a `NULL` in a join key compared with `=` are not counted, since such rows are never stored. |

To diagnose a join that emits no output, check `currentPhase` first. If it is `0` while `numProbeSideRecordsBuffered` keeps growing, the join is stuck in the load phase. 
Compare `currentBuildSideWatermark` against your `load_completed_time`: if the build-side watermark has stopped advancing below it, the build side has become static or idle and the event-time gate will never be crossed. 
Set `load_completed_idle_timeout` as described above to let the load phase complete.

On a query restart, the metric values are not restored: counters restart at zero and the watermark and buffer gauges are re-populated as new records and watermarks arrive. 
The phase, however, is restored from state.

**Batch mode**

In batch mode, a `LATERAL SNAPSHOT` join is executed as a regular (`INNER` or `LEFT`) join between the probe side and the complete build side. Batch execution reads the entire build side before joining, so there is no load phase and no incremental state build-up. The streaming-specific arguments (`on_time`, `load_completed_time`, `load_completed_idle_timeout`, and `state_ttl`) are accepted but have no effect, and the build side does not need to declare a watermark or provide a `on_time`.

Because every probe-side row is joined against the final, complete build side, the batch result is **deterministic**.

Lookup Join
--------------

lookup join 通常用于使用从外部系统查询的数据来丰富表。join 要求一个表具有处理时间属性，另一个表由查找源连接器（lookup source connnector）支持。

lookup join 和上面的 [处理时间 Temporal Join](#processing-time-temporal-join) 语法相同，右表使用查找源连接器支持。

下面的例子展示了 lookup join 的语法。

```sql
-- Customers is backed by the JDBC connector and can be used for lookup joins
CREATE TEMPORARY TABLE Customers (
  id INT,
  name STRING,
  country STRING,
  zip STRING
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysqlhost:3306/customerdb',
  'table-name' = 'customers'
);

-- enrich each order with customer information
SELECT o.order_id, o.total, c.country, c.zip
FROM Orders AS o
  JOIN Customers FOR SYSTEM_TIME AS OF o.proc_time AS c
    ON o.customer_id = c.id;
```

在上面的示例中，Orders 表由保存在 MySQL 数据库中的 Customers 表数据来丰富。带有后续 process time 属性的 `FOR SYSTEM_TIME AS OF` 子句确保在联接运算符处理 `Orders` 行时，`Orders` 的每一行都与 join 条件匹配的 Customer 行连接。它还防止连接的 `Customer` 表在未来发生更新时变更连接结果。lookup join 还需要一个强制的相等连接条件，在上面的示例中是 `o.customer_id = c.id`。

数组展开
--------------

返回给定数组中每个元素的新行。尚不支持 `WITH ORDINALITY`（会额外生成一个标识顺序的整数列）展开。

```sql
SELECT order_id, tag
FROM Orders CROSS JOIN UNNEST(tags) AS t (tag)
```

Table Function
--------------

将表与表函数的结果联接。左侧（外部）表的每一行都与表函数的相应调用产生的所有行相连接。[用户自定义表函数]({{< ref "docs/dev/table/functions/udfs" >}}#table-functions) 必须在使用前注册。

### INNER JOIN

如果表函数调用返回一个空结果，那么左表的这行数据将不会输出。

```sql
SELECT order_id, res
FROM Orders,
LATERAL table_func(order_id) t(res)
```

### LEFT OUTER JOIN

如果表函数调用返回了一个空结果，则保留相应的行，并用空值填充未关联到的结果。当前，针对 lateral table 的 left outer join 需要 ON 子句中有一个固定的 TRUE 连接条件。

```sql
SELECT order_id, res
FROM Orders
LEFT OUTER JOIN LATERAL table_func(order_id) t(res)
  ON TRUE
```

{{< top >}}
