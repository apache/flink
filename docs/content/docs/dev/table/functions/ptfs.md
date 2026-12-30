---
title: "Process Table Functions"
weight: 52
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

# Process Table Functions (PTFs)

Process Table Functions (PTFs) are the most powerful function kind for Flink SQL and Table API. They enable implementing
user-defined operators that can be as feature-rich as built-in operations. PTFs can take (partitioned) tables to produce
a new table. They have access to Flink's managed state, event-time and timer services, and underlying table changelogs.

Conceptually, a PTF is itself a [user-defined function]({{< ref "docs/dev/table/functions/udfs" >}}) that is a superset of all
other user-defined functions. It maps zero, one, or multiple tables to zero, one, or multiple rows (or structured types).
Scalar arguments are supported. Due to its stateful nature, implementing aggregating behavior is possible as well.

A PTF enables the following tasks:
- Apply transformations on each row of a table.
- Logically partition the table into distinct sets and apply transformations per set.
- Store seen events for repeated access.
- Continue the processing at a later point in time enabling waiting, synchronization, or timeouts.
- Buffer and aggregate events using complex state machines or rule-based conditional logic.

{{< top >}}

Polymorphic Table Functions
---------------------------

The PTF query syntax and semantics are derived from SQL:2016's *Polymorphic Table Functions*.
Detailed information on the expected behavior and integration of polymorphic table functions within the SQL language can
be found in [ISO/IEC 19075-7:2021 (Part 7)](https://www.iso.org/standard/78938.html). A publicly available
summary is provided in [Section 3](https://sigmodrecord.org/publications/sigmodRecord/1806/pdfs/08_Industry_Michels.pdf)
of the related SIGMOD paper.

While both share the same abbreviation (*PTF*), process table functions in Flink enhance polymorphic table functions by
incorporating Flink-specific features, such as state management, time, and timer services. Call characteristics, including
table arguments with row or set semantics, descriptor arguments, and processing concepts related to virtual processors,
are aligned with the SQL standard.

{{< top >}}

Motivating Examples
-------------------

The following examples demonstrate how a PTF can accept and transform tables. The `@ArgumentHint` specifies that the function
accepts a table as an argument, rather than just a scalar row value. In both examples, the `eval()` method is invoked for
each row in the input table. Additionally, the `@ArgumentHint` not only indicates that the function can process a table,
but also defines how the function interprets the table - whether using row or set semantics.

### Greeting

An example that adds a greeting to each incoming customer.

{{< tabs "0137eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
import org.apache.flink.table.annotation.*;
import org.apache.flink.table.api.*;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import static org.apache.flink.table.api.Expressions.*;

// A PTF that takes a table argument, conceptually viewing the table as a row.
// The result is never stateful and derived purely based on the current row.
public static class Greeting extends ProcessTableFunction<String> {
    public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
        collect("Hello " + input.getFieldAs("name") + "!");
    }
}

TableEnvironment env = TableEnvironment.create(...);

// Call the PTF with row semantics "inline" (without registration) in Table API
env.fromValues("Bob", "Alice", "Bob")
  .as("name")
  .process(Greeting.class)
  .execute()
  .print();

// For SQL, register the PTF upfront
env.executeSql("CREATE VIEW Names(name) AS VALUES ('Bob'), ('Alice'), ('Bob')");
env.createFunction("Greeting", Greeting.class);

// Call the PTF with row semantics in SQL
env.executeSql("SELECT * FROM Greeting(TABLE Names)").print();
```
{{< /tab >}}
{{< /tabs >}}

The results of both Table API and SQL look similar to:

```text
+----+--------------------------------+
| op |                         EXPR$0 |
+----+--------------------------------+
| +I |                     Hello Bob! |
| +I |                   Hello Alice! |
| +I |                     Hello Bob! |
+----+--------------------------------+
```

### Greeting with Memory

An example that adds a greeting for each incoming customer, taking into account whether the customer has been greeted
previously.

{{< tabs "0237eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
import org.apache.flink.table.annotation.*;
import org.apache.flink.table.api.*;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import static org.apache.flink.table.api.Expressions.*;

// A PTF that takes a table argument, conceptually viewing the table as a set.
// The result can be stateful and derived based on the current row and/or
// previous rows in the set.
// The call's partitioning defines the size of the set.
public static class GreetingWithMemory extends ProcessTableFunction<String> {
  public static class CountState {
    public long counter = 0L;
  }

  public void eval(@StateHint CountState state, @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input) {
    state.counter++;
    collect("Hello " + input.getFieldAs("name") + ", your " + state.counter + " time?");
  }
}

TableEnvironment env = TableEnvironment.create(...);

// Call the PTF with set semantics "inline" (without registration) in Table API
env.fromValues("Bob", "Alice", "Bob")
  .as("name")
  .partitionBy($("name"))
  .process(GreetingWithMemory.class)
  .execute()
  .print();

// For SQL, register the PTF upfront
env.executeSql("CREATE VIEW Names(name) AS VALUES ('Bob'), ('Alice'), ('Bob')");
env.createFunction("GreetingWithMemory", GreetingWithMemory.class);

// Call the PTF with set semantics in SQL
env.executeSql("SELECT * FROM GreetingWithMemory(TABLE Names PARTITION BY name)").print();
```
{{< /tab >}}
{{< /tabs >}}

The results of both Table API and SQL look similar to:

```text
+----+--------------------------------+--------------------------------+
| op |                           name |                         EXPR$0 |
+----+--------------------------------+--------------------------------+
| +I |                            Bob |        Hello Bob, your 1 time? |
| +I |                          Alice |      Hello Alice, your 1 time? |
| +I |                            Bob |        Hello Bob, your 2 time? |
+----+--------------------------------+--------------------------------+
```

### Greeting with Follow Up

An example that adds a greeting for each incoming customer and sends out a follow-up notification after some time. The
example illustrates the use of time and unnamed timers.

{{< tabs "0337eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
import org.apache.flink.table.annotation.*;
import org.apache.flink.table.api.*;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import static org.apache.flink.table.api.Expressions.*;

// A stateful PTF with event-time timers.
// Every incoming row not only greets the customer but also registers a timer to follow
// up on the customer after 1 minute.
public static class GreetingWithFollowUp extends ProcessTableFunction<String> {
  public static class StayState {
    public String name;
    public long counter = 0L;
  }

  public void eval(
    Context ctx,
    @StateHint StayState state,
    @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input
  ) {
    state.name = input.getFieldAs("name");
    state.counter++;
    collect("Hello " + state.name + ", your " + state.counter + " time?");

    TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
    timeCtx.registerOnTime(timeCtx.time().plus(Duration.ofMinutes(1)));
  }

  public void onTimer(StayState state) {
    collect("Hello " + state.name + ", I hope you enjoyed your stay! "
      + "Please let us know if there’s anything we could have done better.");
    }
}

TableEnvironment env = TableEnvironment.create(...);

// Create a watermarked table with events from Bob and Alice
env.createTable(
  "Names",
  TableDescriptor.forConnector("datagen")
    .schema(
      Schema.newBuilder()
        .column("ts", "TIMESTAMP_LTZ(3)")
        .column("random", "INT")
        .columnByExpression("name", "IF(random % 2 = 0, 'Bob', 'Alice')")
        .watermark("ts", "ts - INTERVAL '1' SECOND")
        .build())
    .option("rows-per-second", "1")
    .build());

// Call the PTF in Table API and pass the watermarked time column
env.from("Names")
  .partitionBy($("name"))
  .process(GreetingWithFollowUp.class, descriptor("ts").asArgument("on_time"))
  .execute()
  .print();

// For SQL, register the PTF upfront
env.createFunction("GreetingWithFollowUp", GreetingWithFollowUp.class);

// Call the PTF in SQL and pass the watermarked time column
env.executeSql("SELECT * FROM GreetingWithFollowUp(input => TABLE Names PARTITION BY name, on_time => DESCRIPTOR(ts))").print();
```
{{< /tab >}}
{{< /tabs >}}

The results of both Table API and SQL look similar to:

```text
+----+--------------------------------+--------------------------------+-------------------------+
| op |                           name |                         EXPR$0 |                 rowtime |
+----+--------------------------------+--------------------------------+-------------------------+
| +I |                            Bob |        Hello Bob, your 1 time? | 2025-03-27 07:38:31.134 |
| +I |                            Bob |        Hello Bob, your 2 time? | 2025-03-27 07:38:31.134 |
| +I |                          Alice |      Hello Alice, your 1 time? | 2025-03-27 07:38:31.134 |
| +I |                          Alice |      Hello Alice, your 2 time? | 2025-03-27 07:38:31.134 |
...
| +I |                            Bob | Hello Bob, I hope you enjoy... | 2025-03-27 07:39:31.134 |
| +I |                          Alice | Hello Alice, I hope you enj... | 2025-03-27 07:39:31.134 |
| +I |                            Bob | Hello Bob, I hope you enjoy... | 2025-03-27 07:39:31.135 |
```

{{< top >}}

Table Semantics and Virtual Processors
--------------------------------------

PTFs can produce a new table by consuming tables as arguments. For scalability, input tables are distributed across
so-called "virtual processors". A virtual processor, as defined by the SQL standard, executes a PTF instance and has
access only to a portion of the entire table. The argument declaration decides about the size of the portion and
co-location of data. Conceptually, tables can be processed either "per row" (i.e. with row semantics) or "per set"
(i.e. with set semantics).

{{<img alt="PTF Table Semantics" src="/fig/table-streaming/ptf_table_semantics.png" width="80%">}}

*Note*: Accessing, in this context, means that the individual rows are streamed through the virtual processor. It is
the responsibility of the PTF to store past events for repeated access using state.

### Table Argument with Row Semantics

A PTF that takes a table with row semantics assumes that there is no correlation between rows and each row can be
processed independently. The framework is free in how to distribute rows across virtual processors and each virtual
processor has access only to the currently processed row.

### Table Argument with Set Semantics

A PTF that takes a table with set semantics assumes that there is a correlation between rows. When calling the function,
the PARTITION BY clause defines the columns for correlation. The framework ensures that all rows belonging to same set
are co-located. A PTF instance is able to access all rows belonging to the same set. In other words: The virtual processor
is scoped by a key context.

It is also possible not to provide a key (if the argument is declared with `ArgumentTrait.OPTIONAL_PARTITION_BY`), in
which case only one virtual processor handles the entire table, thereby losing scalability benefits.

### Table Argument with Broadcast Semantics

A PTF that takes at least one table with row or set semantics can additionally take a table with broadcast semantics.
Every row of a broadcast table is sent to all virtual processors, independently of any key partitioning. Broadcast tables
are intended for low-throughput data such as rules, configuration, or control events. They enable parameterizing a
PTF instance during runtime, avoiding downtime due to restarts.

See [Broadcast State](#broadcast-state) for more information.

Call Syntax
-----------

When invoking a PTF, the system automatically adds implicit arguments for state and time management alongside the
user-defined input arguments.

Given a PTF `TableFilter` that has been implemented as:

{{< tabs "0437eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<threshold INT, score BIGINT>")
public static class TableFilter extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input, int threshold) {
    long score = input.getFieldAs("score");
    if (score > threshold) {
      collect(Row.of(threshold, score));
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The effective call signature is:
```text
TableFilter(input => {TABLE, ROW SEMANTIC TABLE}, threshold => INT NOT NULL, on_time => DESCRIPTOR, uid => STRING)
```

Both `on_time` and `uid` are optional by default. The `on_time` is required if time semantics are needed. The `uid` must
be provided for stateful transformations.

Both SQL and Table API users can call the function using either position-based or name-based syntax. For better readability
and future function evolution, we recommend the name-based syntax. It offers better support for optional arguments and
eliminates the need to maintain a specific argument order.

SQL:
```text
-- Position-based
SELECT * FROM TableFilter(TABLE t, 100)
SELECT * FROM TableFilter(TABLE t, 100, DEFAULT, 'my-ptf')
SELECT * FROM TableFilter(TABLE t, 100, DEFAULT, DEFAULT)

-- Name-based
SELECT * FROM TableFilter(input => TABLE t, threshold => 100)
SELECT * FROM TableFilter(input => TABLE t, uid => 'my-ptf')
```

Table API:
```java
// Position-based
env.from("t").process(TableFilter.class, 100)
env.from("t").process(TableFilter.class, 100, null, "my-ptf")
env.from("t").process(TableFilter.class, 100, null, null)

// Name-based
env.from("t").process(TableFilter.class, lit(100).asArgument("threshold"))
env.from("t").process(TableFilter.class, lit(100).asArgument("threshold"), lit("my-ptf").asArgument("uid"))

// Fully name-based (including the table itself)
env.fromCall(
  TableFilter.class,
  env.from("t").asArgument("input"),
  lit(100).asArgument("threshold"),
  lit("my-ptf").asArgument("uid"))
```

### Function Chaining

Multiple PTFs can be invoked after each other.

In SQL, we recommend using common table expressions (i.e., WITH) to enhance code readability by applying the Divide and
Conquer strategy, breaking the problem down into smaller, more manageable parts:
```text
WITH
ptf1 AS (
  SELECT * FROM f1(input => TABLE t PARTITION BY name, on_time => DESCRIPTOR(ts))
),
ptf2 AS (
  SELECT * FROM f2(input => TABLE ptf1 PARTITION BY name, on_time => DESCRIPTOR(rowtime))
)
SELECT * FROM ptf2;
```

In the Table API, the framework enables a consecutive application of functions:
```java
env.from("t")
  .partitionBy($("name"))
  .process("f1", descriptor("ts").asArgument("on_time"))
  .partitionBy($("name"))
  .process("f2", descriptor("rowtime").asArgument("on_time"))
```

{{< top >}}

Implementation Guide
--------------------

{{< hint info >}}
PTFs follow similar implementation principles as other user-defined functions in Flink. Please see
[implementation guide for user-defined functions]({{< ref "docs/dev/table/functions/udfs" >}}#implementation-guide)
for more details. This page focuses on PTF specifics.
{{< /hint >}}

In order to define a process table function, one has to extend the base class `ProcessTableFunction` in `org.apache.flink.table.functions`
and implement an evaluation method named `eval(...)`. The `eval()` method declares the supported input arguments, and
state entries in case of stateful PTF.

The signature for `eval()` should follow the pattern:
```text
eval( <context>? , <state entry>* , <call argument>* )
```

The evaluation method must be declared publicly and should not be static. Overloading is not supported.

For storing a user-defined function in a catalog, the class must have a default constructor and must be instantiable during
runtime. Anonymous, inline functions in Table API can only be persisted if the function object is not stateful (i.e. containing
only transient and static fields).

### Data Types

By default, input and output data types are automatically extracted using reflection. This includes the generic argument
`T` of the class for determining an output data type. Input arguments are derived from the `eval()` method. If the reflective
information is not sufficient, it can be supported and enriched with `@FunctionHint`, `@ArgumentHint`, and
`@DataTypeHint` annotations.

In contrast to scalar functions, the evaluation method itself must not have a return type, instead, table functions provide
a `collect(T)` method that can be called within the evaluation method for emitting zero, one, or more records. A returned
record may consist of one or more fields. If an output record consists of only a single field, the structured record can
be omitted, and a scalar value can be emitted that will be implicitly wrapped into a row by the runtime.

The following examples show how to specify data types:

{{< tabs "0537eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that accepts two scalar INT arguments and emits them as an implicit ROW<INT>
class AdditionFunction extends ProcessTableFunction<Integer> {
  public void eval(Integer a, Integer b) {
    collect(a + b);
  }
}

// Function that produces an explicit ROW<i INT, s STRING> from scalar arguments,
// the function hint helps in declaring the row's fields
@DataTypeHint("ROW<i INT, s STRING>")
class DuplicatorFunction extends ProcessTableFunction<Row> {
  public void eval(Integer i, String s) {
    collect(Row.of(i, s));
    collect(Row.of(i, s));
  }
}

// Function that accepts a scalar DECIMAL(10, 4) and emits it as
// an explicit ROW<DECIMAL(10, 4)>
@FunctionHint(output = @DataTypeHint("ROW<d DECIMAL(10, 4)>"))
class DuplicatorFunction extends ProcessTableFunction<Row> {
  public void eval(@DataTypeHint("DECIMAL(10, 4)") BigDecimal d) {
    collect(Row.of(d));
    collect(Row.of(d));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### Arguments

The `@ArgumentHint` annotation enables declaring the name, data type, and traits of each argument.

In most cases, the system can automatically infer the name and data type reflectively, so they do not need to be
specified. However, traits must be provided explicitly, particularly when defining the argument's kind. The argument
of a PTF can be set to `ArgumentTrait.SCALAR`, `ArgumentTrait.ROW_SEMANTIC_TABLE`, or `ArgumentTrait.SET_SEMANTIC_TABLE`. By default,
arguments are treated as scalar values.

The following examples show usages of the `@ArgumentHint` annotation:

{{< tabs "0637eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that has two arguments:
// "input_table" (a table with set semantics) and "threshold" (a scalar value)
class ThresholdFunction extends ProcessTableFunction<Integer> {
  public void eval(
    // For table arguments, a data type for Row is optional (leading to polymorphic behavior)
    @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE, name = "input_table") Row t,
    // Scalar arguments require a data type either explicit or via reflection
    @ArgumentHint(value = ArgumentTrait.SCALAR, name = "threshold") Integer threshold
  ) {
    int amount = t.getFieldAs("amount");
    if (amount >= threshold) {
      collect(amount);
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Table Arguments

The traits `ArgumentTrait.SET_SEMANTIC_TABLE` and `ArgumentTrait.ROW_SEMANTIC_TABLE` define table arguments.

Table arguments can declare a concrete data type (of either row or structured type) or accept any type of row in a
polymorphic fashion.

{{< hint warning >}}
The `Row` class might be declared by a table argument or scalar argument.

For scalar arguments, the data type must be fully specified and values have to be
provided, e.g. `f(my_scalar_arg => ROW(12)`.

For table arguments, a full data type is optional and expects a table instead of one row,
e.g. `f(my_table_arg => TABLE t)`.
{{< /hint >}}

{{< tabs "0737eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function with explicit table argument type of row
class MyPTF extends ProcessTableFunction<String> {
  public void eval(
    Context ctx,
    @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE, type = @DataTypeHint("ROW<s STRING>")) Row t
  ) {
    TableSemantics semantics = ctx.tableSemanticsFor("t");
    // Always returns "ROW < s STRING >"
    semantics.dataType();
    ...
  }
}

// Function with explicit table argument type of structured type "Customer"
class MyPTF extends ProcessTableFunction<String> {
  public void eval(
    Context ctx,
    @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE) Customer c
  ) {
    TableSemantics semantics = ctx.tableSemanticsFor("c");
    // Always returns structured type of "Customer"
    semantics.dataType();
    ...
  }
}

// Function with polymorphic table argument
class MyPTF extends ProcessTableFunction<String> {
  public void eval(
    Context ctx,
    @ArgumentHint(value = ArgumentTrait.SET_SEMANTIC_TABLE) Row t
  ) {
    TableSemantics semantics = ctx.tableSemanticsFor("t");
    // Always returns "ROW" but content depends on the table that is passed into the call
    semantics.dataType();
    ...
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### Context

A `Context` can be added as a first argument to the `eval()` method for additional
information about the input tables and other services provided by the framework.

{{< tabs "0837eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that accesses the Context for reading the PARTITION BY columns and
// excluding them when building a result string
class ConcatNonKeysFunction extends ProcessTableFunction<String> {
  public void eval(Context ctx, @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row inputTable) {
    TableSemantics semantics = ctx.tableSemanticsFor("inputTable");

    List<Integer> keys = Arrays.asList(semantics.partitionByColumns());

    return IntStream.range(0, inputTable.getArity())
      .filter(pos -> !keys.contains(pos))
      .mapToObj(inputTable::getField)
      .map(Object::toString)
      .collect(Collectors.joining(", "));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

State
-----

A PTF that takes set semantic tables can be stateful. Intermediate results can be buffered,
cached, aggregated, or simply stored for repeated access. A function can have one or more state
entries which are managed by the framework. Flink takes care of storing and restoring those
during failures or restarts (i.e. Flink managed state).

A state entry is partitioned by a key and cannot be accessed globally. The partitioning (or a
single partition in case of no partitioning) is defined by the corresponding function call. In
other words: Similar to how a virtual processor has access only to a portion of the entire table,
a PTF has access only to a portion of the entire state defined by the PARTITION BY clause. In
Flink, this concept is also known as keyed state.

State entries can be added as a mutable parameter to the `eval()` method. In order to
distinguish them from call arguments, they must be declared before any other argument, but after
an optional `Context` parameter. Furthermore, they must be annotated either via `@StateHint` or declared
as part of `@FunctionHint(state = ...)`.

For read and write access, only row or structured types (i.e. POJOs with default constructor)
qualify as a data type. If no state is present, all fields are set to null (in case of a row
type) or fields are set to their default value (in case of a structured type). For state
efficiency, it is recommended to keep all fields nullable.

The data type of a state entry can't change once a job has stored state for it. See
[Changing a Process Table Function]({{< ref "docs/ops/upgrading" >}}#changing-a-process-table-function)
for the changes that keep the state of a PTF.

{{< tabs "0937eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that counts and stores its intermediate result in the CountState object
// which will be persisted by Flink
class CountingFunction extends ProcessTableFunction<String> {
  public static class CountState {
    public long count = 0L;
  }

  public void eval(
    @StateHint CountState memory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    memory.count++;
    collect("Seen rows: " + memory.count);
  }
}

// Function that waits for a second event coming in
class CountingFunction extends ProcessTableFunction<String> {
  public static class SeenState {
    public String first;
  }

  public void eval(
    @StateHint SeenState memory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    if (memory.first == null) {
      memory.first = input.toString();
    } else {
      collect("Event 1: " + memory.first + " and Event 2: " + input.toString());
    }
  }
}

// Function that uses Row for state
class CountingFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint(type = @DataTypeHint("ROW<count BIGINT>")) Row memory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    Long newCount = 1L;
    if (memory.getField("count") != null) {
      newCount += memory.getFieldAs("count");
    }
    memory.setField("count", newCount);
    collect("Seen rows: " + newCount);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### State TTL

A time-to-live (TTL) duration can be specified for each state entry, and Flink's state backend will automatically clean
up the entry once the TTL expires.

The `@StateHint(ttl = "...")` annotation specifies a minimum time interval for how long idle state (i.e., state which was not
updated by a create or write operation) will be retained. State will never be cleared until it was idle for less than the
minimum time, and will be cleared at some time after it was idle.

Use TTL for being able to efficiently manage an ever-growing state size or for complying with data protection requirements.

The cleanup is based on processing time, which effectively corresponds to the wall clock time as defined by `System.currentTimeMillis()`.

The provided string must use Flink's duration syntax (e.g., "3 days", "45 min", "3 hours", "60 s"). If no unit is specified,
the value is interpreted as milliseconds. The TTL setting on a state entry has higher precedence than the global state TTL
configuration `table.exec.state.ttl` for the entire pipeline.

By default, the TTL is set to `Long.MAX_VALUE` to allow for future adjustment of a reasonable value in the state layout.
If state size is a concern and TTL is unnecessary, it can be set to 0, effectively excluding the TTL from the state layout.

{{< tabs "1037eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function with 3 state entries each using a different TTL.
class CountingFunction extends ProcessTableFunction<String> {
  public void eval(
    Context ctx,
    @StateHint(ttl = "1 hour") SomeState shortTermState,
    @StateHint(ttl = "1 day") SomeState longTermState,
    @StateHint SomeState infiniteState, // potentially influenced by table.exec.state.ttl
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    ...
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### Large State

Flink's state backends provide different types of state to efficiently handle large state.

Every state entry can store data ranging from a single scalar, a composite type, or even a whole list or map. What
differs is *how* the data is accessed:

- **Eager value state**: The value follows a Read-Modify-Write cycle. On access the complete value is deserialized, and
  on update it is serialized again - regardless of how much of it is actually read or changed.
- **Value view** (`org.apache.flink.table.api.dataview.ValueView`): A value with lazy access. The complete value
  is only deserialized on read and serialized on update.
- **List view** (`org.apache.flink.table.api.dataview.ListView`): A list of values with lazy access for each element,
  supporting operations like appending, removing, and iterating.
- **Map view** (`org.apache.flink.table.api.dataview.MapView`): A map (key-value pair) with lazy access for each pair,
  supporting efficient lookups, modifications, and removal of individual entries.

By default, a state entry in a PTF is represented as eager value state. Value state is not limited to a single scalar. It can also
hold a whole list or map (for example a `Row` or POJO with an `ARRAY` or `MAP` field). In that case the *complete* collection is
deserialized when `eval()` is called and serialized again when it returns, no matter how many elements are actually accessed.

{{< tabs "2739eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that stores a whole list as eager value state.
// The entire list is deserialized on entry and serialized on exit of every call.
class HistoryFunction extends ProcessTableFunction<String> {
  public static class MyState {
    public List<String> events = new ArrayList<>();
  }

  public void eval(
    @StateHint MyState memory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    memory.events.add(input.getFieldAs("eventId"));
    collect("Seen " + memory.events.size() + " events");
  }
}
```
{{< /tab >}}
{{< /tabs >}}

`ValueView`, `ListView`, and `MapView` are the lazy counterparts. They provide direct views to the underlying Flink
state backend and are preferred over eager value state, especially when state is accessed conditionally or is too large
to fit into memory.

For example, a `ValueView` only deserializes its value when `ValueView#getValue` is called and only serializes it when
`ValueView#setValue` or `ValueView#clear` is called. A `ListView` appends or iterates elements without materializing the
full list, and a `MapView` accesses a value via `MapView#get` by only deserializing the value associated with the
specified key. This allows for efficient access to individual entries without needing to load the entire collection.

{{< hint info >}}
State TTL is applied individually to each entry in a list or map, allowing for fine-grained expiration control over state
elements.
{{< /hint >}}

The following example demonstrates how to declare and use a `ValueView` for counting events per user.

{{< tabs "2837eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that uses a value view for counting events per user with lazy state access
class CountingFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint ValueView<Integer> count,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    Integer currentCount = count.getValue();
    if (currentCount == null) {
      currentCount = 0;
    }
    count.setValue(currentCount + 1);
    collect("Count for user: " + (currentCount + 1));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The `ValueView` value type is reflectively extracted. If reflection is not feasible - such as when a `Row` object is
involved - a type hint can be provided. In contrast to list and map views, the hint defines the value type directly.

{{< tabs "2937eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that uses a value view of a row
class CountingFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint(type = @DataTypeHint("ROW<count INT>")) ValueView<Row> count,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    Row v = count.getValue();
    Integer c = (v == null) ? 0 : v.getFieldAs("count");
    count.setValue(Row.of(c + 1));
    collect("Count for user: " + (c + 1));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The following example demonstrates how to declare and use a `MapView`. It assumes the PTF processes a table with the
schema `(userId, eventId, ...)`, partitioned by `userId`, with a high cardinality of distinct `eventId` values. For this
use case, it is generally recommended to partition the table by both `userId` and `eventId`. For example purposes, the
large state is stored as a map state.

{{< tabs "1837eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that uses a map view for storing a large map for an event history per user
class LargeHistoryFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint MapView<String, Integer> largeMemory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    String eventId = input.getFieldAs("eventId");
    Integer count = largeMemory.get(eventId);
    if (count == null) {
      largeMemory.put(eventId, 1);
    } else {
      if (count > 1000) {
        collect("Anomaly detected: " + eventId);
      }
      largeMemory.put(eventId, count + 1);
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

Similar to other data types, reflection is used to extract the necessary type information. If reflection is not
feasible - such as when a `Row` object is involved - type hints can be provided. Use the `ARRAY` data type for list views
and the `MAP` data type for map views.

{{< tabs "1937eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that uses a list view of rows
class LargeHistoryFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint(type = @DataTypeHint("ARRAY<ROW<s STRING, i INT>>")) ListView<Row> largeMemory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    ...
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### Efficiency and Design Principles

A stateful function also means that data layout and data retention should be well thought
through. An ever-growing state can happen by an unlimited number of partitions (i.e. an open
keyspace) or even within a partition. Consider setting a `@StateHint(ttl = ... )` or
call `Context.clearAllState()` eventually.

{{< tabs "1137eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that waits for a second event coming in BUT with better state efficiency
class CountingFunction extends ProcessTableFunction<String> {
  public static class SeenState {
    public String first;
  }

  public void eval(
    Context ctx,
    @StateHint(ttl = "1 day") SeenState memory,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    if (memory.first == null) {
      memory.first = input.toString();
    } else {
      collect("Event 1: " + memory.first + " and Event 2: " + input.toString());
      ctx.clearAllState();
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

We recommend the use of the [`VARIANT`]({{< ref "docs/sql/reference/data-types" >}}#variant) data type for future schema
evolution. For example, a `ValueView<Variant>` can lazily store semi-structured data whose schema may
change over time:

{{< tabs "3037eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that lazily stores the latest semi-structured payload per key
class VariantFunction extends ProcessTableFunction<String> {
  public void eval(
    @StateHint ValueView<Variant> last,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    Variant previous = last.getValue();
    last.setValue(input.getFieldAs("payload"));
    collect(previous == null ? "First payload" : "Updated payload");
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

Time and Timers
---------------

A PTF natively supports event time. Time-based operations can be accessed via `Context#timeContext(Class)`.

The time context is always scoped to the currently processed event. The event could be either the current input row
or a firing timer.

Timestamps for time and timers can be represented as either `java.time.Instant`, `java.time.LocalDateTime`, or `Long`.
These timestamps are based on milliseconds since the epoch and do not account for the local session timezone. The time
class can be passed as an argument to `timeContext()`.

### Time

Every PTF takes an optional `on_time` argument. The `on_time` argument in the function call declares the time attribute
column for which a watermark has been declared. When processing a table's row, this timestamp can be accessed via
`TimeContext#time()` and the watermark via `TimeContext#currentWatermark()`/`TimeContext#tableWatermark()`
respectively.

Specifying an `on_time` argument in the function call instructs the framework to return a `rowtime` column in the
function's output for subsequent time-based operations.

SQL syntax for declaring an `on_time` attribute:
```text
SELECT * FROM f(..., on_time => DESCRIPTOR(`my_timestamp`));
```

Table API for declaring an `on_time` attribute:
```java
.process(MyFunction.class, ..., descriptor("my_timestamp").asArgument("on_time"));
```

The `ArgumentTrait.REQUIRE_ON_TIME` makes the `on_time` argument mandatory if necessary.

Once an `on_time` argument is provided, timers can be used. The following motivating example illustrates how `eval()` and
`onTimer()` work together:

{{< tabs "1237eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that sends out a ping for the given key.
// The ping is sent one minute after the last event for this key was observed.
public static class PingLaterFunction extends ProcessTableFunction<String> {
  public void eval(
    Context ctx,
    @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.REQUIRE_ON_TIME}) Row input
    ) {
      TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
      // Replaces an existing timer and thus potentially resets the minute if necessary
      timeCtx.registerOnTime("ping", timeCtx.time().plus(Duration.ofMinutes(1)));
    }

    public void onTimer(OnTimerContext onTimerCtx) {
        collect("ping");
    }
}

TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

// Create a table of watermarked events
env.executeSql(
  "CREATE TABLE Events (ts TIMESTAMP_LTZ(3), id STRING, val INT, WATERMARK FOR ts AS ts - INTERVAL '2' SECONDS) " +
    "WITH ('connector' = 'datagen')");

// Use Expressions.descriptor("ts") to mark the "on_time" argument in Table API
env.from("Events")
  .partitionBy($("id"))
  .process(PingLaterFunction.class, descriptor("ts").asArgument("on_time"))
  .execute()
  .print();

// For SQL register the function and pass the DESCRIPTOR argument
env.createFunction("PingLaterFunction", PingLaterFunction.class);
env.executeSql("SELECT * FROM PingLaterFunction(input => TABLE Events PARTITION BY id, on_time => DESCRIPTOR(`ts`))").print();
```
{{< /tab >}}
{{< /tabs >}}

The result will look similar to:

```text
| op |                             id |                         EXPR$0 |                 rowtime |
+----+--------------------------------+--------------------------------+-------------------------+
| +I | a1b9204c341c2d136c7d494fe29... |                           ping | 2025-03-26 16:56:47.842 |
| +I | 45a864eed208f4c0eebb40d55fd... |                           ping | 2025-03-26 16:56:47.842 |
| +I | 2039c6d08896a3255b9bfc38ad0... |                           ping | 2025-03-26 16:56:47.842 |
| +I | 41a9269ed057793a0ea97c31f61... |                           ping | 2025-03-26 16:56:47.842 |
```

With the `on_time` attribute declared, the output includes a `rowtime` column at the end. This column represents another
watermarked time attribute, which can be used for subsequent PTF calls or time-based operations. The data type of `rowtime`
is derived from the input's time attribute.

#### Current Timestamp

`TimeContext#time()` returns the timestamp of the currently processed event.

An event can be either the row of a table or a firing timer:

*1. Row event timestamp*

The timestamp of the row currently being processed within the `eval()` method.

Powered by the function call's `on_time` argument, this method will return the content of the referenced time attribute
column. Returns `null` if the `on_time` argument doesn't reference a time attribute column in the currently processed
table.

*2. Timer event timestamp*

The timestamp of the firing timer currently being processed within the `onTimer()` method.

#### Table Watermark

`TimeContext#tableWatermark()` returns the event-time watermark of the input table currently being processed.

Watermarks are generated in sources and sent through the topology for advancing the logical clock. The current watermark
of an input table is the minimum watermark of all upstream Flink subtasks producing the table.

In multi-input scenarios, each input table can have its own independent watermark. This method returns the watermark
specific to the input table that is currently being processed in the `eval()` method, rather than the global minimum
watermark across all input tables (which is returned by `currentWatermark()`).

This is particularly useful for late event detection on a per-input basis.

It returns the current watermark of the input table being processed. `null` if called within the `onTimer()` method or a
watermark has not yet been received from all upstream Flink subtasks producing the table.

#### Current Watermark

`TimeContext#currentWatermark()` returns the current event-time watermark at this PTF instance.

Watermarks are generated in sources and sent through the topology for advancing the logical clock. The current watermark
of a PTF instance is the global minimum watermark of all input tables (i.e., across all upstream Flink subtasks and
table partitions).

This method returns the current watermark of the Flink subtask that evaluates the PTF. Thus, the returned timestamp
represents the entire Flink subtask, independent of the currently processed input table and partition. This behavior is
similar to a call to `SELECT CURRENT_WATERMARK(...)` in SQL.

It returns the current watermark at the PTF instance across all upstream Flink subtasks and table partitions. A `null`
value is returned if no minimum logical time could be calculated across all inputs; this happens during startup
or recovery when one or more active (i.e. not idle) inputs haven't sent a watermark yet.

### Timers

A PTF that takes set semantic tables can support timers. Timers allow for continuing the processing at a later point in
time. This makes waiting, synchronization, or timeouts possible. A timer fires for the registered time when the watermark
progresses the logical clock.

Timers can be named (`TimeContext#registerOnTime(String, TimeType)`) or unnamed (`TimeContext#registerOnTime(TimeType)`).
The name of a timer can be useful for replacing or deleting an existing timer, or for identifying multiple timers via
`OnTimerContext#currentTimer()` when they fire.

An `onTimer()` method must be declared next to the `eval()` method for reacting to timer events. The signature of the
`onTimer()` method must contain an optional `OnTimerContext` followed by all state entries (as declared in the `eval()`
method).

The signature for `onTimer()` should follow the pattern:
```java
onTimer( <on timer context>? , <state entry>* )
```

Flink takes care of storing and restoring timers during failures or restarts. Thus, timers are a special kind of state.
Similarly, timers are scoped to a virtual processor defined by the `PARTITION BY` clause. A timer can only be registered
and deleted in the current virtual processor.

The following example illustrates how to register and clear timers:

{{< tabs "1337eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that waits for a second event or timeouts after 60 seconds
class TimerFunction extends ProcessTableFunction<String> {
  public static class SeenState {
    public String seen = null;
  }

  public void eval(
    Context ctx,
    @StateHint SeenState memory,
    @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row input
  ) {
    TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
      if (memory.seen == null) {
        memory.seen = input.getField(0).toString();
        timeCtx.registerOnTime("timeout", timeCtx.time().plusSeconds(60));
      } else {
        collect("Second event arrived for: " + memory.seen);
        ctx.clearAll();
      }
  }

  public void onTimer(OnTimerContext onTimerCtx, SeenState memory) {
    collect("Timeout for: " + memory.seen);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

### Handling of Late Records

A late record is a record with a time attribute value that is less than or equal to the current
watermark. PTFs handle late records just like non-late records by calling the `eval()` method. If
the `on_time` argument is specified, the late timestamp is preserved in the output. This behavior is
the same for PTFs with row and set semantics.

Registering a timer for a time that is less than or equal to the current watermark is allowed.
If registered from within `eval()`, the timer fires on the next watermark advance. If registered
from within `onTimer()`, the timer fires immediately after the current timer finishes. Note that
unconditionally re-registering a past-time timer from within `onTimer()` causes an infinite loop.

### Efficiency and Design Principles

Registering too many timers might affect performance. An ever-growing timer state can happen
by an unlimited number of partitions (i.e. an open keyspace) or even within a partition. Thus,
reduce the number of registered timers to a minimum and consider cleaning up timers if they are
not needed anymore via `Context#clearAllTimers()` or `TimeContext#clearTimer(String)`.

{{< top >}}

Ordering
--------

A PTF that takes a table with set semantics can optionally specify an ORDER BY clause in the
function call to define the order in which rows are processed within each partition. The ORDER BY
clause guarantees that rows are delivered to the eval() method in the specified order.

The ORDER BY clause requires that the first column is a time attribute column (i.e., a
TIMESTAMP or TIMESTAMP_LTZ column with a watermark declaration). The first ORDER BY column must
be specified in ascending order. This ensures that rows are processed in event-time order.
Additional columns can be specified as secondary sort keys to define the ordering of
rows with the same timestamp.

{{< tabs "2137eeed-order-by-syntax" >}}
{{< tab "SQL" >}}
```sql
SELECT * FROM my_ptf(
  input_table => TABLE source_table
    PARTITION BY user_id
    ORDER BY (event_time ASC, priority DESC NULLS FIRST)
)
```
{{< /tab >}}
{{< tab "Java" >}}
```java
env.from("source_table")
  .partitionBy($("user_id"))
  .orderBy($("event_time").asc(), $("priority").desc())
  .process(MyPTF.class, descriptor("event_time").asArgument("on_time"))
```
{{< /tab >}}
{{< /tabs >}}

### Difference Between ORDER BY and on_time Argument

While both ORDER BY and the `on_time` argument relate to time attributes, they serve
different purposes:

- **on_time**: Declares which time attribute column powers the time context (`TimeContext#time()`) and
  output timestamp. It does NOT affect the processing order of rows.
- **ORDER BY**: Physically buffers and sorts rows within each partition to guarantee ordered delivery
  to the eval() method. If both ORDER BY and `on_time` are specified for the same table argument, they
  must reference the same time attribute column.

### Ordering Guarantees and Late Events

When ORDER BY is specified on a time attribute column, the framework maintains a sort buffer
per partition and input table to reorder out-of-order events. The sort buffer is flushed when the
watermark for the given input table advances, at which point all buffered rows with timestamps
less than or equal to the watermark are delivered to the eval() method in sorted order. Late
events (arriving after the watermark) are dropped to maintain the ordering guarantee.

This pattern is particularly useful for the built-in [`FROM_CHANGELOG`]({{< ref "docs/sql/reference/queries/changelog" >}}#from_changelog) PTF, which converts an append-only CDC stream into a changelog. Combining `PARTITION BY` on the primary key with `ORDER BY` on the event-time column reorders out-of-order CDC events per key before the conversion operations are applied.

The following example demonstrates ordered processing with secondary sorting. First, the function implementation:

```java
// Function that processes events in order and captures the ordering
public static class OrderedProcessor extends ProcessTableFunction<List<Event>> {
  public record Event(Integer score, Instant ts) {}

  public static class BufferState {
    // Stores all input events that enter the eval() after sorting
    public List<Event> events = new ArrayList<>();
  }

  public void eval(
    Context ctx,
    @StateHint BufferState state,
    @ArgumentHint(SET_SEMANTIC_TABLE) Row input
  ) {
    // Optional: Access ordering information at runtime
    TableSemantics semantics = ctx.tableSemanticsFor("input");
    int[] orderColumns = semantics.orderByColumns();
    SortDirection[] directions = semantics.orderByDirections();

    // Buffer the incoming row
    state.events.add(new Event(input.getFieldAs("score"), input.getFieldAs("ts")));

    // Emit current buffer state
    collect(state.events);
  }
}
```

The function can be called using either SQL or Table API:

{{< tabs "2237eeed-order-by-example" >}}
{{< tab "SQL" >}}
```sql
-- Create a watermarked table
CREATE TABLE Events (
  name STRING,
  score INT,
  ts TIMESTAMP_LTZ(3),
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) WITH (
  'connector' = 'datagen'
);

-- Register the function
CREATE FUNCTION OrderedProcessor AS 'org.example.OrderedProcessor';

-- Use ORDER BY with primary and secondary sort columns
SELECT * FROM OrderedProcessor(
  input => TABLE Events
    PARTITION BY name
    ORDER BY (ts ASC, score DESC)
);
```
{{< /tab >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

// Create a watermarked table
env.executeSql(
  "CREATE TABLE Events (" +
    "name STRING, " +
    "score INT, " +
    "ts TIMESTAMP_LTZ(3), " +
    "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND" +
  ") WITH ('connector' = 'datagen')"
);

// Use orderBy() with primary and secondary sort columns
env.from("Events")
  .partitionBy($("name"))
  .orderBy($("ts").asc(), $("score").desc())
  .process(OrderedProcessor.class)
  .execute()
  .print();
```
{{< /tab >}}
{{< /tabs >}}

In this example:
- Events are first sorted by `ts` (ascending), ensuring event-time order
- Events with the same timestamp are then sorted by `score`
- Late events (with timestamp less than the watermark) are automatically dropped
- The `TableSemantics` API provides runtime access to the ordering configuration
- The output is an ever-growing list of sorted input events

{{< top >}}

Multiple Tables
---------------

A PTF can process multiple tables simultaneously. This enables a variety of use cases, including:

- Implementing **custom joins** that efficiently manage state.
- Enriching the main table with information from dimension tables as **side inputs**.
- Sending **control events** to the keyed virtual processor during runtime.

The `eval()` method can specify multiple table arguments to support multiple inputs. All table arguments must be declared
with set semantics and use consistent partitioning. In other words, the number of columns and their data types in the
`PARTITION BY` clause must match across all involved table arguments. Tables with [broadcast semantics](#broadcast-state)
are excluded from this rule. They can be declared next to a table with row semantics or one or more tables with set
semantics.

Rows from either input are passed to the function one at a time. Thus, only one table argument is non-null at a time. Use
null checks to determine which input is currently being processed.

{{< hint warning >}}
The system decides which input row is streamed through the virtual processor next. If not handled properly in the PTF,
this can lead to race conditions between inputs and, consequently, to non-deterministic results. It is recommended to
design the function in such a way that the join is either time-based (i.e., waiting for all rows to arrive up to a given
watermark) or condition-based, where the PTF buffers one or more input rows until a specific condition is met.
{{< /hint >}}

### Example: Custom Join

The following example illustrates how to implement a custom join between two tables:

{{< tabs "2137eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

env.executeSql("CREATE VIEW Visits(name) AS VALUES ('Bob'), ('Alice'), ('Bob')");
env.executeSql("CREATE VIEW Purchases(customer, item) AS VALUES ('Alice', 'milk')");

env.createFunction("Greeting", GreetingWithLastPurchase.class);

env
  .executeSql("SELECT * FROM Greeting(TABLE Visits PARTITION BY name, TABLE Purchases PARTITION BY customer)")
  .print();

// --------------------
// Function declaration
// --------------------

// Function that greets a customer and suggests the last purchase made, if available.
public static class GreetingWithLastPurchase extends ProcessTableFunction<String> {

  // Keep the last purchased item in state
  public static class LastItemState {
    public String lastItem;
  }

  // The eval() method takes two @ArgumentHint(SET_SEMANTIC_TABLE) arguments
  public void eval(
      @StateHint LastItemState state,
      @ArgumentHint(SET_SEMANTIC_TABLE) Row visit,
      @ArgumentHint(SET_SEMANTIC_TABLE) Row purchase) {

    // Process row from table Purchases
    if (purchase != null) {
      state.lastItem = purchase.getFieldAs("item");
    }

    // Process row from table Visits
    else if (visit != null) {
      if (state.lastItem == null) {
        collect("Hello " + visit.getFieldAs("name") + ", let me know if I can help!");
      } else {
        collect("Hello " + visit.getFieldAs("name") + ", here to buy " + state.lastItem + " again?");
      }
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The result will look similar to:

```text
+----+--------------------------------+--------------------------------+--------------------------------+
| op |                           name |                       customer |                         EXPR$0 |
+----+--------------------------------+--------------------------------+--------------------------------+
| +I |                            Bob |                            Bob | Hello Bob, let me know if I... |
| +I |                          Alice |                          Alice | Hello Alice, here to buy mi... |
| +I |                            Bob |                            Bob | Hello Bob, let me know if I... |
+----+--------------------------------+--------------------------------+--------------------------------+
```

### Broadcast State

Broadcast state enables patterns such as a **rule engine** where rules are dynamically updated at runtime, or **dynamic
configuration** that influences the processing of the main table(s).

Broadcast state is tightly coupled to a broadcast semantic table. A table argument declared with `ArgumentTrait.BROADCAST_SEMANTIC_TABLE`
defines a broadcast semantic table, which acts as a "side" or "control" input. Every row of a broadcast table is
sent to *all* virtual processors, regardless of any `PARTITION BY` clause. A PTF can store this broadcast information in
state entries declared with `@StateHint(StateKind.BROADCAST)`. This *broadcast state* is shared across all sets and can
be read when processing rows from the main table(s).

The following example filters a stream of sentences using a dynamically updated list of bad words. The list is broadcast
to all virtual processors, and processing the rows of the main table is embarrassingly parallelizable.

{{< tabs "5a6f7b2c-7c1e-4a8e-9f2a-2b3c4d5e6f70" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

env.executeSql("CREATE VIEW Sentences(sentence) AS VALUES ('Hello World'), ('Bad words are bad')");
env.executeSql("CREATE VIEW BadWords(word) AS VALUES ('bad')");

env.createFunction("RuleFilter", RuleFilter.class);

env
  .executeSql("SELECT * FROM RuleFilter(data => TABLE Sentences, rules => TABLE BadWords)")
  .print();

// --------------------
// Function declaration
// --------------------

// Function that filters sentences based on a dynamic set of rules
public static class RuleFilter extends ProcessTableFunction<String> {

  public void eval(
      @StateHint(StateKind.BROADCAST) MapView<String, Boolean> badWords,
      @ArgumentHint(ROW_SEMANTIC_TABLE) Row data,
      @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rules
  ) throws Exception {
    // Process row from table BadWords: write access to broadcast state
    if (rules != null) {
      badWords.put(rules.getFieldAs("word"), true);
      return;
    }

    // Process row from table Sentences: read access to broadcast state
    String sentence = data.getFieldAs("sentence");
    for (String word : sentence.toLowerCase().split(" ")) {
      if (badWords.contains(word)) {
        return;
      }
    }
    collect(sentence);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The result will look similar to:

```text
+----+--------------------------------+
| op |                         EXPR$0 |
+----+--------------------------------+
| +I |                    Hello World |
+----+--------------------------------+
```

{{< hint warning >}}
Similar to other multi-table PTFs, the system decides which input row is streamed through the virtual processor next. A
change to a broadcast state entry has no effect on rows of the main table(s) that have been processed before. In the
example above, a sentence might pass the filter if it arrives before the corresponding bad word.
{{< /hint >}}

The following rules apply to broadcast tables and broadcast state:

- At least one table argument with row or set semantics must be declared next to broadcast tables. Multiple broadcast
  tables and multiple broadcast state entries are supported.
- A broadcast table cannot be partitioned as it is broadcast to all virtual processors.
- Broadcast state can only be modified while processing a broadcast row. When processing rows of the main table(s),
  broadcast state is read-only.
- While processing a broadcast row, there is no key context. State entries that are scoped to a set are passed as `null`,
  results can not be emitted via `collect()`, and timers cannot be registered or cleared. `Context#clearAllState()`
  only clears broadcast state in this case.
- Broadcast state can be declared as `MapView` (recommended for many entries), `ValueView`, or eager value state (i.e. a
  row or POJO). `ListView` and state TTL are not supported.
- It is the responsibility of the PTF implementer to maintain identical broadcast state across all virtual processors,
  i.e. broadcast state should only be updated deterministically based on the broadcast rows.

#### Notifying Stateful Sets

By default, a change to a broadcast state entry has no effect on sets that have been processed before. Especially when
building a rule engine, the question arises how to re-evaluate previously processed sets with the new broadcast
information. For this, a broadcast table can be declared with `ArgumentTrait.NOTIFY_STATEFUL_SETS`.

For every row of such a broadcast table, `eval()` is called multiple times:

1. First, without scoping to a set (as described above): This call updates the broadcast state, if available.
2. Next, once for every set that holds at least one state entry: In this phase, the `eval()` implementation
   has access to the incoming broadcast row, as well as all (keyed) state entries.

The following example deduplicates events per key. A row of the broadcast table resets the deduplication for all keys.

{{< tabs "5ddc43b1-d719-4bb6-be26-4aed9476e5d3" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

env.executeSql("CREATE VIEW Events(id, payload) AS VALUES (1, 'a'), (1, 'a'), (2, 'b')");
env.executeSql("CREATE VIEW Resets(reason) AS VALUES ('cache invalidation')");

env.createFunction("ControllableDedup", ControllableDedup.class);

env
  .executeSql("SELECT * FROM ControllableDedup(data => TABLE Events PARTITION BY id, resets => TABLE Resets)")
  .print();

// --------------------
// Function declaration
// --------------------

// Function that deduplicates events per key until a reset is broadcast
public static class ControllableDedup extends ProcessTableFunction<String> {

  public void eval(
      Context ctx,
      @StateHint ValueView<String> seen,
      @ArgumentHint(SET_SEMANTIC_TABLE) Row data,
      @ArgumentHint({BROADCAST_SEMANTIC_TABLE, NOTIFY_STATEFUL_SETS}) Row resets
  ) throws Exception {
    // Process row from table 'Events': emit only the first payload per key
    if (data != null) {
      if (seen.getValue() == null) {
        String payload = data.getFieldAs("payload");
        seen.setValue(payload);
        collect(payload);
      }
      return;
    }

    // Process row from table 'Resets' - broadcast phase:
    // state scoped to a set is null, nothing to do
    if (resets != null && seen == null) {
      return;
    }

    // Process row from table 'Resets' - notification phase:
    // state scoped to a set is present, act on notification
    if (resets != null && seen != null) {
      ctx.clearAllState();
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The following rules apply to notifying stateful sets:

- At least one state entry scoped to a set must be declared. Sets without state entries are not notified. Registered timers alone don't count as state.
- Sets whose state entries have expired due to [state TTL](#state-ttl) might still be notified until the state backend
  has cleaned them up. In this case, the state entries of the set are empty, and writing to them during notification
  keeps the set alive.
- During notification, state entries of the set and timers are accessible and broadcast state is read-only. Similar to processing a row
  of the main table(s), the PTF can emit results via `collect()` and register timers. Results contain the partition key
  of the set.

{{< hint warning >}}
Notifying stateful sets is expensive. For every broadcast row, all keys in state are loaded and a PTF's eval() is called for
each of them. Processing of other rows and checkpointing is blocked until all sets have been notified. Thus, this trait
should only be used if broadcast rows are rare compared to rows of the main table(s) and the overall key space is
relatively low.
{{< /hint >}}

### Efficiency and Design Principles

A high number of input tables can negatively impact a single TaskManager or subtask. Network buffers must be allocated
for each input, resulting in increased memory consumption which is why the number of table arguments is limited to a
maximum of 20 tables.

Unevenly distributed keys may overload a single virtual processor, leading to backpressure. It is important to select
appropriate partition keys.

{{< top >}}

Query Evolution with UIDs
-------------------------

Unlike other SQL operators, PTFs support stateful query evolution.

From the planner's perspective, a PTF is a stateful building block that remains unoptimized, while the planner optimizes
the surrounding operators of the query. Flink restores the state entries of a PTF from a savepoint even if the
surrounding query or the logic of the PTF changes, as long as the UID, the `PARTITION BY` clause, and the name and data
type of each state entry stay the same. See [Changing a Process Table Function]({{< ref "docs/ops/upgrading" >}}#changing-a-process-table-function)
for which changes keep the state.

For future query evolution, the framework enforces a unique identifier (UID) for all PTFs that operate on tables with set
or broadcast semantics. The UID can be provided through the implicit `uid` string argument. It is used when persisting the PTF's state
entries to checkpoints or savepoints. If the `uid` argument is not specified, the function name will be used by the framework,
ensuring one unique PTF invocation per statement. If a PTF is invoked multiple times, validation will require a manually
specified UID to ensure it is unique across the entire Flink job. Set the UID explicitly for every PTF whose state you want
to keep. Without it, renaming the function changes the UID, and Flink can't map the state of the PTF after a restore.

Additionally, the UID helps the optimizer determine whether to merge common parts of the pipeline. A shared UID enables
fan-out behavior while maintaining a single stateful PTF.

### Fan-out Example

In the following example, the optimizer detects the shared pipeline part `SELECT * FROM f(..., uid => 'same')`
in both `INSERT INTO` statements, allowing it to maintain a single stateful PTF operator. The result of the PTF is then
split and sent to two destinations based on a filter condition.

```text
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO bob_sink SELECT * FROM f(r => TABLE t PARTITION BY name, uid => 'same') WHERE name = 'Bob';

  INSERT INTO alice_sink SELECT * FROM f(r => TABLE t PARTITION BY name, uid => 'same') WHERE name = 'Alice';
END;
```

Different UIDs disable this optimization and two stateful blocks are maintained that consume a shared table `t`.

```text
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO bob_sink SELECT * FROM f(r => TABLE t PARTITION BY name, uid => 'ptf1') WHERE name = 'Bob';

  INSERT INTO alice_sink SELECT * FROM f(r => TABLE t PARTITION BY name, uid => 'ptf2') WHERE name = 'Alice';
END;
```

{{< top >}}

Pass-Through Columns
--------------------

Depending on the table semantics and whether an `on_time` argument has been defined, the system adds additional columns for
every function output.

For table arguments with set semantics, the output is prefixed with the `PARTITION BY` columns.

For invocations with `on_time` arguments, the output is suffixed with `rowtime`.

To summarize, the default pattern is as follows:

```text
<PARTITION BY keys> | <function output> | <rowtime>
```

The `ArgumentTrait.PASS_COLUMNS_THROUGH` instructs the system to include all columns of a table argument in the output of
the PTF.

Given a table `t` (containing columns `k` and `v`), and a PTF `f()` (producing columns `c1` and `c2`),
the output of a `SELECT * FROM f(table_arg => TABLE t PARTITION BY k)` uses the following order:

```text
Default: | k | c1 | c2 |
With pass-through columns: | k | v | c1 | c2 |
```

This allows the PTF to focus on the main aggregation without the need to manually forward input columns.

*Note*: Pass-through columns are only available for append-only PTFs taking a single table argument and don't use timers.

{{< top >}}

Updates and Changelogs
----------------------

By default, PTFs assume that table arguments are backed by append-only tables, where new records are inserted to the table
without any updates to existing records. PTFs then produce new append-only tables as output.

While append-only tables are ideal and work seamlessly with event-time and watermarks, there are scenarios that require
working with updating tables. In these cases, records can be updated or deleted after their initial insertion.
This impacts several aspects:

- **State Management**: Operations must accommodate the possibility that any record can be updated again, potentially requiring
  a larger state footprint.
- **Pipeline Complexity**: Since records are not final and can be changed subsequently, the entire pipeline result remains
  in-flight.
- **Downstream Systems**: In-flight data can lead to issues, not only in Flink but also in downstream systems where consistency
  and finality of data are critical.

{{< hint info >}}
For efficient and high-performance data processing, it is recommended to design pipelines using append-only tables whenever
feasible to simplify state management and avoid complexities associated with updating tables.
{{< /hint >}}

A PTF can consume and/or produce updating tables if it is configured to do so. This section provides a brief overview of
CDC (Change Data Capture) with PTFs.

### Change Data Capture Basics

Under the hood, tables in Flink's SQL engine are backed by changelogs. These changelogs encode CDC (Change Data Capture)
information containing *INSERT* (`+I`), *UPDATE_BEFORE* (`-U`), *UPDATE_AFTER* (`+U`), or *DELETE* (`-D`) messages.

The existence of these flags in the changelog constitutes the *Changelog Mode* of a consumer or producer:

**Append Mode `{+I}`**
- All messages are insert-only.
- Every insertion message is an immutable fact.
- Messages can be distributed in an arbitrary fashion across partitions and processors because they are unrelated.

**Upsert Mode `{+I, +U, -D}`**
- Messages can contain updates leading to an updating table.
- Updates are related using a key (i.e. the *upsert key*).
- Every message is either an upsert or delete message for a result under the upsert key.
- Messages for the same upsert key should land at the same partition and processor.
- Deletions can contain only values for upsert key columns (i.e. *partial deletes*) or values for
  all columns (i.e. *full deletes*).
- The mode is also known as *partial image* in the literature because `-U` messages are missing.

**Retract Mode `{+I, -U, +U, -D}`**
- Messages can contain updates leading to an updating table.
- Every insertion or update event is a fact that can be "undone" (i.e. retracted).
- Updates are related by all columns. In simplified words: The entire row is kind of the key but duplicates are supported.
  For example: `+I['Bob', 42]` is related to `-D['Bob', 42]` and `+U['Alice', 13]` is related to `-U['Alice', 13]`.
- Thus, every message is either an insertion (`+`) or its retraction (`-`).
- The mode is known as *full image* in the literature.

### Updating Input Tables

The `ArgumentTrait.SUPPORTS_UPDATES` instructs the system that updates are allowed as input to the given table argument.
By default, a table argument is insert-only and updates will be rejected.

Input tables become updating when sub queries such as aggregations or outer joins force an incremental computation. For
example, the following query only works if the function is able to digest retraction messages:

```text
// The change +I[1] followed by -U[1], +U[2], -U[2], +U[3] will enter the function
// if `table_arg` is declared with SUPPORTS_UPDATES
WITH UpdatingTable AS (
  SELECT COUNT(*) FROM (VALUES 1, 2, 3)
)
SELECT * FROM f(table_arg => TABLE UpdatingTable)
```

If updates should be supported, ensure that the data type of the table argument is chosen in a way that it can encode
changes. In other words: choose a `Row` type that exposes the `RowKind` change flag.

The changelog of the backing input table decides which kinds of changes enter the function:

- `{+I}` if the input table is append-only.
- `{+I,+U,-D}` if the input table is upserting and either:
  - the table argument has set semantics and is partitioned by the upsert key, or
  - the function emits only inserts.
- `{+I,-U,+U,-D}` (i.e. including `RowKind.UPDATE_BEFORE`) otherwise.

Use `ArgumentTrait.REQUIRE_UPDATE_BEFORE` to enforce retractions for all updating cases.

For upserting tables, if the changelog contains key-only deletions (also known as partial deletions), only upsert key
fields are set when a row enters the function. Non-key fields are set to `null`, regardless of `NOT NULL` constraints.
Use `ArgumentTrait.REQUIRE_FULL_DELETE` to enforce that only full deletes enter the function.

Use `ArgumentTrait.IGNORE_RETRACTIONS` if the function needs neither `-U` nor `-D` messages.

The `SUPPORTS_UPDATES` trait is intended for advanced use cases. Please note that inputs are always insert-only in batch
mode. Thus, if the PTF should produce the same results in both batch and streaming mode, results should be emitted based
on watermarks and event-time.

#### Enforcing Retract Mode

The `ArgumentTrait.REQUIRE_UPDATE_BEFORE` instructs the system that a table argument which `SUPPORT_UPDATES` should include
a `RowKind.UPDATE_BEFORE` message when encoding updates. In other words: it enforces presenting the updating table in
retract changelog mode.

By default, updates are encoded as emitted by the input operation. Thus, the updating table might be encoded in upsert
changelog mode and deletes might only contain keys.

The following example shows how the input changelog encodes updates differently:

```text
// Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
// backed by upsert changelog with changes
// +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].

// Given a function `f` that declares `table_arg` with REQUIRE_UPDATE_BEFORE.
SELECT * FROM f(table_arg => TABLE UpdatingTable PARTITION BY name)

// The following changes will enter the function:
// +I[Alice, 42], +I[Bob, 0], -U[Bob, 0], +U[Bob, 2], -U[Bob, 2], +U[Bob, 100], -U[Bob, 100]

// In both encodings, a materialized table would only contain a row for Alice.
```

#### Enforcing Upserts with Full Deletes

The `ArgumentTrait.REQUIRE_FULL_DELETE` instructs the system that a table argument which `SUPPORT_UPDATES` should include
all fields in the `RowKind.DELETE` message if the updating table is backed by an upsert changelog.

For upserting tables, if the changelog contains key-only deletes (also known as partial deletes), only upsert key fields
are set when a row enters the function. Non-key fields are set to null, regardless of NOT NULL constraints.

The following example shows how the input changelog encodes updates differently:

```text
// Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
// backed by upsert changelog with changes
// +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].

// Given a function `f` that declares `table_arg` with REQUIRE_FULL_DELETE.
SELECT * FROM f(table_arg => TABLE UpdatingTable PARTITION BY name)

// The following changes will enter the function:
// +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, 100].

// In both encodings, a materialized table would only contain a row for Alice.
```

#### Ignoring Retractions

The `ArgumentTrait.IGNORE_RETRACTIONS` instructs the system that a table argument which `SUPPORT_UPDATES` reads only
`RowKind.INSERT` and `RowKind.UPDATE_AFTER` messages. The function never receives `RowKind.UPDATE_BEFORE` or
`RowKind.DELETE` messages, so it must not rely on them, for example to learn the previous version of a row or that a
row was deleted.

In return, the system can provide the updating table more cheaply. It drops retractions early and needs neither an
upsert key nor a stateful normalization of an upsert changelog in front of the function. Without the
normalization, the function may receive an update that repeats the previous row of its key.

```java
public void eval(@ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, IGNORE_RETRACTIONS}) Row input) {
  // `input` is always an INSERT or UPDATE_AFTER row
}
```

The following example shows which changes enter the function:

```text
// Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
// backed by upsert changelog with changes
// +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].

// Given a function `f` that declares `table_arg` with IGNORE_RETRACTIONS.
SELECT * FROM f(table_arg => TABLE UpdatingTable PARTITION BY name)

// The following changes will enter the function:
// +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100]
```

#### Example: Changelog Filtering

The following function demonstrates how a PTF can transform an updating table into an append-only table. Instead of
applying updates encoded in each `Row`, it incorporates the changelog flag into the payload. The rows emitted by the PTF
are guaranteed to be of `RowKind.INSERT`. By preserving the original changelog flag in the payload, it permits filtering
of specific update types. In this example, it filters out all deletions.

{{< tabs "1937eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

Table data = env
  .fromValues(
    Row.of("Bob", 23),
    Row.of("Alice", 42),
    Row.of("Alice", 2))
  .as("name", "score");

// Since the aggregation is not windowed and potentially unbounded,
// the result is an updating table. Usually, this means that all following
// operations and sinks need to support updates.
Table aggregated = data
  .groupBy($("name"))
  .select($("name"), $("score").sum().as("sum"));

// However, the PTF will convert the updating table into an insert-only result.
// Subsequent operations and sinks can easily digest the resulting table.
Table changelog = aggregated
  .partitionBy($("name"))
  .process(ToChangelogFunction.class);

// For event-driven applications, filtering on certain CDC events is possible.
Table upsertsOnly = changelog.filter($("flag").in("INSERT", "UPDATE_AFTER"));

upsertsOnly.execute().print();

// --------------------
// Function declaration
// --------------------

@DataTypeHint("ROW<flag STRING, sum INT>")
public static class ToChangelogFunction extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row input) {
    // Forwards the sum column and includes the row's kind as a string column.
    Row changelogRow =
      Row.of(
        input.getKind().toString(),
        input.getField("sum"));

    collect(changelogRow);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The PTF produces the following output when debugging in a console. The `op` section indicates that the result is append-only. The
original flag is encoded in the `flag` column.

```text
+----+--------------------------------+--------------------------------+-------------+
| op |                           name |                           flag |         sum |
+----+--------------------------------+--------------------------------+-------------+
| +I |                            Bob |                         INSERT |          23 |
| +I |                          Alice |                         INSERT |          42 |
| +I |                          Alice |                   UPDATE_AFTER |          44 |
+----+--------------------------------+--------------------------------+-------------+
```

#### Limitations
- The `ArgumentTrait.PASS_COLUMNS_THROUGH` is not supported if `ArgumentTrait.SUPPORTS_UPDATES` is declared.
- The `on_time` argument is not supported if the PTF receives updates.

### Updating Function Output

The `ChangelogFunction` interface makes it possible for a function to declare the types of changes (e.g., inserts, updates,
deletes) that it may emit, allowing the planner to make informed decisions during query planning.

{{< hint info >}}
The interface is intended for advanced use cases and should be implemented with care. Emitting an incorrect changelog
from the PTF may lead to undefined behavior in the overall query.
{{< /hint >}}

The resulting changelog mode can be influenced by:
- The changelog mode of the input table arguments, accessible via `ChangelogContext.getTableChangelogMode(int)`.
- The changelog mode required by downstream operators, accessible via `ChangelogContext.getRequiredChangelogMode()`.

Changelog mode inference in the planner involves several steps. The `getChangelogMode(ChangelogContext)` method is
called for each step:

1. The planner checks whether the PTF emits updates or inserts-only.
2. If updates are emitted, the planner determines whether the updates include {@link
   RowKind#UPDATE_BEFORE} messages (retract mode), or whether {@link RowKind#UPDATE_AFTER}
   messages are sufficient (upsert mode). For this, {@link #getChangelogMode} might be called
   twice to query both retract mode and upsert mode capabilities as indicated by {@link
   ChangelogContext#getRequiredChangelogMode()}.
3. If in upsert mode, the planner checks whether {@link RowKind#DELETE} messages contain all
   fields (full deletes) or only key fields (partial deletes). In the case of partial deletes,
   only the upsert key fields are set when a row is removed; all non-key fields are null,
   regardless of nullability constraints. {@link ChangelogContext#getRequiredChangelogMode()}
   indicates whether a downstream operator requires full deletes.

Emitting changelogs is only valid for PTFs that take table arguments with set semantics (see `ArgumentTrait.SET_SEMANTIC_TABLE`).
In case of upserts, the upsert key must be equal to the PARTITION BY key.

It is perfectly valid for a `ChangelogFunction` implementation to return a fixed `ChangelogMode`, regardless of the
`ChangelogContext`. This approach may be appropriate when the PTF is designed for a specific scenario or pipeline setup,
and does not need to adapt dynamically to different input modes. Note that in such cases, the PTFs applicability is limited,
as it may only function correctly within the predefined context for which it was designed.

In some cases, this interface should be used in combination with `SpecializedFunction`
to reconfigure the PTF after the final changelog mode for the specific call location has been
determined. The final changelog mode is also available during runtime via
`ProcessTableFunction.Context.getChangelogMode()`.

#### Example: Custom Aggregation

The following function demonstrates how a PTF can implement an aggregation function that is able to emit updates based
on custom conditional logic. The function takes a table of score results partitioned by `name` and maintains a sum per
partition. Scores that are lower than `0` are treated as incorrect and invalidate the entire aggregation for this key.

{{< tabs "2037eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

Table data = env
  .fromValues(
    Row.of("Bob", 23),
    Row.of("Alice", 42),
    Row.of("Alice", 2),
    Row.of("Bob", -1),
    Row.of("Bob", 45))
  .as("name", "score");

// Call the PTF on an append-only table
Table aggregated = data
  .partitionBy($("name"))
  .process(CustomAggregation.class);

aggregated.execute().print();

// --------------------
// Function declaration
// --------------------

@DataTypeHint("ROW<sum INT>")
public static class CustomAggregation
  extends ProcessTableFunction<Row>
  implements ChangelogFunction {

  @Override
  public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
    // Tells the system that the PTF produces updates encoded as retractions
    return ChangelogMode.all();
  }

  public static class Accumulator {
    public Integer sum = 0;
  }

  public void eval(@StateHint Accumulator state, @ArgumentHint(SET_SEMANTIC_TABLE) Row input) {
    int score = input.getFieldAs("score");

    // A negative state indicates that the partition
    // key has been marked as invalid before
    if (state.sum == -1) {
      return;
    }

    // A negative score marks the entire aggregation result as invalid.
    if (score < 0) {
      // Send out a -D for the affected partition key and
      // mark the invalidation in state. All subsequent operations
      // and sinks will remove the aggregation result.
      collect(Row.ofKind(RowKind.DELETE, state.sum));
      state.sum = -1;
    } else {
      if (state.sum == 0) {
        // Emit +I for the first valid aggregation result.
        state.sum += score;
        collect(Row.ofKind(RowKind.INSERT, state.sum));
      } else {
        // Emit -U (with old aggregation result) and +U (with new aggregation result)
        // for encoding the update.
        collect(Row.ofKind(RowKind.UPDATE_BEFORE, state.sum));
        state.sum += score;
        collect(Row.ofKind(RowKind.UPDATE_AFTER, state.sum));
      }
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The PTF produces the following output when debugging in a console. The `op` section indicates that the result is updating. However,
no updates to `Bob` are forwarded after the invalid `-1` is received, causing the PTF to ignore the update with value `45`.
The aggregation results for `Alice` contain only valid scores and are preserved in a materialized table.

```text
+----+--------------------------------+-------------+
| op |                           name |         sum |
+----+--------------------------------+-------------+
| +I |                            Bob |          23 |
| +I |                          Alice |          42 |
| -U |                          Alice |          42 |
| +U |                          Alice |          44 |
| -D |                            Bob |          23 |
+----+--------------------------------+-------------+
```

#### Limitations
- The `on_time` argument is not supported if the PTF emits updates.
- Currently, it is difficult to test upsert PTFs because debugging sinks such as `collect()` operate in retract mode and
  will request retract support from any PTF. Upserting PTFs have to be tested with upserting sinks (e.g. `kafka-upsert` connector).

{{< top >}}

Advanced Examples
-----------------

### Shopping Cart

The following example shows a typical PTF use case for modelling a shopping cart. Different events influence the content
of the cart. In this example, each user might `ADD` or `REMOVE` items. In the success case, the user completes the transaction
with `CHECKOUT.`

Take the following input table:

```text
+----+--------------------------------+--------------------------------+----------------------+-------------------------+
| op |                           user |                      eventType |            productId |                      ts |
+----+--------------------------------+--------------------------------+----------------------+-------------------------+
| +I |                            Bob |                            ADD |                    1 | 2025-03-27 12:00:11.000 |
| +I |                          Alice |                            ADD |                    1 | 2025-03-27 12:00:21.000 |
| +I |                            Bob |                         REMOVE |                    1 | 2025-03-27 12:00:51.000 |
| +I |                            Bob |                            ADD |                    2 | 2025-03-27 12:00:55.000 |
| +I |                            Bob |                            ADD |                    5 | 2025-03-27 12:00:56.000 |
| +I |                            Bob |                       CHECKOUT |               <NULL> | 2025-03-27 12:01:50.000 |
```

The `CheckoutProcessor` PTF is designed to process these events and store the shopping cart content in state until checkout
is completed. It also incorporates reminder and timeout logic. If the user remains inactive for a specified duration, a
`REMINDER` event with the current cart content is emitted. Upon receiving the `CHECKOUT` event, the PTF is cleared and
the checkout event is sent.

{{< tabs "1537eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that implements the core business logic of a shopping cart.
// The PTF takes ADD, REMOVE, CHECKOUT events and can send out either a REMINDER or CHECKOUT event.
@DataTypeHint("ROW<checkout_type STRING, items MAP<BIGINT, INT>>")
public static class CheckoutProcessor extends ProcessTableFunction<Row> {

  // Object that is stored in state.
  public static class ShoppingCart {

    // The system needs to be able to access all fields for persistence and restore.

    // A map for product IDs to number of items.
    public Map<Long, Integer> content = new HashMap<>();

    // Arbitrary helper methods can be added for structuring the code.

    public void addItem(long productId) {
      content.compute(productId, (k, v) -> (v == null) ? 1 : v + 1);
    }

    public void removeItem(long productId) {
      content.compute(productId, (k, v) -> (v == null || v == 1) ? null : v - 1);
    }

    public boolean hasContent() {
      return !content.isEmpty();
    }
  }

  // Main processing logic
  public void eval(
    Context ctx,
    @StateHint ShoppingCart cart,
    @ArgumentHint({SET_SEMANTIC_TABLE, REQUIRE_ON_TIME}) Row events,
    Duration reminderInterval,
    Duration timeoutInterval
  ) {
    String eventType = events.getFieldAs("eventType");
    Long productId = events.getFieldAs("productId");
    switch (eventType) {
      // ADD item
      case "ADD":
        cart.addItem(productId);
        updateTimers(ctx, reminderInterval, timeoutInterval);
        break;

      // REMOVE item
      case "REMOVE":
        cart.removeItem(productId);
        if (cart.hasContent()) {
          updateTimers(ctx, reminderInterval, timeoutInterval);
        } else {
          ctx.clearAll();
        }
        break;

      // CHECKOUT process
      case "CHECKOUT":
        if (cart.hasContent()) {
          collect(Row.of("CHECKOUT", cart.content));
        }
        ctx.clearAll();
        break;
    }
  }

  // Executes REMINDER and TIMEOUT events
  public void onTimer(OnTimerContext ctx, ShoppingCart cart) {
    switch (ctx.currentTimer()) {
      // Send reminder event
      case "REMINDER":
        collect(Row.of("REMINDER", cart.content));
        break;

      // Cancel transaction
      case "TIMEOUT":
        ctx.clearAll();
        break;
    }
  }

  // Helper method that sets or replaces timers for REMINDER and TIMEOUT
  private void updateTimers(Context ctx, Duration reminderInterval, Duration timeoutInterval) {
    TimeContext<Instant> timeCtx = ctx.timeContext(Instant.class);
    timeCtx.registerOnTime("REMINDER", timeCtx.time().plus(reminderInterval));
    timeCtx.registerOnTime("TIMEOUT", timeCtx.time().plus(timeoutInterval));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

The output could look similar to the following. Here we assume a very short reminder interval of 1 second.

```text
+----+--------------------------------+--------------------------------+--------------------------------+-------------------------+
| op |                           user |                  checkout_type |                          items |                 rowtime |
+----+--------------------------------+--------------------------------+--------------------------------+-------------------------+
| +I |                            Bob |                       REMINDER |                          {1=1} | 2025-03-27 12:00:12.000 |
| +I |                          Alice |                       REMINDER |                          {1=1} | 2025-03-27 12:00:22.000 |
| +I |                            Bob |                       CHECKOUT |                     {2=1, 5=1} | 2025-03-27 12:01:50.000 |
```

In a real-world scenario, the output would likely be split across two separate systems. Reminders may be placed in an email
notification queue, while the checkout process would be finalized by a separate downstream system.

```sql
CREATE VIEW Checkouts AS SELECT * FROM CheckoutProcessor(
  events => TABLE Events PARTITION BY `user`,
  on_time => DESCRIPTOR(ts),
  reminderInterval => INTERVAL '1' DAY,
  timeoutInterval => INTERVAL '2' DAY, uid => 'cart-processor'
);

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO EmailNotifications SELECT * FROM Checkouts WHERE `checkout_type` = 'REMINDER';
  INSERT INTO CheckoutEvents SELECT * FROM Checkouts WHERE `checkout_type` = 'CHECKOUT';
END;
```

By defining a view and using the same `uid` in both `INSERT INTO` paths, the resulting Flink job uses a split behavior
while the PTF exists once in the pipeline.

{{< top >}}

### Payment Joining

The following example shows how a PTF can be used for joining. Additionally, it also showcases how a PTF can be used as
a data generator for creating bounded tables with dummy data.

{{< tabs "1637eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// ---------------------------
// Table program
// ---------------------------
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

// Generate data with a unified schema
Table orders = env.fromCall(OrderGenerator.class);
Table payments = env.fromCall(PaymentGenerator.class);

// Partition orders and payments and pass them into the Joiner function
Table joined = env.fromCall(
  Joiner.class,
  orders.partitionBy($("id")).asArgument("order"),
  payments.partitionBy($("orderId")).asArgument("payment"));

joined.execute().print();

// ---------------------------
// Data Generation
// ---------------------------

// A PTF that generates Orders
public static class OrderGenerator extends ProcessTableFunction<Order> {
  public void eval() {
    Stream.of(
      Order.of("Bob", 1000001, 23.46, "USD"),
      Order.of("Bob", 1000021, 6.99, "USD"),
      Order.of("Alice", 1000601, 0.79, "EUR"),
      Order.of("Charly", 1000703, 100.60, "EUR")
    )
    .forEach(this::collect);
  }
}

// A PTF that generates Payments
public static class PaymentGenerator extends ProcessTableFunction<Payment> {
  public void eval() {
    Stream.of(
      Payment.of(999997870, 1000001),
      Payment.of(999997870, 1000001),
      Payment.of(999993331, 1000021),
      Payment.of(999994111, 1000601)
    )
    .forEach(this::collect);
  }
}

// Order POJO
public static class Order {
  public String userId;
  public int id;
  public double amount;
  public String currency;

  public static Order of(String userId, int id, double amount, String currency) {
    Order order = new Order();
    order.userId = userId;
    order.id = id;
    order.amount = amount;
    order.currency = currency;
    return order;
  }
}

// Payment POJO
public static class Payment {
  public int id;
  public int orderId;

  public static Payment of(int id, int orderId) {
    Payment payment = new Payment();
    payment.id = id;
    payment.orderId = orderId;
    return payment;
  }
}
```
{{< /tab >}}
{{< /tabs >}}

After generating the data, the stateful Joiner buffers events until a matching pair is found. Any duplicates in either
of the input tables are ignored.

{{< tabs "1737eeed-3d13-455c-8e2f-5e164da9f844" >}}
{{< tab "Java" >}}
```java
// Function that buffers one object of each side to find exactly one join result.
// The function expects that a payment event enters within 1 hour.
// Otherwise, state is discarded using TTL.
public static class Joiner extends ProcessTableFunction<JoinResult> {
  public void eval(
    Context ctx,
    @StateHint(ttl = "1 hour") JoinResult seen,
    @ArgumentHint(SET_SEMANTIC_TABLE) Order order,
    @ArgumentHint(SET_SEMANTIC_TABLE) Payment payment
  ) {
    if (order != null) {
      if (seen.order != null) {
        // skip duplicates
        return;
      } else {
        // wait for matching payment
        seen.order = order;
      }
    } else if (payment != null) {
      if (seen.payment != null) {
        // skip duplicates
        return;
      } else {
        // wait for matching order
        seen.payment = payment;
      }
    }

    if (seen.order != null && seen.payment != null) {
      // Send out the final join result
      collect(seen);
    }
  }
}

// POJO for the output of Joiner
public static class JoinResult {
  public Order order;
  public Payment payment;
}
```
{{< /tab >}}
{{< /tabs >}}

The output could look similar to the following. Duplicate events for payment `999997870` have been filtered out. A match
for `Charly` could not be found.

```text
+----+-------------+-------------+--------------------------------+--------------------------------+
| op |          id |     orderId |                          order |                        payment |
+----+-------------+-------------+--------------------------------+--------------------------------+
| +I |     1000021 |     1000021 | (amount=6.99, currency=USD,... | (id=999993331, orderId=1000... |
| +I |     1000601 |     1000601 | (amount=0.79, currency=EUR,... | (id=999994111, orderId=1000... |
| +I |     1000001 |     1000001 | (amount=23.46, currency=USD... | (id=999997870, orderId=1000... |
+----+-------------+-------------+--------------------------------+--------------------------------+
```

{{< top >}}

### Blockable Score Aggregation

The following example combines various PTF concepts for influencing the aggregation of scores:
- a table with set semantics,
- broadcast table with broadcast state that notifies previous stateful sets,
- and an updating output.

The PTF sums up scores per user and emits the current sum as an upsert. A broadcast table contains blocked
users that are stored in broadcast state. Score events of blocked users are ignored. If a user is blocked after being
processed, the notification removes the user's state and sends a `RowKind.DELETE` downstream.

{{< tabs "16dccd99-2d64-415b-9f5e-9683e30e9300" >}}
{{< tab "Java" >}}
```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

env.executeSql("CREATE VIEW ScoreEvents(name, score) AS VALUES ('Bob', 12), ('Alice', 42), ('Bob', 7), ('Alice', 3)");
env.executeSql("CREATE VIEW BlockedUsers(name) AS VALUES ('Bob')");

// The PTF emits upserts, thus, the sink declares the PARTITION BY key as primary key
env.executeSql(
  "CREATE TABLE UserScores (name STRING, total INT, PRIMARY KEY (name) NOT ENFORCED) WITH ("
    + "'connector' = 'upsert-kafka', "
    + "'topic' = 'user-scores', "
    + "'properties.bootstrap.servers' = 'localhost:9092', "
    + "'key.format' = 'json', "
    + "'value.format' = 'json')");

env.createFunction("BlockableScoreSum", BlockableScoreSum.class);

env.executeSql(
  "INSERT INTO UserScores SELECT * FROM BlockableScoreSum("
    + "scores => TABLE ScoreEvents PARTITION BY name, "
    + "blockedUsers => TABLE BlockedUsers)");

// --------------------
// Function declaration
// --------------------

// Function that sums up and continuously updates scores per user.
// It removes blocked users from the result when instructed to do so from a
// controlling BlockedUsers table.
@DataTypeHint("ROW<total INT>")
public static class BlockableScoreSum
  extends ProcessTableFunction<Row>
  implements ChangelogFunction {

  @Override
  public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
    // Tells the system that the PTF produces upserts with deletes that contain all fields
    return ChangelogMode.upsert(false);
  }

  public static class UserScore {
    public String name;
    public int total;
  }

  public void eval(
      Context ctx,
      @StateHint UserScore user,
      @StateHint(StateKind.BROADCAST) MapView<String, Boolean> blockList,
      @ArgumentHint(SET_SEMANTIC_TABLE) Row scores,
      @ArgumentHint({BROADCAST_SEMANTIC_TABLE, NOTIFY_STATEFUL_SETS}) Row blockedUsers
  ) throws Exception {
    // Process row from table 'ScoreEvents': ignore blocked users, otherwise emit the current sum
    if (scores != null) {
      String name = scores.getFieldAs("name");
      if (blockList.contains(name)) {
        return;
      }
      RowKind kind = user.name == null ? RowKind.INSERT : RowKind.UPDATE_AFTER;
      user.name = name;
      user.total += scores.<Integer>getFieldAs("score");
      collect(Row.ofKind(kind, user.total));
      return;
    }

    String blockedName = blockedUsers.getFieldAs("name");

    // Process row from table 'BlockedUsers' - broadcast phase:
    // state scoped to a set is null, store the blocked user
    if (user == null) {
      blockList.put(blockedName, true);
      return;
    }

    // Process row from table 'BlockedUsers' - notification phase:
    // state scoped to a set is present, remove the blocked user from the result and from state
    if (blockedName.equals(user.name)) {
      collect(Row.ofKind(RowKind.DELETE, user.total));
      ctx.clearAllState();
    }
  }
}
```
{{< /tab >}}
{{< /tabs >}}

If `Bob` is blocked after his first score event has been processed, the sink receives the following changelog:

```text
+I[Bob, 12]
-D[Bob, 12]
+I[Alice, 42]
+U[Alice, 45]
```

If the broadcast row is processed before any score event of `Bob`, `Bob` never appears in the changelog. In both cases,
the materialized result only contains `Alice` with a total of 45.

Limitations
-----------

PTFs are in an early stage. The following limitations apply:
- PTFs cannot run in batch mode.

Testing Process Table Functions
-------------------------------

The `ProcessTableFunctionTestHarness` provides a lightweight unit testing framework for Process Table
Functions (PTFs). It is useful for unit testing and validating PTF business logic, multi-table PTF
behaviour and validating errors.

For end-to-end integration testing with the full Flink planner and runtime, use integration tests
instead.

{{< top >}}

### Quick Start

{{< tabs "quickstart" >}}
{{< tab "Java" >}}
```java
import org.apache.flink.table.annotation.*;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.runtime.functions.ProcessTableFunctionTestHarness;
import org.apache.flink.table.runtime.functions.ProcessTableFunctionTestHarness.TableArgument;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

// PTF under test
@DataTypeHint("ROW<doubled INT>")
public class DoublePTF extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
    int value = input.getFieldAs("value");
    collect(Row.of(value * 2));
  }
}

// Test
@Test
void testDoublePTF() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(DoublePTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<value INT>"))
            .build())
    .build()) {

    harness.processElement(Row.of(5));
    harness.processElement(Row.of(10));

    List<Row> output = harness.getOutput();
    assertThat(output).hasSize(2);
    assertThat(output.get(0)).isEqualTo(Row.of(10));
    assertThat(output.get(1)).isEqualTo(Row.of(20));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

### Common Testing Scenarios

#### Testing Row-Semantic Tables

Use `TableArgument.forName(name).type(...)` to configure the input table schema:

{{< tabs "row-semantic" >}}
{{< tab "Java" >}}
```java
public class PassthroughPTF extends ProcessTableFunction<Integer> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
    collect(input.getFieldAs("value"));
  }
}

@Test
void testPassthrough() throws Exception {
  try (ProcessTableFunctionTestHarness<Integer> harness =
    ProcessTableFunctionTestHarness.ofClass(PassthroughPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<value INT>"))
            .build())
    .build()) {

    harness.processElement(Row.of(42));
    harness.processElement(Row.of(100));

    List<Integer> output = harness.getFunctionOutput();
    assertThat(output).containsExactly(42, 100);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing Set-Semantic Tables with Partitioning

For `SET_SEMANTIC_TABLE`, use `TableArgument.Builder#partitionBy()` to configure partition columns:

{{< tabs "set-semantic" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<doubled INT>")
public class PartitionedPTF extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input) {
    int value = input.getFieldAs("value");
    collect(Row.of(value * 2));
  }
}

@Test
void testPartitionedPTF() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(PartitionedPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<key STRING, value INT>"))
            .partitionBy("key")
            .build())
    .build()) {

    harness.processElement(Row.of("A", 10));
    harness.processElement(Row.of("B", 20));

    List<Row> output = harness.getOutput();
    assertThat(output.get(0)).isEqualTo(Row.of("A", 20));
    assertThat(output.get(1)).isEqualTo(Row.of("B", 40));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing Multiple Table Arguments

Use `processElementForTable()` to specify which table receives each row:

{{< tabs "multi-table" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<output STRING>")
public class JoinPTF extends ProcessTableFunction<Row> {
  public void eval(
    @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row left,
    @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row right) {
    if (left != null) {
      collect(Row.of("LEFT: " + left));
    }
    if (right != null) {
      collect(Row.of("RIGHT: " + right));
    }
  }
}

@Test
void testMultiTable() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(JoinPTF.class)
    .withTableArgument(
        TableArgument.forName("left")
            .type(DataTypes.of("ROW<id INT, name STRING>"))
            .partitionBy("id")
            .build())
    .withTableArgument(
        TableArgument.forName("right")
            .type(DataTypes.of("ROW<id INT, city STRING>"))
            .partitionBy("id")
            .build())
    .build()) {

    // Use processElementForTable() to target specific tables
    harness.processElementForTable("left", Row.of(1, "Alice"));
    harness.processElementForTable("right", Row.of(1, "Berlin"));

    List<Row> output = harness.getOutput();
    assertThat(output.get(0)).isEqualTo(Row.of(1, 1, "LEFT: +I[1, Alice]"));
    assertThat(output.get(1)).isEqualTo(Row.of(1, 1, "RIGHT: +I[1, Berlin]"));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing with Scalar Arguments

Use `.withScalarArgument()` to configure scalar parameter values:

{{< tabs "scalar-args" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<value INT>")
public class FilterPTF extends ProcessTableFunction<Row> {
  public void eval(
    @ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input,
    int threshold) {
    int value = input.getFieldAs("value");
    if (value > threshold) {
      collect(Row.of(value));
    }
  }
}

@Test
void testFilter() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(FilterPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<value INT>"))
            .build())
    .withScalarArgument("threshold", 50) // Configure scalar value
    .build()) {

    harness.processElement(Row.of(30));
    harness.processElement(Row.of(70));

    List<Row> output = harness.getOutput();
    assertThat(output).containsExactly(Row.of(70));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Scalar-Only PTFs**: For PTFs with only scalar arguments, use `process()` to trigger evaluation:

{{< tabs "scalar-only" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<sum INT>")
public class AddPTF extends ProcessTableFunction<Row> {
  public void eval(int a, int b) {
    collect(Row.of(a + b));
  }
}

@Test
void testScalarOnly() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(AddPTF.class)
    .withScalarArgument("a", 5)
    .withScalarArgument("b", 7)
    .build()) {

    harness.process(); // Use process() instead of processElement()

    List<Row> output = harness.getOutput();
    assertThat(output).containsExactly(Row.of(12));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing with State

The harness supports all PTF state types: value state (Pojo and `Row`), list state (`ListView`),
and map state (`MapView`).

{{< tabs "state-testing" >}}
{{< tab "Java" >}}
```java
// A PTF that uses all four state types: Pojo value state, Row value state, ListView state, and MapView state.
@DataTypeHint("ROW<count BIGINT>")
public class StatefulPTF extends ProcessTableFunction<Row> {
  public static class ValueState {
    public long count = 0L;
  }

  public void eval(
    @StateHint ValueState valueState,
    @StateHint(type = @DataTypeHint("ROW<lastValue INT>")) Row rowState,
    @StateHint(type = @DataTypeHint("ARRAY<INT>")) ListView<Integer> listState,
    @StateHint MapView<String, Integer> mapState,
    @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input) throws Exception {
    // Value state — increment counter
    valueState.count++;

    // Row state — track the last value seen
    int value = input.getFieldAs("value");
    rowState.setField("lastValue", value);

    // ListView state — accumulate values
    listState.add(value);

    // MapView state — count occurrences by name
    String name = input.getFieldAs("name");
    Integer tagCount = mapState.get(name);
    mapState.put(name, tagCount == null ? 1 : tagCount + 1);

    collect(Row.of(valueState.count));
  }
}

@Test
void testWithState() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(StatefulPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<name STRING, value INT>"))
            .partitionBy("name")
            .build())
    .build()) {

    harness.processElement(Row.of("Alice", 10));
    harness.processElement(Row.of("Alice", 20));

    List<Row> output = harness.getOutput();
    assertThat(output.get(0)).isEqualTo(Row.of("Alice", 1L));
    assertThat(output.get(1)).isEqualTo(Row.of("Alice", 2L));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Initial State Setup**: Use `.withInitialStateForKey()` to pre-populate state before processing.
State initialization is scoped per partition key:

{{< tabs "initial-state" >}}
{{< tab "Java" >}}
```java
@Test
void testWithInitialState() throws Exception {
  // Value state
  StatefulPTF.ValueState initialValue = new StatefulPTF.ValueState();
  initialValue.count = 100L;

  // Row state
  Row initialRow = Row.withNames();
  initialRow.setField("lastValue", 42);

  // ListView state
  ListView<Integer> initialList = new ListView<>();
  initialList.add(10);
  initialList.add(20);

  // MapView state
  MapView<String, Integer> initialMap = new MapView<>();
  initialMap.put("Alice", 5);

  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(StatefulPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<name STRING, value INT>"))
            .partitionBy("name")
            .build())
    // Initial state is set per partition key
    .withInitialStateForKey("valueState", Row.of("Alice"), initialValue)
    .withInitialStateForKey("rowState", Row.of("Alice"), initialRow)
    .withInitialStateForKey("listState", Row.of("Alice"), initialList)
    .withInitialStateForKey("mapState", Row.of("Alice"), initialMap)
    .build()) {

    harness.processElement(Row.of("Alice", 10));

    List<Row> output = harness.getOutput();
    assertThat(output).containsExactly(Row.of("Alice", 101L));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**State Introspection**: Use `getStateForKey()`, `getKeysForState()`, and `getStateForAllKeys()` to
inspect state during tests:

{{< tabs "state-introspection" >}}
{{< tab "Java" >}}
```java
@Test
void testStateIntrospection() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(StatefulPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<name STRING, value INT>"))
            .partitionBy("name")
            .build())
    .build()) {

    harness.processElement(Row.of("Alice", 10));
    harness.processElement(Row.of("Bob", 20));

    // Check value state
    StatefulPTF.ValueState aliceState =
      harness.getStateForKey("valueState", Row.of("Alice"));
    assertThat(aliceState.count).isEqualTo(1L);

    // Check Row state
    Row aliceRowState = harness.getStateForKey("rowState", Row.of("Alice"));
    assertThat(aliceRowState.getField("lastValue")).isEqualTo(10);

    // Check ListView state
    ListView<Integer> aliceList = harness.getStateForKey("listState", Row.of("Alice"));
    assertThat(aliceList.getList()).containsExactly(10);

    // Check MapView state
    MapView<String, Integer> aliceMap = harness.getStateForKey("mapState", Row.of("Alice"));
    assertThat(aliceMap.get("Alice")).isEqualTo(1);

    // Get all partition keys with state
    Set<Row> keys = harness.getKeysForState("valueState");
    assertThat(keys).containsExactlyInAnyOrder(Row.of("Alice"), Row.of("Bob"));

    // Get all state across partition keys
    Map<Row, StatefulPTF.ValueState> allState =
      harness.getStateForAllKeys("valueState");
    assertThat(allState.get(Row.of("Bob")).count).isEqualTo(1L);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**State Mutation**: Use `setStateForKey()`, `clearAllStatesForKey()`, and `clearStateForKey()` to
modify state during tests:

{{< tabs "state-mutation" >}}
{{< tab "Java" >}}
```java
@Test
void testStateMutation() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(StatefulPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<name STRING, value INT>"))
            .partitionBy("name")
            .build())
    .build()) {

    harness.processElement(Row.of("Alice", 10));

    // Overwrite a specific state entry for a partition key
    StatefulPTF.ValueState newState = new StatefulPTF.ValueState();
    newState.count = 100L;
    harness.setStateForKey("valueState", Row.of("Alice"), newState);

    // Verify the state was updated
    StatefulPTF.ValueState state = harness.getStateForKey("valueState", Row.of("Alice"));
    assertThat(state.count).isEqualTo(100L);

    // Clear a specific state entry (resets to default)
    harness.clearStateForKey("listState", Row.of("Alice"));

    // Clear all state for a partition key
    harness.clearAllStatesForKey(Row.of("Alice"));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing with Timers and Context

The harness supports the `Context` parameter, timer registration via `TimeContext`, and `onTimer`
callbacks. Use `.withOnTimeColumn()` to configure the event time column and `.setWatermark()` to
advance watermarks and fire eligible timers.

{{< tabs "timer-testing" >}}
{{< tab "Java" >}}
```java
// A PTF that registers a named timer 5 seconds after each event, and emits when it fires.
@DataTypeHint("ROW<message STRING>")
public class TimerPTF extends ProcessTableFunction<Row> {
  public void eval(
      Context ctx,
      @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.REQUIRE_ON_TIME})
          Row input) {
    String name = input.getFieldAs("name");
    TimeContext<LocalDateTime> timeCtx = ctx.timeContext(LocalDateTime.class);
    timeCtx.registerOnTime("timeout-" + name, timeCtx.time().plus(Duration.ofSeconds(5)));
    collect(Row.of("registered-" + name));
  }

  public void onTimer(OnTimerContext ctx) {
    collect(Row.of("timer-fired-" + ctx.currentTimer()));
  }
}

@Test
void testTimerRegistrationAndFiring() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
      ProcessTableFunctionTestHarness.ofClass(TimerPTF.class)
          .withTableArgument(
              TableArgument.forName("input")
                  .type(DataTypes.of("ROW<partition STRING, name STRING, ts TIMESTAMP(3)>"))
                  .partitionBy("partition")
                  .build())
          .withOnTimeColumn("ts")
          .build()) {

    harness.processElement(Row.of("P1", "Alice", LocalDateTime.of(2025, 1, 1, 0, 0, 1)));

    // Verify the timer was registered
    assertThat(harness.getPendingTimers()).hasSize(1);
    Timer timer = harness.getPendingTimers().get(0);
    assertThat(timer.getName()).isEqualTo("timeout-Alice");
    assertThat(timer.getTimestampAs(LocalDateTime.class))
        .isEqualTo(LocalDateTime.of(2025, 1, 1, 0, 0, 6));

    // Only eval() output so far — the timer has not fired yet
    assertThat(harness.getOutput())
        .containsExactly(
            Row.of("P1", "registered-Alice", LocalDateTime.of(2025, 1, 1, 0, 0, 1)));

    // Advance watermark past the timer's timestamp to fire it
    harness.clearOutput();
    harness.setWatermark(LocalDateTime.of(2025, 1, 1, 0, 0, 7));

    assertThat(harness.getOutput())
        .containsExactly(
            Row.of("P1", "timer-fired-timeout-Alice", LocalDateTime.of(2025, 1, 1, 0, 0, 6)));

    assertThat(harness.getPendingTimers()).isEmpty();
    assertThat(harness.getFiredTimers()).hasSize(1);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Timers with State**: State persisted during `eval()` is accessible in `onTimer()`:

{{< tabs "timer-state-testing" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<message STRING>")
public class TimerWithStatePTF extends ProcessTableFunction<Row> {
  public static class CounterState {
    public long count = 0L;
  }

  public void eval(
      Context ctx,
      @StateHint CounterState state,
      @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.REQUIRE_ON_TIME})
          Row input) {
    state.count++;
    TimeContext<LocalDateTime> timeCtx = ctx.timeContext(LocalDateTime.class);
    timeCtx.registerOnTime("check", timeCtx.time().plus(Duration.ofSeconds(5)));
  }

  public void onTimer(OnTimerContext ctx, @StateHint CounterState state) {
    collect(Row.of("count=" + state.count));
  }
}

@Test
void testTimerWithState() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
      ProcessTableFunctionTestHarness.ofClass(TimerWithStatePTF.class)
          .withTableArgument(
              TableArgument.forName("input")
                  .type(DataTypes.of("ROW<partition STRING, ts TIMESTAMP(3)>"))
                  .partitionBy("partition")
                  .build())
          .withOnTimeColumn("ts")
          .build()) {

    harness.processElement(Row.of("P1", LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
    harness.processElement(Row.of("P1", LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
    harness.processElement(Row.of("P1", LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
    harness.processElement(Row.of("P2", LocalDateTime.of(2025, 1, 1, 0, 0, 2)));

    // One watermark advancement fires both timers (P1 at +5s, P2 at +5s)
    harness.setWatermark(LocalDateTime.of(2025, 1, 1, 0, 0, 8));
    assertThat(harness.getOutput())
        .containsExactly(
            Row.of("P1", "count=3", LocalDateTime.of(2025, 1, 1, 0, 0, 6)),
            Row.of("P2", "count=1", LocalDateTime.of(2025, 1, 1, 0, 0, 7)));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Testing Updating (Changelog) Tables

A table argument that declares `ArgumentTrait.SUPPORT_UPDATES` may receive an updating changelog rather
than an insert-only stream. You can configure the changelog mode of a particular table argument
via `.changelogMode()` on `TableArgument.Builder`. If not configured, it defaults to
`ChangelogMode.insertOnly()`.

When processing elements for a table argument with a specific changelog mode, the harness will
reject any row kind that the mode does not contain.

{{< tabs "changelog-input" >}}
{{< tab "Java" >}}
```java
// A row-semantic PTF that accepts an updating input and echoes each row's kind and value.
@DataTypeHint("ROW<seen STRING>")
public class UpdatingConsumerPTF extends ProcessTableFunction<Row> {
  public void eval(
      @ArgumentHint({ArgumentTrait.ROW_SEMANTIC_TABLE, ArgumentTrait.SUPPORT_UPDATES}) Row input) {
    collect(Row.of(input.getKind() + ":" + input.getFieldAs("value")));
  }
}

@Test
void testUpdatingInput() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(UpdatingConsumerPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<value INT>"))
            .changelogMode(ChangelogMode.all())
            .build())
    .build()) {

    harness.processElement(RowKind.INSERT, 10);
    harness.processElement(RowKind.UPDATE_AFTER, 20);
    harness.processElement(RowKind.DELETE, 10);

    List<Row> output = harness.getFunctionOutput();
    assertThat(output).containsExactly(
        Row.of("INSERT:10"), Row.of("UPDATE_AFTER:20"), Row.of("DELETE:10"));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Upsert Input**: Upsert changelog modes (`ChangelogMode.upsert(...)`) apply to `SET_SEMANTIC_TABLE`
arguments only. You can configure the upsert key with `.upsertKey()` on `TableArgument.Builder`.
Call it more than once to declare additional candidate keys. The partition columns must equal one
of them exactly.

{{< tabs "changelog-upsert" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<v INT>")
public class UpsertConsumerPTF extends ProcessTableFunction<Row> {
  public void eval(
      @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.SUPPORT_UPDATES}) Row input) {
    collect(Row.of((Integer) input.getFieldAs("value")));
  }
}

@Test
void testUpsertInput() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(UpsertConsumerPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<key STRING, value INT>"))
            .partitionBy("key")
            .upsertKey("key")
            .changelogMode(ChangelogMode.upsert(true))
            .build())
    .build()) {

    harness.processElement(RowKind.INSERT, "A", 1);
    harness.processElement(RowKind.UPDATE_AFTER, "A", 2);

    List<Row> output = harness.getFunctionOutput();
    assertThat(output).containsExactly(Row.of(1), Row.of(2));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Output Changelog Mode**: The harness validates collected rows against the PTF's resolved output
changelog mode (derived from `ChangelogFunction`, or insert-only otherwise) and rejects any row
whose kind that mode does not contain.

**Key-only Deletes**: If an argument's changelog mode has key-only deletes, the harness nulls all
non-key fields of a `DELETE` row before passing it to the PTF.

{{< top >}}

#### Optional Partitioning

For PTFs with `OPTIONAL_PARTITION_BY`, you can omit `.partitionBy(...)` on `TableArgument.Builder`
during harness setup. The
harness executes the function as if it had a parallelism of 1, with the default `Row.of()` key,
so all data is routed through the same function instance. Use `Row.of()` to access state:

{{< tabs "optional-partition" >}}
{{< tab "Java" >}}
```java
// A PTF with optional partitioning that counts all rows.
@DataTypeHint("ROW<count BIGINT>")
public class GlobalCountPTF extends ProcessTableFunction<Row> {
    public static class CountState {
        public long count = 0L;
    }

    public void eval(
            @StateHint CountState state,
            @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.OPTIONAL_PARTITION_BY})
                    Row input) {
        state.count++;
        collect(Row.of(state.count));
    }
}

@Test
void testOptionalPartitionWithoutPartitionBy() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
      ProcessTableFunctionTestHarness.ofClass(GlobalCountPTF.class)
      .withTableArgument(
          TableArgument.forName("input")
              .type(DataTypes.of("ROW<key STRING, value INT>"))
              .build())
      .build()) {

      harness.processElement(Row.of("A", 10));
      harness.processElement(Row.of("B", 20));

      // All data shares a single Row.of() partition key
      GlobalCountPTF.CountState state = harness.getStateForKey("state", Row.of());
      assertThat(state.count).isEqualTo(2L);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

#### Configuring Table Argument Types

In contexts where the harness can't infer the table argument types for table arguments (when using unannotated `Row` inputs,
for example), it is possible to specify the input table type during the builder setup.

{{< tabs "type-config" >}}
{{< tab "Java" >}}
```java
@DataTypeHint("ROW<doubled INT, original INT>")
// Note - An ArgumentHint without a DataTypeHint does not provide a type for the annotated input argument.
// In cases like this, the harness cannot infer type, and so it needs to be declared
// during harness setup.
public static class DoublePTF extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
    int value = (Integer) input.getField(0);
    collect(Row.of(value * 2, value));
  }
}

@Test
void testBuilderType() throws Exception {
  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(DoublePTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<value INT>"))
            .build())
    .build()) {

    harness.processElement(Row.of(5));
    assertThat(harness.getOutput()).containsExactly(Row.of(10, 5));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

**Structured Types**: The harness supports structured POJO types in addition to `Row`, both as PTF inputs
and outputs:

{{< tabs "pojo-types" >}}
{{< tab "Java" >}}
```java
public static class Customer {
  public String name;
  public int age;
}

public class CustomerPTF extends ProcessTableFunction<Customer> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Customer c) {
    collect(c);
  }
}

@Test
void testPOJO() throws Exception {
  try (ProcessTableFunctionTestHarness<Customer> harness =
      ProcessTableFunctionTestHarness.ofClass(CustomerPTF.class)
          .withTableArgument(
              TableArgument.forName("c")
                  .type(DataTypes.of(Customer.class))
                  .build())
          .build()) {

    harness.processElement(Row.of(30, "Alice"));

    List<Customer> output = harness.getFunctionOutput();
    assertThat(output.get(0).name).isEqualTo("Alice");
    assertThat(output.get(0).age).isEqualTo(30);
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

### Testing Pure Function Output with getFunctionOutput()

`getOutput()` returns the full row the Flink runtime emits: partition keys and pass-through
columns are prepended, the `rowtime` column is appended when `on_time` is configured, and
non-`Row` output — an atomic value or a POJO — is wrapped or flattened into a `Row`. Use
`getFunctionOutput()` to inspect exactly what the PTF itself collected, without those additional
columns.

{{< tabs "function-output" >}}
{{< tab "Java" >}}
```java
// A non-row output PTF with set-semantic partitioning and an on-time column.
public class PartitionedAtomicPTF extends ProcessTableFunction<Integer> {
  public void eval(
      @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.REQUIRE_ON_TIME})
          Row input) {
    int value = input.getFieldAs("value");
    collect(value * 2);
  }
}

@Test
void testAtomicOutputFunctionOutput() throws Exception {
  try (ProcessTableFunctionTestHarness<Integer> harness =
      ProcessTableFunctionTestHarness.ofClass(PartitionedAtomicPTF.class)
          .withTableArgument(
              TableArgument.forName("input")
                  .type(DataTypes.of("ROW<key STRING, value INT, ts TIMESTAMP(3)>"))
                  .partitionBy("key")
                  .build())
          .withOnTimeColumn("ts")
          .build()) {

    harness.processElement(Row.of("A", 21, LocalDateTime.of(2025, 1, 1, 0, 0, 1)));

    // getFunctionOutput() returns the atomic value, unwrapped
    assertThat(harness.getFunctionOutput()).containsExactly(42);

    // getOutput() wraps the value into a single EXPR$0 column, prepends the
    // partition key, and appends the rowtime column
    assertThat(harness.getOutput())
        .containsExactly(Row.of("A", 42, LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

### Snapshotting and Restoring a Test

`snapshot()` captures a test at a point in time: the state of every partition, the pending and the
fired timers, the watermark of every table argument, and the collected output. Passing the snapshot
to `ProcessTableFunctionTestHarness.restoreFromSnapshot()` creates a new harness that continues from
there, which lets several test cases share one setup instead of repeating it.

A snapshot is isolated from the harness it was taken from, so processing further elements, advancing
a watermark or changing state afterwards does not change what it holds. State, timers, partition keys
and collected output are all deep copied, so mutating a nested value such as an array or a POJO on
either side is not visible on the other. A snapshot can also be restored more than once, and the
restored harnesses are independent of each other. Every restore runs a fresh instance of the PTF, so
anything the function keeps in its own fields rather than in state starts over.

{{< tabs "test-snapshot" >}}
{{< tab "Java" >}}
```java
@Test
void testRestoreFromSnapshot() throws Exception {
  ProcessTableFunctionTestHarness.TestSnapshot<Row> snapshot;

  try (ProcessTableFunctionTestHarness<Row> harness =
    ProcessTableFunctionTestHarness.ofClass(StatefulPTF.class)
    .withTableArgument(
        TableArgument.forName("input")
            .type(DataTypes.of("ROW<name STRING, value INT>"))
            .partitionBy("name")
            .build())
    .build()) {

    harness.processElement(Row.of("Alice", 10));
    harness.processElement(Row.of("Alice", 20));

    snapshot = harness.snapshot();

    // What happens after the snapshot was taken does not change it
    harness.processElement(Row.of("Alice", 30));
    assertThat(harness.getOutput()).hasSize(3);
  }

  try (ProcessTableFunctionTestHarness<Row> restored =
    ProcessTableFunctionTestHarness.restoreFromSnapshot(snapshot)) {

    // The output and the state are the ones the snapshot was taken with
    assertThat(restored.getOutput()).hasSize(2);

    StatefulPTF.ValueState state = restored.getStateForKey("valueState", Row.of("Alice"));
    assertThat(state.count).isEqualTo(2L);

    // And the test carries on from there
    restored.processElement(Row.of("Alice", 30));
    assertThat(restored.getOutput().get(2)).isEqualTo(Row.of("Alice", 3L));
  }
}
```
{{< /tab >}}
{{< /tabs >}}

{{< top >}}

### PTF Features Unsupported by the TestHarness

- State TTL (state is supported but TTL expiration is not yet implemented)
