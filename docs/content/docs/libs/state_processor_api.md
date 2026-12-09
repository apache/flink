---
title: State Processor API
weight: 2
type: docs
aliases:
  - /dev/libs/state_processor_api.html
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

# State Processor API

Apache Flink's State Processor API provides powerful functionality for reading, writing, and modifying savepoints and checkpoints using Flink’s [DataStream API]({{< ref "#datastream-api" >}}) and [Table API]({{< ref "#table-api" >}}) under `BATCH` execution.
Due to the [interoperability of DataStream and Table API]({{< ref "docs/dev/table/data_stream_api" >}}), you can even use relational Table API or SQL queries to analyze and process state data.

For example, you can take a savepoint of a running stream processing application and analyze it with a DataStream batch program to verify that the application behaves correctly.
Or you can read a batch of data from any store, preprocess it, and write the result to a savepoint that you use to bootstrap the state of a streaming application.
It is also possible to fix inconsistent state entries.
Finally, the State Processor API opens up many ways to evolve a stateful application that was previously blocked by parameter and design choices that could not be changed without losing all the state of the application after it was started.
For example, you can now arbitrarily modify the data types of states, adjust the maximum parallelism of operators, split or merge operator state, re-assign operator UIDs, and so on.

To get started with the state processor api, include the following library in your application.

{{< artifact flink-state-processor-api >}}

## Mapping Application State to DataSets 

The State Processor API maps the state of a streaming application to one or more data sets that can be processed separately.
In order to be able to use the API, you need to understand how this mapping works.

But let us first have a look at what a stateful Flink job looks like.
A Flink job is composed of operators; typically one or more source operators, a few operators for the actual processing, and one or more sink operators.
Each operator runs in parallel in one or more tasks and can work with different types of state.
An operator can have zero, one, or more *“operator states”* which are organized as lists that are scoped to the operator's tasks.
If the operator is applied on a keyed stream, it can also have zero, one, or more *“keyed states”* which are scoped to a key that is extracted from each processed record.
You can think of keyed state as a distributed key-value map. 

The following figure shows the application “MyApp” which consists of three operators called “Src”, “Proc”, and “Snk”.
Src has one operator state (os1), Proc has one operator state (os2) and two keyed states (ks1, ks2) and Snk is stateless.

{{< img src="/fig/application-my-app-state-processor-api.png" width="600px" alt="Application: MyApp" >}}

A savepoint or checkpoint of MyApp consists of the data of all states, organized in a way that the states of each task can be restored.
When processing the data of a savepoint (or checkpoint) with a batch job, we need a mental model that maps the data of the individual tasks' states into data sets or tables.
In fact, we can think of a savepoint as a database. Every operator (identified by its UID) represents a namespace.
Each operator state of an operator is mapped to a dedicated table in the namespace with a single column that holds the state's data of all tasks.
All keyed states of an operator are mapped to a single table consisting of a column for the key, and one column for each keyed state.
The following figure shows how a savepoint of MyApp is mapped to a database.

{{< img src="/fig/database-my-app-state-processor-api.png" width="600px" alt="Database: MyApp" >}}

The figure shows how the values of Src's operator state are mapped to a table with one column and five rows, one row for each of the list entries across all parallel tasks of Src.
Operator state os2 of the operator “Proc” is similarly mapped to an individual table.
The keyed states ks1 and ks2 are combined to a single table with three columns, one for the key, one for ks1 and one for ks2.
The keyed table holds one row for each distinct key of both keyed states.
Since the operator “Snk” does not have any state, its namespace is empty.

## Identifying operators

The State Processor API allows you to identify operators using [UIDs]({{< ref "docs/concepts/glossary.md" >}}#UID) or [UID hashes]({{< ref "docs/concepts/glossary" >}}#UID-hashes) via `OperatorIdentifier#forUid/forUidHash`.
Hashes should only be used when the use of `UIDs` is not possible, for example when the application that created the [savepoint]({{< ref "docs/ops/state/savepoints" >}}) did not specify them or when the `UID` is unknown.

## DataStream API
### Reading State

Reading state begins by specifying the path to a valid savepoint or checkpoint along with the `StateBackend` that should be used to restore the data.
The compatibility guarantees for restoring state are identical to those when restoring a `DataStream` application.

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
SavepointReader savepoint = SavepointReader.read(env, "hdfs://path/", new HashMapStateBackend());
```

#### Operator State

[Operator state]({{< ref "docs/dev/datastream/fault-tolerance/state" >}}#operator-state) is any non-keyed state in Flink.
This includes, but is not limited to, any use of `CheckpointedFunction` or `BroadcastState` within an application.
When reading operator state, users specify the operator uid, the state name, and the type information.

##### Operator List State

Operator state stored in a `CheckpointedFunction` using `getListState` can be read using `SavepointReader#readListState`.
The state name and type information should match those used to define the `ListStateDescriptor` that declared this state in the DataStream application.

```java
DataStream<Integer> listState  = savepoint.readListState<>(
    OperatorIdentifier.forUid("my-uid"),
    "list-state",
    Types.INT);
```

##### Operator Union List State

Operator state stored in a `CheckpointedFunction` using `getUnionListState` can be read using `SavepointReader#readUnionState`.
The state name and type information should match those used to define the `ListStateDescriptor` that declared this state in the DataStream application.
The framework will return a _single_ copy of the state, equivalent to restoring a DataStream with parallelism 1.

```java
DataStream<Integer> listState  = savepoint.readUnionState<>(
    OperatorIdentifier.forUid("my-uid"),
    "union-state",
    Types.INT);
```

##### Broadcast State

[BroadcastState]({{< ref "docs/dev/datastream/fault-tolerance/broadcast_state" >}}) can be read using `SavepointReader#readBroadcastState`.
The state name and type information should match those used to define the `MapStateDescriptor` that declared this state in the DataStream application.
The framework will return a _single_ copy of the state, equivalent to restoring a DataStream with parallelism 1.

```java
DataStream<Tuple2<Integer, Integer>> broadcastState = savepoint.readBroadcastState<>(
    OperatorIdentifier.forUid("my-uid"),
    "broadcast-state",
    Types.INT,
    Types.INT);
```

##### Using Custom Serializers

Each of the operator state readers supports using custom `TypeSerializers` if one was used to define the `StateDescriptor` that wrote out the state. 

```java
DataStream<Integer> listState = savepoint.readListState<>(
    OperatorIdentifier.forUid("uid"),
    "list-state", 
    Types.INT,
    new MyCustomIntSerializer());
```

#### Keyed State

[Keyed state]({{< ref "docs/dev/datastream/fault-tolerance/state" >}}#keyed-state), also known as partitioned state, is any state that is partitioned relative to a key.
When reading a keyed state, users specify the operator id and a `KeyedStateReaderFunction<KeyType, OutputType>`.

The `KeyedStateReaderFunction` allows users to read arbitrary columns and complex state types such as ListState, MapState, and AggregatingState.
This means if an operator contains a stateful process function such as:

```java
public class StatefulFunctionWithTime extends KeyedProcessFunction<Integer, Integer, Void> {
 
   ValueState<Integer> state;
 
   ListState<Long> updateTimes;

   @Override
   public void open(OpenContext openContext) {
      ValueStateDescriptor<Integer> stateDescriptor = new ValueStateDescriptor<>("state", Types.INT);
      state = getRuntimeContext().getState(stateDescriptor);

      ListStateDescriptor<Long> updateDescriptor = new ListStateDescriptor<>("times", Types.LONG);
      updateTimes = getRuntimeContext().getListState(updateDescriptor);
   }
 
   @Override
   public void processElement(Integer value, Context ctx, Collector<Void> out) throws Exception {
      state.update(value + 1);
      updateTimes.add(System.currentTimeMillis());
   }
}
```

Then it can read by defining an output type and corresponding `KeyedStateReaderFunction`. 

```java
DataStream<KeyedState> keyedState = savepoint.readKeyedState(OperatorIdentifier.forUid("my-uid"), new ReaderFunction());

public class KeyedState {
  public int key;

  public int value;

  public List<Long> times;
}
 
public class ReaderFunction extends KeyedStateReaderFunction<Integer, KeyedState> {

  ValueState<Integer> state;
 
  ListState<Long> updateTimes;

  @Override
  public void open(OpenContext openContext) {
    ValueStateDescriptor<Integer> stateDescriptor = new ValueStateDescriptor<>("state", Types.INT);
    state = getRuntimeContext().getState(stateDescriptor);

    ListStateDescriptor<Long> updateDescriptor = new ListStateDescriptor<>("times", Types.LONG);
    updateTimes = getRuntimeContext().getListState(updateDescriptor);
  }
 
  @Override
  public void readKey(
    Integer key,
    Context ctx,
    Collector<KeyedState> out) throws Exception {
        
    KeyedState data = new KeyedState();
    data.key    = key;
    data.value  = state.value();
    data.times  = StreamSupport
      .stream(updateTimes.get().spliterator(), false)
      .collect(Collectors.toList());

    out.collect(data);
  }
}
```

Along with reading registered state values, each key has access to a `Context` with metadata such as registered event time and processing time timers.

**Note:** When using a `KeyedStateReaderFunction`, all state descriptors must be registered eagerly inside of open. Any attempt to call a `RuntimeContext#get*State` will result in a `RuntimeException`.

##### Filtering Keys

When you are only interested in state for a subset of keys, you can push a `SavepointKeyFilter` into the read instead of reading the whole keyed state and filtering afterward.

Depending on its type, a filter skips unnecessary reads at two levels:

* **Split pruning** — when the filter resolves to an exact set of keys (`SavepointKeyFilter.exact(...)`), Flink can determine up front which key groups own those keys and skips every other input split without ever opening it. This is the largest saving, but it only works for exact keys.
* **Key-level filtering** — within each split, every key is tested and non-matching keys are skipped before their state is read. This applies to all filters; a range filter relies on this level alone, since it cannot prune splits.

```java
import org.apache.flink.state.api.filter.SavepointKeyFilter;

// Read the state for a single key
DataStream<KeyedState> singleKey = savepoint.readKeyedState(
    OperatorIdentifier.forUid("my-uid"),
    new ReaderFunction(),
    Types.INT,
    TypeInformation.of(KeyedState.class),
    SavepointKeyFilter.exact(42));

// Read the state for a finite set of keys
DataStream<KeyedState> someKeys = savepoint.readKeyedState(
    OperatorIdentifier.forUid("my-uid"),
    new ReaderFunction(),
    Types.INT,
    TypeInformation.of(KeyedState.class),
    SavepointKeyFilter.exact(Set.of(1, 2, 3)));

// Read the state for a key range: 10 <= key < 100
DataStream<KeyedState> keyRange = savepoint.readKeyedState(
    OperatorIdentifier.forUid("my-uid"),
    new ReaderFunction(),
    Types.INT,
    TypeInformation.of(KeyedState.class),
    SavepointKeyFilter.range(10, true, 100, false));
```

`SavepointKeyFilter` provides the following factory methods:

* `SavepointKeyFilter.exact(K key)` / `SavepointKeyFilter.exact(Set<K> keys)` — match a single key or a finite set of keys.
* `SavepointKeyFilter.range(K lower, boolean lowerInclusive, K upper, boolean upperInclusive)` — match a range; `K` must implement `Comparable<K>`. Either bound may be `null` to leave that side unbounded.
* `SavepointKeyFilter.range(K lower, boolean lowerInclusive, K upper, boolean upperInclusive, SerializableComparator<K> comparator)` — same, but with an explicit comparator for key types that do not implement `Comparable<K>`. The comparator must be serializable because the filter is shipped with the job; lambdas and method references assigned to `SerializableComparator` satisfy this automatically.

When the built-in filters are not enough, you can implement the `SavepointKeyFilter<K>` interface yourself.
For use with the DataStream API, only `test(K key)` has to be implemented; it is called for every key in each opened split and decides whether that key will be read.

```java
// Reads the state only for even keys
public class EvenKeyFilter implements SavepointKeyFilter<Integer> {

    @Override
    public boolean test(Integer key) {
        return key % 2 == 0;
    }
}

DataStream<KeyedState> evenState = savepoint.readKeyedState(
    OperatorIdentifier.forUid("my-uid"),
    new ReaderFunction(),
    Types.INT,
    TypeInformation.of(KeyedState.class),
    new EvenKeyFilter());
```

By default, a custom filter only enables key-level filtering — every split is still opened.
If your filter resolves to a finite set of keys, additionally override `getExactKeys()` to return them; Flink then prunes the splits whose key groups cannot contain any of those keys, just like the built-in `exact(...)` filter.

```java
// Reads the state only for keys 0..max
public class UpToKeyFilter implements SavepointKeyFilter<Integer> {

    private final int max;

    public UpToKeyFilter(int max) {
        this.max = max;
    }

    @Override
    public boolean test(Integer key) {
        return key >= 0 && key <= max;
    }

    @Override
    public Set<Integer> getExactKeys() {
        // Enumerate the finite key set so Flink can prune splits up front
        Set<Integer> keys = new HashSet<>();
        for (int k = 0; k <= max; k++) {
            keys.add(k);
        }
        return keys;
    }
}

DataStream<KeyedState> firstKeys = savepoint.readKeyedState(
    OperatorIdentifier.forUid("my-uid"),
    new ReaderFunction(),
    Types.INT,
    TypeInformation.of(KeyedState.class),
    new UpToKeyFilter(100));
```

##### Managed memory

When the state backend uses managed memory, e.g. RocksDB, reading and writing keyed state shares the managed memory of the task slot with the other operators of the same job. All RocksDB instances of a slot share one block of managed memory, and how the reader and the writer get their part depends on where the job keeps its own state:

- In a streaming job whose own state backend is of the same kind, e.g. RocksDB, the reader uses that block together with the keyed state of the job. The size of the block is set by the `STATE_BACKEND` weight of [`taskmanager.memory.managed.consumer-weights`]({{< ref "docs/deployment/config" >}}#taskmanager-memory-managed-consumer-weights).
- Otherwise, e.g. in a batch job, the reader and the writer get a part of their own with a fixed weight of `128mb`, the same as the default of a sort or hash operator of a batch job. Like the weights of the other operators that use managed memory, it is only a hint: it determines which part of the managed memory of the slot the reader or writer gets compared to the other operators, not the amount of memory it uses.

The reader and the writer decide when they are created, so set the execution mode and the state backend of the job before creating them. Otherwise they can fail with an error saying that no managed memory is assigned to them. With the `AUTOMATIC` execution mode they get a part of their own.

Reading and writing operator state or broadcast state need no managed memory, and neither does a state backend that does not use it, e.g. `hashmap`. If no other operator of the slot uses managed memory, the reader or writer gets all of it.

**Note:** RocksDB reports that it uses managed memory even when it is configured not to (`state.backend.rocksdb.memory.managed: false` or `state.backend.rocksdb.memory.fixed-per-slot`). In that case a part of the managed memory of the slot is planned for the reader or writer but stays unused.

#### Window State

The state processor API supports reading state from a [window operator]({{< ref "docs/dev/datastream/operators/windows" >}}).
When reading a window state, users specify the operator id, window assigner, and aggregation type.

Additionally, a `WindowReaderFunction` can be specified to enrich each read with additional information similar
to a `WindowFunction` or `ProcessWindowFunction`.

Suppose a DataStream application that counts the number of clicks per user per minute.

```java
class Click {
    public String userId;

    public LocalDateTime time;    
}

class ClickCounter implements AggregateFunction<Click, Integer, Integer> {

	@Override
	public Integer createAccumulator() {
		return 0;
	}

	@Override
	public Integer add(Click value, Integer accumulator) {
		return 1 + accumulator;
	}

	@Override
	public Integer getResult(Integer accumulator) {
		return accumulator;
	}

	@Override
	public Integer merge(Integer a, Integer b) {
		return a + b;
	}
}

DataStream<Click> clicks = ...;

clicks
    .keyBy(click -> click.userId)
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
    .aggregate(new ClickCounter())
    .uid("click-window")
    .addSink(new Sink());
```

This state can be read using the code below.

```java

class ClickState {
    
    public String userId;

    public int count;

    public TimeWindow window;

    public Set<Long> triggerTimers;
}

class ClickReader extends WindowReaderFunction<Integer, ClickState, String, TimeWindow> { 

	@Override
	public void readWindow(
            String key,
            Context<TimeWindow> context,
            Iterable<Integer> elements,
            Collector<ClickState> out) {
		ClickState state = new ClickState();
		state.userId = key;
		state.count = elements.iterator().next();
		state.window = context.window();
		state.triggerTimers = context.registeredEventTimeTimers();
		
		out.collect(state);
	}
}

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
SavepointReader savepoint = SavepointReader.read(env, "hdfs://checkpoint-dir", new HashMapStateBackend());

savepoint
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
    .aggregate("click-window", new ClickCounter(), new ClickReader(), Types.STRING, Types.INT, Types.INT)
    .print();
```

Additionally, trigger state - from `CountTrigger`s or custom triggers - can be read using the method
`Context#triggerState` inside the `WindowReaderFunction`.

### Writing New Savepoints

`Savepoint`'s may also be written, which allows such use cases as bootstrapping state based on historical data.
Each savepoint is made up of one or more `StateBootstrapTransformation`'s (explained below), each of which defines the state for an individual operator.

{{< hint info >}}
When using the `SavepointWriter`, your application must be executed under [BATCH]({{< ref "docs/dev/datastream/execution_mode" >}}) execution.
{{< /hint >}}

```java
int maxParallelism = 128;

SavepointWriter
    .newSavepoint(env, new HashMapStateBackend(), maxParallelism)
    .withOperator(OperatorIdentifier.forUid("uid1"), transformation1)
    .withOperator(OperatorIdentifier.forUid("uid2"), transformation2)
    .write(savepointPath);
```

The [UIDs]({{< ref "docs/ops/state/savepoints" >}}#assigning-operator-ids) associated with each operator must match one to one with the UIDs assigned to the operators in your `DataStream` application; these are how Flink knows what state maps to which operator.

#### Operator State

Simple operator state, using `CheckpointedFunction`, can be created using the `StateBootstrapFunction`. 

```java
public class SimpleBootstrapFunction extends StateBootstrapFunction<Integer> {

    private ListState<Integer> state;

    @Override
    public void processElement(Integer value, Context ctx) throws Exception {
        state.add(value);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
    }
	
    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        state = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("state", Types.INT));
    }
}

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
DataStream<Integer> data = env.fromData(1, 2, 3);

StateBootstrapTransformation transformation = OperatorTransformation
    .bootstrapWith(data)
    .transform(new SimpleBootstrapFunction());
```

#### Broadcast State

[BroadcastState]({{< ref "docs/dev/datastream/fault-tolerance/broadcast_state" >}}) can be written using a `BroadcastStateBootstrapFunction`. Similar to broadcast state in the `DataStream` API, the full state must fit in memory. 

```java
public class CurrencyRate {
    public String currency;

    public Double rate;

    public CurrencyRate() {}

    public CurrencyRate(String currency, Double rate) {
        this.currency = currency;
        this.rate = rate;
    }
}

public class CurrencyBootstrapFunction extends BroadcastStateBootstrapFunction<CurrencyRate> {

    public static final MapStateDescriptor<String, Double> descriptor = 
        new MapStateDescriptor<>("currency-rates", Types.STRING, Types.DOUBLE);

    @Override
    public void processElement(CurrencyRate value, Context ctx) throws Exception {
        ctx.getBroadcastState(descriptor).put(value.currency, value.rate);
    }
}

DataStream<CurrencyRate> currencyDataSet = env.fromData(
    new CurrencyRate("USD", 1.0), new CurrencyRate("EUR", 1.3));

StateBootstrapTransformation<CurrencyRate> broadcastTransformation = OperatorTransformation
    .bootstrapWith(currencyDataSet)
    .transform(new CurrencyBootstrapFunction());
```

#### Keyed State

Keyed state for `ProcessFunction`'s and other `RichFunction` types can be written using a `KeyedStateBootstrapFunction`.

```java
public class Account {
    public int id;

    public double amount;	

    public long timestamp;
}
 
public class AccountBootstrapper extends KeyedStateBootstrapFunction<Integer, Account> {
    ValueState<Double> state;

    @Override
    public void open(OpenContext openContext) {
        ValueStateDescriptor<Double> descriptor = new ValueStateDescriptor<>("total",Types.DOUBLE);
        state = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(Account value, Context ctx) throws Exception {
        state.update(value.amount);
    }
}
 
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

DataStream<Account> accountDataSet = env.fromData(accounts);

StateBootstrapTransformation<Account> transformation = OperatorTransformation
    .bootstrapWith(accountDataSet)
    .keyBy(acc -> acc.id)
    .transform(new AccountBootstrapper());
```

The `KeyedStateBootstrapFunction` supports setting event time and processing time timers.
The timers will not fire inside the bootstrap function and only become active once restored within a `DataStream` application.
If a processing time timer is set but the state is not restored until after that time has passed, the timer will fire immediately upon start.

<span class="label label-danger">Attention</span> If your bootstrap function creates timers, the state can only be restored using one of the [process]({{< ref "docs/dev/datastream/operators/process_function" >}}) type functions.

#### Window State

The state processor api supports writing state for the [window operator]({{< ref "docs/dev/datastream/operators/windows" >}}).
When writing window state, users specify the operator id, window assigner, evictor, optional trigger, and aggregation type.
It is important the configurations on the bootstrap transformation match the configurations on the DataStream window.

```java
public class Account {
    public int id;

    public double amount;	

    public long timestamp;
}

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

DataStream<Account> accountDataSet = env.fromData(accounts);

StateBootstrapTransformation<Account> transformation = OperatorTransformation
    .bootstrapWith(accountDataSet)
    .keyBy(acc -> acc.id)
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
    .reduce((left, right) -> left + right);
```

### Modifying Savepoints

Besides creating a savepoint from scratch, you can base one off an existing savepoint such as when bootstrapping a single new operator for an existing job.

```java
SavepointWriter
    .fromExistingSavepoint(env, oldPath, new HashMapStateBackend())
    .withOperator(OperatorIdentifier.forUid("uid"), transformation)
    .write(newPath);
```

#### Changing UID (hashes)

`SavepointWriter#changeOperatorIdentifier` can be used to modify the [UIDs]({{< ref "docs/concepts/glossary" >}}#uid) or [UID hash]({{< ref "docs/concepts/glossary" >}}#uid-hash) of an operator.

If a `UID` was not explicitly set (and was thus auto-generated and is effectively unknown), you can assign a `UID` provided that you know the `UID hash` (e.g., by parsing the logs):
```java
savepointWriter
    .changeOperatorIdentifier(
        OperatorIdentifier.forUidHash("2feb7f8bcc404c3ac8a981959780bd78"),
        OperatorIdentifier.forUid("new-uid"))
    ...
```

You can also replace one `UID` with another:
```java
savepointWriter
    .changeOperatorIdentifier(
        OperatorIdentifier.forUid("old-uid"),
        OperatorIdentifier.forUid("new-uid"))
    ...
```

## Table API

### Getting started

Before you interrogate state using the Table API, make sure to review our [Flink SQL]({{< ref "docs/sql/reference/overview" >}}) guidelines.

IMPORTANT NOTE: State Table API only supports keyed state.

### Metadata

The following SQL table function allows users to read the metadata of savepoints and checkpoints in the following way:
```SQL
LOAD MODULE state;
SELECT * FROM savepoint_metadata('/root/dir/of/checkpoint-data/chk-1');
```

The new table function creates a table with the following fixed schema:

| Key                                      | Data type       | Description                                                                                                                                                                                     |
|------------------------------------------|-----------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| checkpoint-id                            | BIGINT NOT NULL | Checkpoint ID.                                                                                                                                                                                  |
| operator-name                            | STRING          | Operator Name.                                                                                                                                                                                  |
| operator-uid                             | STRING          | Operator UID.                                                                                                                                                                                   |
| operator-uid-hash                        | STRING NOT NULL | Operator UID hash.                                                                                                                                                                              |
| operator-parallelism                     | INT NOT NULL    | Parallelism of the operator.                                                                                                                                                                    |
| operator-max-parallelism                 | INT NOT NULL    | Maximum parallelism of the operator.                                                                                                                                                            |
| operator-subtask-state-count             | INT NOT NULL    | Number of operator subtask states. It represents the state partition count divided by the operator's parallelism and might be 0 if the state is not partitioned (for example broadcast source). |
| operator-coordinator-state-size-in-bytes | BIGINT NOT NULL | The operator’s coordinator state size in bytes, or zero if no coordinator state.                                                                                                                |
| operator-total-size-in-bytes             | BIGINT NOT NULL | Total operator state size in bytes.                                                                                                                                                             |

### Keyed State

[Keyed state]({{< ref "docs/dev/datastream/fault-tolerance/state" >}}#keyed-state), also known as partitioned state, is any state that is partitioned relative to a key.

The SQL connector allows users to read arbitrary columns as ValueState and complex state types such as ListState, MapState.
This means if an operator contains a stateful process function such as:
```java
eventStream
  .keyBy(e -> (Integer)e.key)
  .process(new StatefulFunction())
  .uid("my-uid");

...

public class Account {
    private Integer id;
    public Double amount;

    public Integer getId() {
        return id;
    }

    public void setId(Integer id) {
        this.id = id;
    }
}

@org.apache.avro.specific.AvroGenerated
public class AvroRecord ... {
    // Generated record which contains at least the following field: long longData
}

public class StatefulFunction extends KeyedProcessFunction<Integer, Integer, Void> {
  private ValueState<Integer> myValueState;
  private ValueState<Account> myAccountValueState;
  private ListState<Integer> myListState;
  private MapState<Integer, Integer> myMapState;
  private ValueState<AvroRecord> myAvroState;

  @Override
  public void open(OpenContext openContext) {
    myValueState = getRuntimeContext().getState(new ValueStateDescriptor<>("MyValueState", Integer.class));
    myAccountValueState = getRuntimeContext().getState(new ValueStateDescriptor<>("MyAccountValueState", Account.class));
    myValueState = getRuntimeContext().getListState(new ListStateDescriptor<>("MyListState", Integer.class));
    myMapState = getRuntimeContext().getMapState(new MapStateDescriptor<>("MyMapState", Integer.class, Integer.class));
    myAvroState = getRuntimeContext().getMapState(new ValueStateDescriptor<>("MyAvroState", new AvroTypeInfo<>(AvroRecord.class)));
  }
  ...
}
```

Then it can read by querying a table created using the following SQL statement:
```SQL
CREATE TABLE state_table (
  k INTEGER,
  MyValueState INTEGER,
  MyAccountValueState ROW<id INTEGER, amount DOUBLE>,
  MyListState ARRAY<INTEGER>,
  MyMapState MAP<INTEGER, INTEGER>,
  MyAvroState ROW<longData bigint>,
  PRIMARY KEY (k) NOT ENFORCED
) WITH (
  'connector' = 'savepoint',
  'state.backend.type' = 'rocksdb',
  'state.path' = '/root/dir/of/checkpoint-data/chk-1',
  'operator.uid' = 'my-uid'
);
```

#### Filter Pushdown on the Key Column

When a query filters on the key column (the column declared as `PRIMARY KEY`), the savepoint connector automatically pushes the predicate down into the savepoint scan.
As with the DataStream `SavepointKeyFilter`, point and `IN` lookups prune whole key groups, while range predicates narrow the per-split key iteration, so only the relevant state is read.

```SQL
-- Point lookup: reads only the key group that contains key 42
SELECT * FROM state_table WHERE k = 42;

-- Point lookups on a finite set of keys, only key groups that contain 1, 2, or 3 are read
SELECT * FROM state_table WHERE k IN (1, 2, 3);

-- Range scan, reads all key groups but filters out irrelevant keys before state is read
SELECT * FROM state_table WHERE k >= 10 AND k < 100;
SELECT * FROM state_table WHERE k BETWEEN 10 AND 100;
```

The following predicates on the key column can be pushed down:

* `=` and `IN` — resolve to an exact set of keys and enable key-group pruning.
* `<`, `<=`, `>`, `>=`, and `BETWEEN` — resolve to a key range and enable key-level filtering within each split.
* `AND` — pushed down when **all** of its operands are range predicates; the ranges are intersected into a single, tighter range. If any operand is an equality/IN predicate, the entire AND expression is not pushed down — neither split pruning nor key-level filtering applies.
* `OR` — pushed down when **every** branch resolves to exact keys (the branches are unioned into one key set, which is equivalent to an `IN`). If any branch is a range predicate, the entire OR expression is not pushed down.

### Connector options

#### General options
| Option             | Required | Default | Type                                   | Description                                                                                                                                                                                                                          |
|--------------------|----------|---------|----------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| connector          | required | (none)  | String                                 | Specify what connector to use, here should be 'savepoint'.                                                                                                                                                                           |
| state.backend.type | optional | (none)  | Enum Possible values: hashmap, rocksdb | Defines the state backend which must be used for state reading. This must match with the value which was defined in Flink job which created the savepoint or checkpoint. If not provided then it falls back to `state.backend.type` in flink configuration. |
| state.path         | required | (none)  | String                                 | Defines the state path which must be used for state reading. All file system that are supported by Flink can be used here.                                                                                                           |
| operator.uid       | optional | (none)  | String                                 | Defines the operator UID which must be used for state reading (can't be used together with `operator.uid.hash`). Either `operator.uid` or `operator.uid.hash` must be specified.                                                     |
| operator.uid.hash  | optional | (none)  | String                                 | Defines the operator UID hash which must be used for state reading (can't be used together with `operator.uid`). Either `operator.uid` or `operator.uid.hash` must be specified.                                                     |

#### Connector options for column ‘#’
| Option                           | Required | Default | Type                                   | Description                                                                                                                                                                                                                                                                      |
|----------------------------------|----------|---------|----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| fields.#.state-name              | optional | (none)  | String                                 | Overrides the state name which must be used for state reading. This can be useful when the state name contains characters which are not compliant with SQL column names.                                                                                                         |

### Default Data Type Mapping

The state SQL connector automatically infers each column's data type from the savepoint's serializer
snapshot metadata (this covers primitive, Avro, Row and POJO types). When no serializer snapshot is
available for a column, it falls back to inferring a primitive Java type directly from the SQL type,
using the mapping below.

| Flink SQL type          | Java type                                                               |
|-------------------------|-------------------------------------------------------------------------|
| CHAR / VARCHAR / STRING | java.lang.String                                                        |
| BOOLEAN                 | boolean                                                                 |
| BINARY / VARBINARY      | byte[]                                                                  |
| DECIMAL                 | org.apache.flink.table.data.DecimalData                                 |
| TINYINT                 | byte                                                                    |
| SMALLINT                | short                                                                   |
| INTEGER                 | int                                                                     |
| BIGINT                  | long                                                                    |
| FLOAT                   | float                                                                   |
| DOUBLE                  | double                                                                  |
| DATE                    | int                                                                     |
| INTERVAL_YEAR_MONTH     | long                                                                    |
| INTERVAL_DAY_TIME       | long                                                                    |
| ARRAY                   | java.util.List                                                          |
| MAP                     | java.util.Map                                                           |
| ROW                     | java.util.List\<org.apache.flink.table.types.logical.RowType.RowField\> |

SHORTCUT: When a complex java class is defined in a column with STRING SQL type then the class instance
`toString` method result will be the column value. This can be useful when a quick explanatory query is required.

## State Catalog

The `state` catalog is a read-only catalog that finds savepoints and checkpoints in one or more directories and exposes their state as tables.
Table schemas are inferred from the snapshot, so you don't need `CREATE TABLE` statements or the job's POJO or Avro classes on the classpath.

The catalog is part of `flink-state-processor-api`. For the SQL Client, copy the jar from `${FLINK_HOME}/opt/` to `${FLINK_HOME}/lib/`.

```sql
SET 'execution.runtime-mode' = 'batch';
LOAD MODULE state;  -- needed for the metadata view

CREATE CATALOG state WITH (
  'type' = 'state',
  'directory.my-app' = 's3://my-bucket/flink/my-app',
  'directory.staging' = '/savepoints/staging'
);
```

### Catalog Options

| Option                  | Required | Default | Type    | Description |
|-------------------------|----------|---------|---------|-------------|
| type                    | required | (none)  | String  | Must be `'state'`. |
| directory.&lt;label&gt; | required | (none)  | String  | A directory to search for savepoints and checkpoints, on any file system Flink supports. `<label>` becomes the first part of the database names. Set at least one. A directory can't be configured twice or be inside another configured directory. |
| listing-parallelism     | optional | 10      | Integer | Maximum number of concurrent directory listings while searching for snapshots. Increase it for remote file systems such as S3. |
| db-name.include-ts      | optional | true    | Boolean | Whether database names include the snapshot creation time, for example `my-app/2026-07-22T10:30:45Z/savepoint-acce1c-1a2b3c4d5e6f` instead of `my-app/savepoint-acce1c-1a2b3c4d5e6f`. |

The directories are searched again every time databases are listed, for example on `SHOW DATABASES`, so new snapshots show up without recreating the catalog.

### Catalog Layout

Each directory that contains a `_metadata` file becomes a database, and each operator state becomes a table:

- `state` (catalog)
  - `my-app/2026-07-22T10:30:45Z/checkpoints/a1b2c3d4e5f6/chk-42` (database: a checkpoint)
    - `metadata` (view: one row per operator)
    - `uid_counter_keyed` (all keyed state of the operator with UID `counter`)
    - `uid_counter_events_keyed_flat` (keyed `ListState` `events`, one row per element)
    - `uid_session-window_windowed` (window state of the operator with UID `session-window`)
    - `uid_source_offsets_list` (operator `ListState` `offsets`)
    - ...
  - `my-app/2026-07-23T08:00:00Z/savepoints/savepoint-acce1c-1a2b3c4d5e6f` (database: a savepoint)
    - ...
  - `staging/2026-07-21T12:15:00Z/savepoint-bd31a2-6f5e4d3c2b1a` (database from the second directory)
    - ...

Database names are `<label>/<creation time>/<path relative to the directory>`. The creation time is the modification time of the `_metadata` file in UTC.
Names contain characters such as `/`, `:` and `-`, so quote them with backticks:

```sql
USE CATALOG state;
SHOW DATABASES;

USE `my-app/2026-07-22T10:30:45Z/checkpoints/a1b2c3d4e5f6/chk-42`;
SHOW TABLES;

SELECT * FROM metadata;
SELECT * FROM `uid_counter_keyed` WHERE state_key = 42;
```

### State Type to Table Mapping

`<op>` is `uid_<operator uid>`, or `id_<operator uid hash>` for operators without a UID. `<state>` is the name in the state descriptor.

| State type | Table | Columns | Primary key |
|------------|-------|---------|-------------|
| Keyed state | `<op>_keyed` | `state_key`, then one column per state, for example `my_val_state` (`ValueState<T>` as `T`), `my_list_state` (`ListState<T>` as `ARRAY<T>`), `my_map_state` (`MapState<K, V>` as `MAP<K, V>`) | `state_key` |
| Keyed `ListState`, flattened | `<op>_<state>_keyed_flat` | `state_key`, `list_index`, `list_value` | `state_key`, `list_index` |
| Keyed `MapState`, flattened | `<op>_<state>_keyed_flat` | `state_key`, `map_key`, `map_value` | `state_key`, `map_key` |
| Window state | `<op>_windowed` | `state_key`, `state_window`, then one column per state, for example `my_val_state` (`ValueState<T>` as `T`), `my_list_state` (`ListState<T>` as `ARRAY<T>`), `my_map_state` (`MapState<K, V>` as `MAP<K, V>`) | `state_key`, `state_window` |
| Window `ListState`, flattened | `<op>_<state>_windowed_flat` | `state_key`, `state_window`, `list_index`, `list_value` | `state_key`, `state_window`, `list_index` |
| Window `MapState`, flattened | `<op>_<state>_windowed_flat` | `state_key`, `state_window`, `map_key`, `map_value` | `state_key`, `state_window`, `map_key` |
| Operator `ListState` | `<op>_<state>_list` | one row per element | none |
| Operator union `ListState` | `<op>_<state>_union` | one row per element | none |
| `BroadcastState` | `<op>_<state>_broadcast` | `map_key`, `map_value` | `map_key` |
| Snapshot metadata | `metadata` (view) | same as [`savepoint_metadata`](#metadata) | none |

### Examples

**Keyed state**

```java
stream.keyBy(e -> e.id)
    .process(new MyKeyedFunction())  // ValueState<Long> "count", ListState<Long> "events", MapState<Long, Long> "attributes"
    .uid("counter");
```

```sql
-- One row per key, ListState and MapState as ARRAY and MAP columns
SELECT state_key, `count`, events, attributes FROM `uid_counter_keyed`;

-- One row per list element of key 3
SELECT state_key, list_index, list_value FROM `uid_counter_events_keyed_flat` WHERE state_key = 3;

-- One row per map entry
SELECT state_key, map_key, map_value FROM `uid_counter_attributes_keyed_flat`;
```

**Window state**

```java
stream.keyBy(t -> t.f0)
    .window(EventTimeSessionWindows.withGap(Duration.ofSeconds(5)))
    .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))
    .uid("session-window");

stream.keyBy(t -> t.f0)
    .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5)))
    .process(new MyProcessWindowFunction())
    .uid("tumbling-window");
```

```sql
-- The reduced value of each open window
SELECT state_key, state_window, `window-contents` FROM `uid_session-window_windowed`;

-- The buffered elements of each window, one row per element
SELECT * FROM `uid_tumbling-window_window-contents_windowed_flat` ORDER BY list_index;
```

**Operator and broadcast state**

```java
public class MyStatefulMap extends RichMapFunction<Integer, Integer> implements CheckpointedFunction {
  @Override
  public void initializeState(FunctionInitializationContext context) throws Exception {
    OperatorStateStore store = context.getOperatorStateStore();
    listState = store.getListState(new ListStateDescriptor<>("list-values", Integer.class));
    unionState = store.getUnionListState(new ListStateDescriptor<>("union-values", MyPojo.class));  // fields: name, score
    broadcastState = store.getBroadcastState(new MapStateDescriptor<>("broadcast-values", Integer.class, String.class));
  }
  ...
}

stream.map(new MyStatefulMap()).uid("operator-state-writer");
```

```sql
SELECT * FROM `uid_operator-state-writer_list-values_list`;
-- +-------------+
-- | list-values |
-- +-------------+
-- |          10 |
-- |          20 |
-- |          30 |
-- +-------------+

SELECT * FROM `uid_operator-state-writer_union-values_union`;
-- +------+-------+
-- | name | score |
-- +------+-------+
-- |    a |   100 |
-- |    b |   200 |
-- +------+-------+

SELECT * FROM `uid_operator-state-writer_broadcast-values_broadcast` ORDER BY map_key;
-- +---------+-----------+
-- | map_key | map_value |
-- +---------+-----------+
-- |       1 |       one |
-- |       2 |       two |
-- +---------+-----------+
```
